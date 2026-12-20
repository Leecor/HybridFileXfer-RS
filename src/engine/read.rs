//! 读线程（ReadFileCall 等价，规格 §3.2 步骤 1 / §3.4）。
//!
//! 复刻要点（ReadFileCall.java）：
//! - 遍历文件列表：不存在 → 跳过且**不消耗 fileIndex**（continue 在 fileIndex++ 之前）；
//! - 目录 → 先发 FOLDER 记录（data=None, index=0, total_size=0），再递归子条目（先序）；
//! - fileIndex 从 -1 起，每个条目（含目录）递增；
//! - 0 长度文件 → 也发一条 FILE 记录（index=0, length=0）；
//! - 普通文件 → 按 1MB 切块，每块先从缓冲池 take（池空即阻塞 → 背压/流控）；
//! - 全部完成 → 投 N 个 END_POINT；异常 → 投 N 个 READ_ERROR 并向上传播；
//! - shutdownByWriteError：回收全部区块 + 队头投 N 个 WRITE_ERROR；
//! - shutdownByConnectionBreak：回收全部区块 + 队头投 N-1 个 INTERRUPT；
//! - 抽象钩子 fileExists/listFiles/openFile/closeFile → ReadSource trait
//!   （JdkReadFileCall 等价实现于 T16 platform/files.rs 接线）。
//!
//! 已声明的轻微偏差：Java `while(hasRemaining) channel.read(buffer)` 在提前 EOF 时
//! 会死循环；Rust 用 `read_exact`（短读 → UnexpectedEof 错误，走 READ_ERROR 路径）。

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read};
use std::sync::{Arc, Condvar, Mutex};

use crate::engine::block::{self, BufferPool, FileBlock, BLOCK_SIZE};
use crate::engine::RemoteEntry;
use crate::platform::directory::Directory;

/// 读线程平台钩子（对应 ReadFileCall 的 4 个抽象方法）。
/// closeFile 无需钩子：Java 关闭 FileChannel+RandomAccessFile，Rust 中 File 离开作用域即关闭。
pub trait ReadSource {
    fn file_exists(&self, path: &str) -> io::Result<bool>;
    /// Java listFiles 返回 null → 跳过枚举；Rust 以 Ok(None) 对应。
    fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>>;
    fn open_file(&self, path: &str) -> io::Result<File>;
}

/// 读线程（ReadFileCall 等价）。共享状态经 Arc 传递：
/// 发送线程持有 Arc<ReadFileCall> 调用 take_block/recycle_buffer/shutdown_*。
pub struct ReadFileCall {
    /// 共享有序队列（Java LinkedBlockingDeque<FileBlock>）
    blocks: Mutex<VecDeque<FileBlock>>,
    not_empty: Condvar,
    buffers: Arc<BufferPool>,
    files: Vec<RemoteEntry>,
    local_dir: Directory,
    remote_dir: Directory,
    operate_thread_count: usize,
}

impl ReadFileCall {
    pub fn new(
        buffers: Arc<BufferPool>,
        files: Vec<RemoteEntry>,
        local_dir: Directory,
        remote_dir: Directory,
        operate_thread_count: usize,
    ) -> Self {
        Self {
            blocks: Mutex::new(VecDeque::new()),
            not_empty: Condvar::new(),
            buffers,
            files,
            local_dir,
            remote_dir,
            operate_thread_count,
        }
    }

    /// 对应 Callable.call()：遍历入队 → 投 N 个 END_POINT；异常 → 投 N 个 READ_ERROR 并上抛。
    pub fn run(&self, source: &impl ReadSource) -> io::Result<()> {
        let mut file_index = -1i32; // Java 字段 fileIndex（仅读线程使用）
        if let Err(e) = self.run_inner(source, &mut file_index) {
            for _ in 0..self.operate_thread_count {
                self.add_block(block::read_error());
            }
            return Err(e);
        }
        Ok(())
    }

    fn run_inner(&self, source: &impl ReadSource, file_index: &mut i32) -> io::Result<()> {
        for file in self.files.iter() {
            if !source.file_exists(&file.path)? {
                continue; // 不存在：跳过且不消耗 fileIndex（ReadFileCall.java:37-40）
            }
            self.read_to_deque(source, file, file_index)?;
            if file.is_directory {
                self.list_files_and_read(source, file, file_index)?;
            }
        }
        for _ in 0..self.operate_thread_count {
            self.add_block(block::end_point());
        }
        Ok(())
    }

    /// 递归遍历子文件夹（先序：目录记录先于其子条目发出）。
    /// 注意：Java 此处**不检查** fileExists（仅顶层检查），忠实保留。
    fn list_files_and_read(
        &self,
        source: &impl ReadSource,
        folder: &RemoteEntry,
        file_index: &mut i32,
    ) -> io::Result<()> {
        let files = source.list_files(&folder.path)?;
        if let Some(files) = files {
            for file in &files {
                self.read_to_deque(source, file, file_index)?;
                if file.is_directory {
                    self.list_files_and_read(source, file, file_index)?;
                }
            }
        }
        Ok(())
    }

    /// 单条目入队（ReadFileCall.readToDeque）。
    fn read_to_deque(
        &self,
        source: &impl ReadSource,
        file: &RemoteEntry,
        file_index: &mut i32,
    ) -> io::Result<()> {
        *file_index += 1;
        let idx = *file_index;
        let transfer_path =
            self.local_dir.generate_transfer_path(&file.path, &self.remote_dir);

        if file.is_directory {
            // 目录：FOLDER 记录（total_size=0, index=0, data=None）
            self.add_block(FileBlock::new(
                false,
                idx,
                transfer_path,
                file.last_modified,
                0,
                0,
                None,
            ));
            return Ok(());
        }

        let mut channel = source.open_file(&file.path)?;
        let length = channel.metadata()?.len() as i64; // FileChannel.size()
        let last_modified = file.last_modified;
        let mut remaining = length;

        if length == 0 {
            // 0 长度文件：也发一条 FILE 记录（index=0, length=0）
            let mut buffer = self.buffers.take();
            buffer.clear(); // clear() + limit(0)；capacity 保留
            self.add_block(FileBlock::new(
                true,
                idx,
                transfer_path,
                last_modified,
                length,
                0,
                Some(buffer),
            ));
            drop(channel); // closeFile()
            return Ok(());
        }

        let mut i = 0i32;
        while remaining > 0 {
            let blk_size = (remaining as usize).min(BLOCK_SIZE);
            let mut buffer = self.buffers.take(); // 池空即阻塞 → 背压/流控
            buffer.resize(blk_size, 0); // clear() + limit(blkSize)；capacity 恒 ≥ BLOCK_SIZE
            channel.read_exact(&mut buffer)?; // while(hasRemaining) read 等价
            self.add_block(FileBlock::new(
                true,
                idx,
                transfer_path.clone(),
                last_modified,
                length,
                i,
                Some(buffer),
            ));
            remaining -= blk_size as i64;
            i += 1;
        }
        drop(channel); // closeFile()
        Ok(())
    }

    fn add_block(&self, block: FileBlock) {
        self.blocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(block);
        self.not_empty.notify_one();
    }

    fn add_block_first(&self, block: FileBlock) {
        self.blocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_front(block);
        self.not_empty.notify_one();
    }

    /// 对应 takeBlock()：阻塞出队（发送线程共享 FIFO 竞争）。
    pub fn take_block(&self) -> FileBlock {
        let mut deque = self.blocks.lock().unwrap_or_else(|e| e.into_inner());
        while deque.is_empty() {
            deque = self.not_empty.wait(deque).unwrap_or_else(|e| e.into_inner());
        }
        deque.pop_front().expect("non-empty checked above")
    }

    /// 对应 recycleBuffer()：区块归还缓冲池。
    pub fn recycle_buffer(&self, buffer: Vec<u8>) {
        self.buffers.recycle(buffer);
    }

    /// 对方写入出错（shutdownByWriteError）：回收全部区块 + 队头投 N 个 WRITE_ERROR。
    pub fn shutdown_by_write_error(&self) {
        self.recycle_all_buffers();
        for _ in 0..self.operate_thread_count {
            self.add_block_first(block::write_error());
        }
    }

    /// 任意通道断开（shutdownByConnectionBreak）：回收全部区块 + 队头投 N-1 个
    /// INTERRUPT（自身通道已退出，故是 N-1）。
    pub fn shutdown_by_connection_break(&self) {
        self.recycle_all_buffers();
        for _ in 0..self.operate_thread_count.saturating_sub(1) {
            self.add_block_first(block::interrupt());
        }
    }

    /// 对应 recycleAllBuffer()：队列中所有非空 data 区块回收回池
    /// （区块本身仍留在队列中，忠实保留）。
    fn recycle_all_buffers(&self) {
        let deque = self.blocks.lock().unwrap_or_else(|e| e.into_inner());
        for file_block in deque.iter() {
            if let Some(data) = &file_block.data {
                self.buffers.recycle(data.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::UNIX_EPOCH;

    use super::*;
    use crate::platform::directory::{FILE_SYSTEM_UNIX, FILE_SYSTEM_WINDOWS};

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_root(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hfx_read_{tag}_{}_{}", std::process::id(), n));
        // 先清掉残留：连续测试进程可能复用同一 PID，计数器又从 0 开始，
        // 目录名会与上一轮残留碰撞（create_dir 报 AlreadyExists）。
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn mtime(path: &Path) -> i64 {
        fs::metadata(path)
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    struct MockSource;

    impl ReadSource for MockSource {
        fn file_exists(&self, path: &str) -> io::Result<bool> {
            Ok(Path::new(path).exists())
        }
        fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            let mut entries = Vec::new();
            match fs::read_dir(path) {
                Ok(rd) => {
                    for item in rd.flatten() {
                        let meta = item.metadata().unwrap();
                        let name = item.file_name().to_string_lossy().into_owned();
                        entries.push(RemoteEntry {
                            name: name.clone(),
                            path: item.path().to_string_lossy().into_owned(),
                            last_modified: mtime(&item.path()),
                            size: meta.len() as i64,
                            is_directory: meta.is_dir(),
                        });
                    }
                    Ok(Some(entries))
                }
                Err(_) => Ok(None), // 对应 Java null
            }
        }
        fn open_file(&self, path: &str) -> io::Result<File> {
            File::open(path)
        }
    }

    struct FailingSource;

    impl ReadSource for FailingSource {
        fn file_exists(&self, _: &str) -> io::Result<bool> {
            Ok(true)
        }
        fn list_files(&self, _: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            Ok(Some(vec![]))
        }
        fn open_file(&self, path: &str) -> io::Result<File> {
            Err(io::Error::other(format!("fail open: {path}")))
        }
    }

    fn dirs(root: &Path) -> (Directory, Directory) {
        (
            Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
        )
    }

    fn file_entry(path: &Path) -> RemoteEntry {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        RemoteEntry {
            name,
            path: path.to_string_lossy().into_owned(),
            last_modified: mtime(path),
            size: fs::metadata(path).map(|m| m.len() as i64).unwrap_or(0),
            is_directory: false,
        }
    }

    fn dir_entry(path: &Path) -> RemoteEntry {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        RemoteEntry {
            name,
            path: path.to_string_lossy().into_owned(),
            last_modified: mtime(path),
            size: 0,
            is_directory: true,
        }
    }

    // -------------------------------------------------------------------------

    #[test]
    fn single_file_produces_file_block_and_end_points() {
        let root = temp_root("single");
        let f = root.join("a.txt");
        fs::write(&f, b"AAA").unwrap();
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(4)),
            vec![file_entry(&f)],
            local.clone(),
            remote.clone(),
            2,
        );
        rfc.run(&MockSource).unwrap();

        let b = rfc.take_block();
        assert!(!b.is_special());
        assert!(b.is_file());
        assert_eq!(b.file_index, 0);
        assert_eq!(b.index, 0);
        assert_eq!(b.total_size, 3);
        assert_eq!(b.data.as_deref(), Some(b"AAA".as_slice()));
        assert_eq!(b.path, local.generate_transfer_path(&f.to_string_lossy(), &remote));

        for _ in 0..2 {
            let ep = rfc.take_block();
            assert!(ep.is_special());
            assert_eq!(ep.path, "END_POINT");
        }
    }

    #[test]
    fn directory_preorder_and_file_index_semantics() {
        let root = temp_root("dir");
        fs::write(root.join("t1.txt"), b"AAA").unwrap();
        fs::create_dir(root.join("sub")).unwrap();
        fs::write(root.join("sub").join("t2.txt"), b"BB").unwrap();
        let (local, _remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(4)),
            vec![dir_entry(&root)],
            local.clone(),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
            2,
        );
        rfc.run(&MockSource).unwrap();

        // 排空队列（END_POINT×2 结束）
        let mut blocks = Vec::new();
        let mut end_points = 0;
        loop {
            let b = rfc.take_block();
            if b.is_special() && b.path == "END_POINT" {
                end_points += 1;
            }
            blocks.push(b);
            if end_points == 2 {
                break;
            }
        }

        // 首块 = 根目录 FOLDER 记录（file_index=0, is_directory, data=None）
        assert_eq!(blocks[0].file_index, 0);
        assert!(blocks[0].is_directory());
        assert!(blocks[0].data.is_none());
        // 末尾 2 块 = END_POINT
        // 总计 6 块：根 FOLDER + t1 + sub FOLDER + t2 + 2×EP
        assert_eq!(blocks.len(), 6);
        let end_points = blocks.iter().filter(|b| b.is_special()).count();
        assert_eq!(end_points, 2);

        // 中间 3 块：t1 FILE、sub FOLDER、t2 FILE（read_dir 顺序不定，但先序不变量成立）
        let folder_positions: Vec<usize> = blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| b.is_directory())
            .map(|(i, _)| i)
            .collect();
        assert_eq!(folder_positions.len(), 2);
        assert_eq!(folder_positions[0], 0); // 根 FOLDER 必为第一块

        let file_blocks: Vec<&FileBlock> = blocks
            .iter()
            .filter(|b| b.is_file() && !b.is_special())
            .collect();
        assert_eq!(file_blocks.len(), 2);
        let t2 = file_blocks.iter().find(|b| b.data.as_deref() == Some(b"BB".as_slice())).unwrap();
        let t1 = file_blocks.iter().find(|b| b.data.as_deref() == Some(b"AAA".as_slice())).unwrap();
        // 先序：sub 的 FOLDER 块先于 t2 的 FILE 块
        let sub_folder_pos = blocks
            .iter()
            .enumerate()
            .find(|(_, b)| b.is_directory() && b.path.ends_with("sub"))
            .map(|(i, _)| i)
            .unwrap();
        let t2_pos = blocks
            .iter()
            .position(|b| b.data.as_deref() == Some(b"BB".as_slice()))
            .unwrap();
        assert!(sub_folder_pos < t2_pos);
        // fileIndex 连续性：根=0、{t1,sub}=1/2、t2=另一值（不依赖 read_dir 顺序）
        let mut indices: Vec<i32> = blocks
            .iter()
            .filter(|b| !b.is_special())
            .map(|b| b.file_index)
            .collect();
        indices.sort_unstable();
        assert_eq!(indices, vec![0, 1, 2, 3]);
        assert_eq!(t1.total_size, 3);
        assert_eq!(t2.total_size, 2);
        assert_eq!(t1.index, 0);
        assert_eq!(t2.index, 0);
    }

    #[test]
    fn nonexistent_file_skipped_without_consuming_index() {
        let root = temp_root("skip");
        let present = root.join("a.txt");
        fs::write(&present, b"AAA").unwrap();
        let missing = root.join("nope.txt"); // 不存在
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(2)),
            vec![file_entry(&missing), file_entry(&present)],
            local,
            remote,
            1,
        );
        rfc.run(&MockSource).unwrap();

        let b = rfc.take_block();
        // 缺失文件不消耗 fileIndex → 存在文件仍为 0
        assert_eq!(b.file_index, 0);
        assert!(b.path.ends_with("a.txt")); // 传输路径（generateTransferPath 结果）
    }

    #[test]
    fn zero_length_file_sends_index0_length0() {
        let root = temp_root("zero");
        let f = root.join("empty.txt");
        fs::write(&f, b"").unwrap();
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(2)),
            vec![file_entry(&f)],
            local,
            remote,
            1,
        );
        rfc.run(&MockSource).unwrap();

        let b = rfc.take_block();
        assert!(b.is_file());
        assert_eq!(b.index, 0);
        assert_eq!(b.total_size, 0);
        assert_eq!(b.data.as_deref(), Some([].as_slice()));
        assert_eq!(b.get_length(), 0);
    }

    #[test]
    fn read_error_posts_n_blocks_and_propagates() {
        let root = temp_root("rerr");
        let f = root.join("a.txt");
        fs::write(&f, b"AAA").unwrap();
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(2)),
            vec![file_entry(&f)],
            local,
            remote,
            3,
        );
        let err = rfc.run(&FailingSource).unwrap_err();
        assert!(err.to_string().contains("fail open"));

        for _ in 0..3 {
            let b = rfc.take_block();
            assert!(b.is_special());
            assert_eq!(b.path, "READ_ERROR");
        }
    }

    #[test]
    fn multi_chunk_file_preserves_content_and_positions() {
        let root = temp_root("chunk");
        let f = root.join("big.bin");
        let content: Vec<u8> = (0..(2 * BLOCK_SIZE + BLOCK_SIZE / 2))
            .map(|i| (i % 251) as u8)
            .collect();
        fs::write(&f, &content).unwrap();
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(4)),
            vec![file_entry(&f)],
            local,
            remote,
            2,
        );
        rfc.run(&MockSource).unwrap();

        let mut chunks: Vec<FileBlock> = Vec::new();
        loop {
            let b = rfc.take_block();
            if b.is_special() {
                break;
            }
            chunks.push(b);
        }
        assert_eq!(chunks.len(), 3); // 1MB + 1MB + 0.5MB
        assert_eq!(chunks[0].data.as_ref().map(|d| d.len()), Some(BLOCK_SIZE));
        assert_eq!(chunks[1].data.as_ref().map(|d| d.len()), Some(BLOCK_SIZE));
        assert_eq!(chunks[2].data.as_ref().map(|d| d.len()), Some(BLOCK_SIZE / 2));
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(c.index, i as i32);
            assert_eq!(c.total_size, content.len() as i64);
            assert_eq!(c.get_start_position(), i as i64 * BLOCK_SIZE as i64);
        }
        let mut joined = Vec::new();
        for c in &chunks {
            joined.extend_from_slice(c.data.as_ref().unwrap());
        }
        assert_eq!(joined, content);
    }

    #[test]
    fn shutdown_by_write_error_recycles_and_posts_n_first() {
        let root = temp_root("shutdown");
        let f = root.join("a.txt");
        fs::write(&f, b"AAA").unwrap();
        let (local, remote) = dirs(&root);

        let rfc = Arc::new(ReadFileCall::new(
            Arc::new(BufferPool::new(2)),
            vec![file_entry(&f)],
            local,
            remote,
            2,
        ));
        rfc.run(&MockSource).unwrap();
        assert_eq!(rfc.buffers.len(), 1); // 一个区块被数据块持有

        rfc.shutdown_by_write_error();
        assert_eq!(rfc.buffers.len(), 2); // 全部回收

        let b1 = rfc.take_block();
        let b2 = rfc.take_block();
        assert!(b1.is_special() && b1.path == "WRITE_ERROR");
        assert!(b2.is_special() && b2.path == "WRITE_ERROR");
        // 数据块仍在队列中（队头之后）
        let b3 = rfc.take_block();
        assert_eq!(b3.data.as_deref(), Some(b"AAA".as_slice()));
    }

    #[test]
    fn shutdown_by_connection_break_posts_n_minus_1_interrupts() {
        let root = temp_root("break");
        let f = root.join("a.txt");
        fs::write(&f, b"AAA").unwrap();
        let (local, remote) = dirs(&root);

        let rfc = ReadFileCall::new(
            Arc::new(BufferPool::new(2)),
            vec![file_entry(&f)],
            local,
            remote,
            3,
        );
        rfc.run(&MockSource).unwrap();

        rfc.shutdown_by_connection_break();

        let b1 = rfc.take_block();
        let b2 = rfc.take_block();
        assert!(b1.is_special() && b1.path == "INTERRUPT");
        assert!(b2.is_special() && b2.path == "INTERRUPT");
        let b3 = rfc.take_block();
        assert!(!b3.is_special()); // 数据块（N-1 个 INTERRUPT 后）
    }

    #[test]
    fn take_block_blocks_until_producer_runs() {
        let root = temp_root("blocking");
        let (local, remote) = dirs(&root);
        let rfc = Arc::new(ReadFileCall::new(
            Arc::new(BufferPool::new(1)),
            vec![],
            local,
            remote,
            1,
        ));

        let r = Arc::clone(&rfc);
        let handle = std::thread::spawn(move || r.take_block());
        std::thread::sleep(std::time::Duration::from_millis(50));
        // 无文件 → run 投 1 个 END_POINT，唤醒阻塞的 take_block
        rfc.run(&MockSource).unwrap();
        let b = handle.join().unwrap();
        assert!(b.is_special());
        assert_eq!(b.path, "END_POINT");
    }
}