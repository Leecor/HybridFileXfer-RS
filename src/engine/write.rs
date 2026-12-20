//! 写线程（1 个，FileWrite 等价）。对应 WriteFileCall.java（核心归并逻辑）
//! 与 JdkWriteFileCall.java（平台文件操作，抽象方法由 WriteFileSystem trait 承载，
//! T16 platform/files.rs 落地）。
//!
//! 每通道一个队列；循环取所有队头中全局最小 (fileIndex, index) 的块落盘；
//! 终止条件 `canceled || (allFinished && allQueuesEmpty)`（Mutex+Condvar，
//! 循环 while 判定防唤醒丢失——规格 §3.4.1）。

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::sync::{Arc, Condvar, Mutex};

use crate::engine::block::{BufferPool, FileBlock};
use crate::engine::receive::WriteTarget;

/// 平台文件操作（JdkWriteFileCall.java 抽象方法等价；T16 实现）。
///
/// 设计说明（已声明偏差）：Java 的 closeFile() 关闭实例持有的 RandomAccessFile/FileChannel；
/// Rust 的 File 在 drop 时关闭，故无需 close_file 抽象方法（写线程以 take/drop 关闭）。
pub trait WriteFileSystem {
    /// createParentDirIfNotExists：父目录不存在则创建（JdkWriteFileCall：根目录直接返回）。
    fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()>;
    /// tryMkdirs：同名是文件则先删再建目录（mkdirOrThrow 语义）。
    fn try_mkdirs(&self, path: &str) -> io::Result<()>;
    /// createAndOpenFile：RandomAccessFile(path,"rw") + setLength 等价——创建/打开并预分配（或截断）到 length。
    fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<File>;
    /// setFileLastModified：失败返回 false（调用方打印 Warning）。
    fn set_file_last_modified(&self, path: &str, time: i64) -> io::Result<bool>;
}

/// 让 `Arc<F>` 直接可用（测试与 T14/T16 注入共享文件系统）。
impl<F: WriteFileSystem + ?Sized> WriteFileSystem for Arc<F> {
    fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
        (**self).create_parent_dir_if_not_exists(path)
    }
    fn try_mkdirs(&self, path: &str) -> io::Result<()> {
        (**self).try_mkdirs(path)
    }
    fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<File> {
        (**self).create_and_open_file(path, length)
    }
    fn set_file_last_modified(&self, path: &str, time: i64) -> io::Result<bool> {
        (**self).set_file_last_modified(path, time)
    }
}

/// 写线程共享状态（Java 以 synchronized + wait/notify 保护；Rust 用 Mutex+Condvar）。
struct Shared {
    /// 每通道一个队列（Java dequeArray）。
    deque_array: Vec<VecDeque<FileBlock>>,
    /// 每通道结束标记（Java channelFinished）。
    channel_finished: Vec<bool>,
    canceled: bool,
}

/// 写线程（WriteFileCall.java 等价）。
pub struct WriteFileCall<F: WriteFileSystem> {
    buffers: Arc<BufferPool>,
    shared: Mutex<Shared>,
    not_empty: Condvar,
    fs: F,
}

impl<F: WriteFileSystem> WriteFileCall<F> {
    pub fn new(buffers: Arc<BufferPool>, deque_count: usize, fs: F) -> Self {
        Self {
            buffers,
            shared: Mutex::new(Shared {
                deque_array: (0..deque_count).map(|_| VecDeque::new()).collect(),
                channel_finished: vec![false; deque_count],
                canceled: false,
            }),
            not_empty: Condvar::new(),
            fs,
        }
    }

    /// 对应 Callable.call()（WriteFileCall.java）。
    pub fn run(&self) -> io::Result<()> {
        match self.run_inner() {
            Ok(()) => Ok(()),
            Err(e) => {
                // Java catch (IOException)：cancel() + 上抛
                self.cancel();
                Err(e)
            }
        }
    }

    fn run_inner(&self) -> io::Result<()> {
        let mut block = match self.take_block() {
            Some(b) => b,
            None => return Ok(()),
        };
        let mut last_block: Option<FileBlock> = None;
        let mut last_channel: Option<File> = None;
        let mut cursor: i64 = 0;

        loop {
            if block.is_directory() {
                // Java：tryMkdirs + 立即 setLastModified
                self.fs.try_mkdirs(&block.path)?;
                self.set_last_modified(&block.path, block.last_modified)?;
                match self.take_block() {
                    Some(b) => block = b,
                    None => break,
                }
                continue;
            }

            // 创建文件父目录（保证后续文件可创建）
            self.fs.create_parent_dir_if_not_exists(&block.path)?;

            // 与上一块同路径则复用已打开文件；否则关闭上一个、新建并预分配
            let mut file = if last_block
                .as_ref()
                .is_some_and(|lb| lb.path == block.path)
            {
                last_channel
                    .take()
                    .expect("same path implies last channel is open")
            } else {
                if last_channel.is_some() {
                    // closeFile()：Rust File drop 即关闭（已声明偏差）
                    drop(last_channel.take());
                    if let Some(lb) = last_block.as_ref() {
                        self.set_last_modified(&lb.path, lb.last_modified)?;
                    }
                }
                let f = self.fs.create_and_open_file(&block.path, block.total_size)?;
                cursor = 0;
                f
            };

            // 乱序正确性靠 seek，不靠顺序（规格 §3.4.2）
            let start = block.get_start_position();
            if cursor != start {
                cursor = start;
                file.seek(SeekFrom::Start(cursor as u64))?;
            }

            // Java：data.flip() + channel.write + cursor += data.position()
            let data = block.data.take().expect("file block carries data");
            file.write_all(&data)?;
            cursor += data.len() as i64;
            // 回收缓冲区块
            self.buffers.recycle(data);
            last_block = Some(block);
            last_channel = Some(file);

            match self.take_block() {
                Some(b) => block = b,
                None => break,
            }
        }

        // 正常退出：关闭最后文件并回设 mtime
        if let Some(lb) = last_block {
            drop(last_channel.take()); // closeFile()
            self.set_last_modified(&lb.path, lb.last_modified)?;
        }
        Ok(())
    }

    /// setLastModified：失败打印硬编码 Warning（WriteFileCall.java）。
    fn set_last_modified(&self, path: &str, time: i64) -> io::Result<()> {
        if !self.fs.set_file_last_modified(path, time)? {
            println!("Warning! file cannot set last modified:{}", path);
        }
        Ok(())
    }

    /// cancel() 等价：标记取消 + 回收所有队列中未写块（Java 不清空队列、不置空块 data；
    /// 取消后写线程退出，队列块不再被处理，故 Rust 以 data.take() 防二次回收——语义等价）。
    pub fn cancel(&self) {
        let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.canceled = true;
        // Java 忠实：cancel 把队列中块的 buffer 回池，但块本身留在队列中
        // （Java cancel 不置空 data；takeBlock 先 pop 后查 canceled，call() 循环
        // 不检查 canceled → 取消后队列中的块仍会逐块写盘并再次回收，
        // buffer 在池中会出现两次）。Rust 无共享引用，以克隆代替共享
        // （已声明偏差：避免别名，池计数与 Java 一致）。
        for queue in shared.deque_array.iter_mut() {
            for block in queue.iter_mut() {
                if let Some(data) = block.data.clone() {
                    self.buffers.recycle(data);
                }
            }
        }
        self.not_empty.notify_one();
    }

    /// takeBlock() 等价：阻塞等待；返回 None 当 `canceled || (allFinished && allQueuesEmpty)`。
    fn take_block(&self) -> Option<FileBlock> {
        let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(block) = try_take_block_internal(&mut shared) {
                return Some(block);
            }
            let all_finished = shared.channel_finished.iter().all(|&f| f);
            let all_empty = shared.deque_array.iter().all(|q| q.is_empty());
            if shared.canceled || (all_finished && all_empty) {
                return None;
            }
            shared = self.not_empty.wait(shared).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// tryTakeBlockInternal：所有队头中取全局最小 (fileIndex, index)（FileBlock.compareTo）。
fn try_take_block_internal(shared: &mut Shared) -> Option<FileBlock> {
    let mut best_i: Option<usize> = None;
    for (i, queue) in shared.deque_array.iter().enumerate() {
        if let Some(head) = queue.front()
            && (best_i.is_none()
                || head.cmp(&shared.deque_array[best_i.expect("checked above")][0])
                    == Ordering::Less)
        {
            best_i = Some(i);
        }
    }
    best_i.map(|i| shared.deque_array[i].pop_front().expect("non-empty checked above"))
}

/// WriteTarget 实现（ReceiveFileCall 消费；T14 编排注入）。
impl<F: WriteFileSystem> WriteTarget for WriteFileCall<F> {
    /// getBuffer 等价（Java 声明 InterruptedException；BufferPool::take 不可失败）。
    fn get_buffer(&self) -> io::Result<Vec<u8>> {
        Ok(self.buffers.take())
    }

    fn put_block(&self, block: FileBlock, t_index: usize) -> io::Result<()> {
        let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.deque_array[t_index].push_back(block);
        self.not_empty.notify_one();
        Ok(())
    }

    fn finish_channel(&self, t_index: usize) -> io::Result<()> {
        let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.channel_finished[t_index] = true;
        self.not_empty.notify_one();
        Ok(())
    }

    fn cancel(&self) -> io::Result<()> {
        WriteFileCall::cancel(self);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use super::*;
    use crate::engine::block::BLOCK_SIZE;

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_root(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hfx_write_{tag}_{}_{}", std::process::id(), n));
        // 先清掉残留：连续测试进程可能复用同一 PID，计数器又从 0 开始，
        // 目录名会与上一轮残留碰撞（create_dir 报 AlreadyExists）。
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// 记录型文件系统：真实落盘 + 记录 mkdirs/open/mtime 调用顺序。
    struct MockFs {
        opens: Mutex<Vec<(String, i64)>>,
        mkdirs: Mutex<Vec<String>>,
        set_mtime: Mutex<Vec<(String, i64)>>,
        fail_open: Mutex<bool>,
    }

    impl MockFs {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                opens: Mutex::new(Vec::new()),
                mkdirs: Mutex::new(Vec::new()),
                set_mtime: Mutex::new(Vec::new()),
                fail_open: Mutex::new(false),
            })
        }
    }

    impl WriteFileSystem for MockFs {
        fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
            if let Some(parent) = Path::new(path).parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            Ok(())
        }

        fn try_mkdirs(&self, path: &str) -> io::Result<()> {
            self.mkdirs.lock().unwrap().push(path.to_string());
            let p = Path::new(path);
            if p.is_file() {
                fs::remove_file(p)?;
            }
            fs::create_dir_all(p)?;
            Ok(())
        }

        fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<File> {
            if *self.fail_open.lock().unwrap() {
                return Err(io::Error::other("open failed"));
            }
            let f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                // Java 忠实：RandomAccessFile(path,"rw") + setLength —— 不截断，
                // 仅预分配/调整长度（乱序重开时保留已有内容）。
                .truncate(false)
                .open(path)?;
            f.set_len(length as u64)?;
            self.opens.lock().unwrap().push((path.to_string(), length));
            Ok(f)
        }

        fn set_file_last_modified(&self, path: &str, time: i64) -> io::Result<bool> {
            self.set_mtime.lock().unwrap().push((path.to_string(), time));
            Ok(true)
        }
    }

    fn file_block(is_file: bool, file_index: i32, path: &str, last_modified: i64, total_size: i64, index: i32, data: Option<Vec<u8>>) -> FileBlock {
        FileBlock::new(is_file, file_index, path, last_modified, total_size, index, data)
    }

    // -------------------------------------------------------------------------

    #[test]
    fn global_min_merge_across_channels() {
        // q0: (fi=1, idx=0)；q1: (fi=0, idx=0) → 全局最小先取 q1 的块
        let root = temp_root("min");
        let fs_ = MockFs::new();
        let wfc = WriteFileCall::new(Arc::new(BufferPool::new(4)), 2, Arc::clone(&fs_));
        let p1 = root.join("a.bin").to_string_lossy().into_owned();
        let p2 = root.join("b.bin").to_string_lossy().into_owned();

        wfc.put_block(file_block(true, 1, &p1, 100, 3, 0, Some(b"XXX".to_vec())), 0).unwrap();
        wfc.put_block(file_block(true, 0, &p2, 200, 3, 0, Some(b"YYY".to_vec())), 1).unwrap();
        wfc.finish_channel(0).unwrap();
        wfc.finish_channel(1).unwrap();

        wfc.run().unwrap();

        let opens = fs_.opens.lock().unwrap();
        assert_eq!(opens.len(), 2);
        assert_eq!(opens[0].0, p2); // fi=0 先落盘
        assert_eq!(opens[1].0, p1);
        assert_eq!(fs::read(&p2).unwrap(), b"YYY");
        assert_eq!(fs::read(&p1).unwrap(), b"XXX");
    }

    #[test]
    fn termination_when_all_finished_and_queues_empty() {
        let fs_ = MockFs::new();
        let wfc = WriteFileCall::new(Arc::new(BufferPool::new(2)), 2, Arc::clone(&fs_));
        wfc.finish_channel(0).unwrap();
        wfc.finish_channel(1).unwrap();
        // 无块 + 全结束 → run 立即正常退出，无任何文件操作
        wfc.run().unwrap();
        assert!(fs_.opens.lock().unwrap().is_empty());
        assert!(fs_.mkdirs.lock().unwrap().is_empty());
    }

    #[test]
    fn cancel_before_run_still_drains_queued_blocks() {
        let root = temp_root("cancel");
        let fs_ = MockFs::new();
        let pool = Arc::new(BufferPool::new(2));
        let wfc = WriteFileCall::new(Arc::clone(&pool), 1, Arc::clone(&fs_));
        // 入队 2 个块，数据取自池（模拟 getBuffer()）→ 池余 0
        let mut d1 = pool.take();
        d1.truncate(3);
        d1.copy_from_slice(b"AAA");
        let mut d2 = pool.take();
        d2.truncate(3);
        d2.copy_from_slice(b"BBB");
        wfc.put_block(file_block(true, 0, &root.join("a.bin").to_string_lossy(), 0, 3, 0, Some(d1)), 0).unwrap();
        wfc.put_block(file_block(true, 1, &root.join("b.bin").to_string_lossy(), 0, 3, 0, Some(d2)), 0).unwrap();
        assert_eq!(pool.len(), 0);

        wfc.cancel();
        // Java 忠实：cancel 把队列中块的 buffer 回池（池 = 2），块留在队列中
        assert_eq!(pool.len(), 2);

        // Java 忠实：takeBlock 先 pop 后查 canceled，call() 循环不检查 canceled →
        // 取消后队列中的块仍逐块写盘，每个 buffer 再次回收（池 = 4）
        wfc.run().unwrap();
        assert_eq!(pool.len(), 4);
        assert_eq!(fs::read(root.join("a.bin")).unwrap(), b"AAA");
        assert_eq!(fs::read(root.join("b.bin")).unwrap(), b"BBB");
        assert_eq!(fs_.opens.lock().unwrap().len(), 2);
    }

    #[test]
    fn directory_block_mkdirs_and_sets_mtime_immediately() {
        let root = temp_root("dir");
        let dir_path = root.join("sub").to_string_lossy().into_owned();
        let fs_ = MockFs::new();
        let wfc = WriteFileCall::new(Arc::new(BufferPool::new(2)), 1, Arc::clone(&fs_));
        wfc.put_block(file_block(false, 0, &dir_path, 12345, 0, 0, None), 0).unwrap();
        wfc.finish_channel(0).unwrap();

        wfc.run().unwrap();

        assert_eq!(*fs_.mkdirs.lock().unwrap(), vec![dir_path.clone()]);
        // 目录块立即回设 mtime；退出时 last_block 为 None → 无额外 mtime
        assert_eq!(*fs_.set_mtime.lock().unwrap(), vec![(dir_path, 12345)]);
        assert!(fs_.opens.lock().unwrap().is_empty());
    }

    #[test]
    fn interleaved_channels_seek_and_preserve_content() {
        // 模拟跨通道乱序：q0 发文件 A（fi=0），q1 发文件 B（fi=0）——
        // (fi,idx) 全局最小导致 A0、B0 平局（q0 先），随后 A1 打断 B →
        // A 被关闭后重开，cursor != start → seek 落盘（规格 §3.4.2）。
        let root = temp_root("seek");
        let pa = root.join("a.bin").to_string_lossy().into_owned();
        let pb = root.join("b.bin").to_string_lossy().into_owned();
        let fs_ = MockFs::new();
        let wfc = WriteFileCall::new(Arc::new(BufferPool::new(4)), 2, Arc::clone(&fs_));

        let total_a = BLOCK_SIZE as i64 + 3;
        // q0：A0（满块）→ A1（尾块）
        wfc.put_block(file_block(true, 0, &pa, 100, total_a, 0, Some(vec![b'A'; BLOCK_SIZE])), 0).unwrap();
        wfc.put_block(file_block(true, 0, &pa, 100, total_a, 1, Some(b"AAA".to_vec())), 0).unwrap();
        // q1：B0
        wfc.put_block(file_block(true, 0, &pb, 200, 3, 0, Some(b"BBB".to_vec())), 1).unwrap();
        wfc.finish_channel(0).unwrap();
        wfc.finish_channel(1).unwrap();

        wfc.run().unwrap();

        // A：偏移 0 起 1MB 'A'，偏移 BLOCK_SIZE 起 "AAA"（seek 落盘）
        let a = fs::read(&pa).unwrap();
        assert_eq!(a.len(), total_a as usize);
        assert!(a[..BLOCK_SIZE].iter().all(|&b| b == b'A'));
        assert_eq!(&a[BLOCK_SIZE..], b"AAA");
        // B：内容完整
        assert_eq!(fs::read(&pb).unwrap(), b"BBB");

        // 打开顺序：A（首次）→ B → A（重开，内容不被截断）
        let opens = fs_.opens.lock().unwrap();
        assert_eq!(opens.len(), 3);
        assert_eq!(opens[0].0, pa);
        assert_eq!(opens[1].0, pb);
        assert_eq!(opens[2].0, pa);

        // mtime 顺序：A（B0 打断关闭时）→ B（A1 打断关闭时）→ A（最后文件退出时）
        let mtime = fs_.set_mtime.lock().unwrap();
        assert_eq!(mtime.len(), 3);
        assert_eq!(mtime[0].0, pa);
        assert_eq!(mtime[0].1, 100);
        assert_eq!(mtime[1].0, pb);
        assert_eq!(mtime[1].1, 200);
        assert_eq!(mtime[2].0, pa);
        assert_eq!(mtime[2].1, 100);
    }

    #[test]
    fn same_path_blocks_reuse_open_file() {
        let root = temp_root("reuse");
        let p = root.join("a.bin").to_string_lossy().into_owned();
        let fs_ = MockFs::new();
        let wfc = WriteFileCall::new(Arc::new(BufferPool::new(4)), 1, Arc::clone(&fs_));
        let total = BLOCK_SIZE as i64 + 3;
        wfc.put_block(file_block(true, 0, &p, 100, total, 0, Some(vec![b'A'; BLOCK_SIZE])), 0).unwrap();
        wfc.put_block(file_block(true, 0, &p, 100, total, 1, Some(b"AAA".to_vec())), 0).unwrap();
        wfc.finish_channel(0).unwrap();

        wfc.run().unwrap();

        // 同路径 → 只打开一次（复用）
        let opens = fs_.opens.lock().unwrap();
        assert_eq!(opens.len(), 1);
        assert_eq!(opens[0].1, total);
        // 退出时回设最后文件 mtime
        assert_eq!(*fs_.set_mtime.lock().unwrap(), vec![(p.clone(), 100)]);
        let a = fs::read(&p).unwrap();
        assert_eq!(a.len(), total as usize);
        assert_eq!(&a[BLOCK_SIZE..], b"AAA");
    }

    #[test]
    fn open_failure_cancels_and_rethrows() {
        let root = temp_root("fail");
        let p = root.join("a.bin").to_string_lossy().into_owned();
        let fs_ = MockFs::new();
        *fs_.fail_open.lock().unwrap() = true;
        let pool = Arc::new(BufferPool::new(2));
        let wfc = WriteFileCall::new(Arc::clone(&pool), 1, Arc::clone(&fs_));
        // 模拟 getBuffer()：池取 1 → 池余 1
        let mut data = pool.take();
        data.truncate(3);
        wfc.put_block(file_block(true, 0, &p, 0, 3, 0, Some(data)), 0).unwrap();
        wfc.finish_channel(0).unwrap();

        let err = wfc.run().unwrap_err();
        assert!(err.to_string().contains("open failed"));
        // Java 忠实行为：当前块已脱离队列，cancel 只回收队列中剩余块 →
        // 当前块的 buffer 丢失（池仍为 1，不会恢复为 2）。
        assert_eq!(pool.len(), 1);
    }
}