//! 发送线程（SendFileCall 等价，规格 §3.2 步骤 3）。
//!
//! 复刻要点（SendFileCall.java）：
//! - 构造时 `connection.resetTotalTrafficInfo()` 清零累计流量；
//! - 与同操作的其他发送线程共享同一 ReadFileCall 队列 FIFO 竞争 take_block（动态负载均衡）；
//! - 特殊块（file_index == -1）：Java 用引用相等 `==` 区分四种，Rust 按 path 匹配；
//!   END_POINT → 写 EOF(3) + onChannelComplete(name, totalTraffic.upload, 耗时)；
//!   INTERRUPT → 写 END_OF_INTERRUPTED(4) + onChannelError(INTERRUPT, null)；
//!   READ_ERROR → 写 END_OF_READ_ERROR(5) + onChannelError(READ_ERROR, null)；
//!   WRITE_ERROR → 写 END_OF_WRITE_ERROR(6) + onChannelError(WRITE_ERROR, null)；
//!   随后线程退出；未知特殊块 → 静默退出（Java if 链无 else）；
//! - FOLDER 记录：short(1) + int(fileIndex) + UTF(path) + long(lastModified)，无数据字段；
//! - FILE 记录：上述 + long(totalSize) + int(index) + int(length) + 裸数据；
//!   写后 recycleBuffer + addUploadedBytes(length)；
//! - 异常：回收当前块（data 为 None 则跳过——Java 此处会 NPE，已声明偏差）
//!   → shutdownByConnectionBreak（队头投 N-1 个 INTERRUPT）→ onChannelError(EXCEPTION, e) → 上抛。
//!
//! 已声明偏差：Java `takeBlock()` 可被中断（InterruptedException），此时 fileBlock
//! 持有上一轮已回收块并二次回收；Rust take_block 不可失败，该边角不可达。

use std::io::{self, Read, Write};
use std::sync::Arc;
use std::time::Instant;

use crate::codec::Codec;
use crate::engine::block::FileBlock;
use crate::engine::read::ReadFileCall;
use crate::engine::transfer_ids;
use crate::engine::{
    SharedCallback, TransferConnection, ERROR_TYPE_EXCEPTION, ERROR_TYPE_INTERRUPT,
    ERROR_TYPE_READ_ERROR, ERROR_TYPE_WRITE_ERROR,
};

/// 发送线程（每通道 1 个，UL_<name> 等价）。
pub struct SendFileCall<W: Read + Write> {
    read_file_call: Arc<ReadFileCall>,
    connection: Arc<TransferConnection>,
    channel: Codec<W>,
    callback: SharedCallback,
}

impl<W: Read + Write> SendFileCall<W> {
    pub fn new(
        read_file_call: Arc<ReadFileCall>,
        connection: Arc<TransferConnection>,
        channel: Codec<W>,
        callback: SharedCallback,
    ) -> Self {
        // Java 构造函数：connection.resetTotalTrafficInfo()
        connection.reset_total_traffic();
        Self {
            read_file_call,
            connection,
            channel,
            callback,
        }
    }

    /// 对应 Callable.call()（SendFileCall.java）。
    pub fn run(&mut self) -> io::Result<()> {
        let start = Instant::now();
        let mut file_block: Option<FileBlock> = None;
        loop {
            match self.step(&mut file_block, start) {
                Ok(true) => return Ok(()), // 特殊块 → 线程退出
                Ok(false) => continue,
                Err(e) => {
                    // Java catch：回收当前块（否则该 Buffer 丢失）。
                    // data 为 None 时跳过——Java 此处 buffers.add(null) 会 NPE（已声明偏差）。
                    if let Some(data) = file_block.as_mut().and_then(|fb| fb.data.take()) {
                        self.read_file_call.recycle_buffer(data);
                    }
                    // 通知其他传输通道停止传输（自身通道已退出 → N-1 个 INTERRUPT）
                    self.read_file_call.shutdown_by_connection_break();
                    self.callback.on_channel_error(
                        &self.connection.i_name,
                        ERROR_TYPE_EXCEPTION,
                        Some(&e.to_string()),
                    );
                    return Err(e);
                }
            }
        }
    }

    /// 单步：取块并处理。返回 Ok(true) = 特殊块（退出）；Ok(false) = 继续。
    fn step(&mut self, file_block: &mut Option<FileBlock>, start: Instant) -> io::Result<bool> {
        let block = self.read_file_call.take_block();
        *file_block = Some(block);

        // 特殊块（fileIndex == -1）
        {
            let b = file_block.as_ref().unwrap();
            if b.file_index == -1 {
                match b.path.as_str() {
                    "END_POINT" => {
                        self.channel.write_i16(transfer_ids::EOF)?;
                        self.callback.on_channel_complete(
                            &self.connection.i_name,
                            self.connection.total_traffic().upload_traffic,
                            start.elapsed().as_millis() as i64,
                        );
                    }
                    "INTERRUPT" => {
                        self.channel.write_i16(transfer_ids::END_OF_INTERRUPTED)?;
                        self.callback.on_channel_error(
                            &self.connection.i_name,
                            ERROR_TYPE_INTERRUPT,
                            None,
                        );
                    }
                    "READ_ERROR" => {
                        self.channel.write_i16(transfer_ids::END_OF_READ_ERROR)?;
                        self.callback.on_channel_error(
                            &self.connection.i_name,
                            ERROR_TYPE_READ_ERROR,
                            None,
                        );
                    }
                    "WRITE_ERROR" => {
                        self.channel.write_i16(transfer_ids::END_OF_WRITE_ERROR)?;
                        self.callback.on_channel_error(
                            &self.connection.i_name,
                            ERROR_TYPE_WRITE_ERROR,
                            None,
                        );
                    }
                    // Java if 链无 else：未知特殊块静默退出
                    _ => {}
                }
                return Ok(true);
            }
        }

        // FOLDER/FILE 记录头
        {
            let b = file_block.as_ref().unwrap();
            let is_file = b.is_file;
            self.channel
                .write_i16(if is_file { transfer_ids::FILE } else { transfer_ids::FOLDER })?;
            self.channel.write_i32(b.file_index)?;
            self.channel.write_utf(&b.path)?;
            self.channel.write_i64(b.last_modified)?;
            if !is_file {
                return Ok(false); // FOLDER 记录无数据字段
            }
            self.channel.write_i64(b.total_size)?;
            self.channel.write_i32(b.index)?;
            self.channel.write_i32(b.get_length() as i32)?;

            self.callback.on_file_uploading(
                &self.connection.i_name,
                &b.path,
                b.get_start_position() + b.get_length(),
                b.total_size,
            );

            // data.flip() + channel.write(data)：Rust 直接整块写出（等价）
            if let Some(data) = &b.data {
                self.channel.write_raw(data)?;
            }
        }

        // 写出成功 → 回收区块 + 累计上传流量
        let length = file_block.as_ref().unwrap().get_length();
        if let Some(data) = file_block.as_mut().unwrap().data.take() {
            self.read_file_call.recycle_buffer(data);
        }
        self.connection.add_uploaded_bytes(length);
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::UNIX_EPOCH;

    use super::*;
    use crate::engine::RemoteEntry;
    use crate::engine::TransferFileCallback;
    use crate::engine::TrafficInfo;
    use crate::platform::directory::{Directory, FILE_SYSTEM_UNIX, FILE_SYSTEM_WINDOWS};

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_root(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hfx_send_{tag}_{}_{}", std::process::id(), n));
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

    impl crate::engine::read::ReadSource for MockSource {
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
                Err(_) => Ok(None),
            }
        }
        fn open_file(&self, path: &str) -> io::Result<fs::File> {
            fs::File::open(path)
        }
    }

    struct FailingSource;

    impl crate::engine::read::ReadSource for FailingSource {
        fn file_exists(&self, _: &str) -> io::Result<bool> {
            Ok(true)
        }
        fn list_files(&self, _: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            Ok(Some(vec![]))
        }
        fn open_file(&self, path: &str) -> io::Result<fs::File> {
            Err(io::Error::other(format!("fail open: {path}")))
        }
    }

    #[derive(Default)]
    struct MockCallback {
        completed: Mutex<Vec<(String, i64, i64)>>,
        errors: Mutex<Vec<(String, i32, Option<String>)>>,
        uploading: Mutex<Vec<(String, String, i64, i64)>>,
    }

    impl TransferFileCallback for MockCallback {
        fn on_file_uploading(&self, i_name: &str, path: &str, target_size: i64, total_size: i64) {
            self.uploading.lock().unwrap().push((
                i_name.to_string(),
                path.to_string(),
                target_size,
                total_size,
            ));
        }
        fn on_file_downloading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_speed_info(&self, _: &[TrafficInfo]) {}
        fn on_channel_complete(&self, i_name: &str, traffic: i64, time: i64) {
            self.completed.lock().unwrap().push((i_name.to_string(), traffic, time));
        }
        fn on_channel_error(&self, i_name: &str, error_type: i32, message: Option<&str>) {
            self.errors.lock().unwrap().push((
                i_name.to_string(),
                error_type,
                message.map(|s| s.to_string()),
            ));
        }
        fn on_read_file_error(&self, _: &str) {}
        fn on_write_file_error(&self, _: &str) {}
        fn on_complete(&self, _: bool, _: i64, _: i64) {}
        fn on_incomplete(&self) {}
    }

    /// 写满 limit 字节后失败的流（同时实现 Read 以满足 Codec 约束）。
    struct FailingWriter {
        limit: usize,
        written: usize,
    }

    impl Write for FailingWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.written + buf.len() > self.limit {
                return Err(io::Error::other("write failed"));
            }
            self.written += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Read for FailingWriter {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
    }

    /// 收集写入字节的流（Read 恒返回 EOF，满足 Codec 的 Read+Write 约束）。
    struct BufRW(Vec<u8>);

    impl Read for BufRW {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
    }

    impl Write for BufRW {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn setup(
        content: &[u8],
        operate: usize,
    ) -> (
        Arc<ReadFileCall>,
        Arc<TransferConnection>,
        Arc<crate::engine::block::BufferPool>,
    ) {
        let root = temp_root("t");
        let f = root.join("a.txt");
        fs::write(&f, content).unwrap();
        let local = Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS);
        let remote = Directory::new("/sdcard/", FILE_SYSTEM_UNIX);
        let pool = Arc::new(crate::engine::block::BufferPool::new(4));
        let rfc = Arc::new(ReadFileCall::new(
            Arc::clone(&pool),
            vec![RemoteEntry {
                name: "a.txt".to_string(),
                path: f.to_string_lossy().into_owned(),
                last_modified: mtime(&f),
                size: content.len() as i64,
                is_directory: false,
            }],
            local,
            remote,
            operate,
        ));
        let conn = Arc::new(TransferConnection::new("ch1"));
        (rfc, conn, pool)
    }

    // -------------------------------------------------------------------------

    #[test]
    fn file_record_and_end_point_flow() {
        let (rfc, conn, pool) = setup(b"AAA", 1);
        rfc.run(&MockSource).unwrap();
        assert_eq!(pool.len(), 3); // 4 - 1（数据块持有 1 个）

        let cb = Arc::new(MockCallback::default());
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            Arc::clone(&conn),
            Codec::new(BufRW(Vec::new())),
            Arc::clone(&cb) as SharedCallback,
        );
        sfc.run().unwrap();

        // 解码输出：FILE 记录 + EOF
        let out = sfc.channel.into_inner().0;
        let mut dec = Codec::new(std::io::Cursor::new(out));
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::FILE);
        assert_eq!(dec.read_i32().unwrap(), 0); // fileIndex
        let path = dec.read_utf().unwrap();
        assert!(path.ends_with("a.txt"));
        assert!(dec.read_i64().unwrap() >= 0); // lastModified
        assert_eq!(dec.read_i64().unwrap(), 3); // totalSize
        assert_eq!(dec.read_i32().unwrap(), 0); // index
        assert_eq!(dec.read_i32().unwrap(), 3); // length
        assert_eq!(dec.read_raw_n(3).unwrap(), b"AAA");
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::EOF);

        // 回调：onFileUploading(target=start+length=3, total=3)；onChannelComplete(traffic=3)
        let uploading = cb.uploading.lock().unwrap();
        assert_eq!(uploading.len(), 1);
        assert_eq!(uploading[0].2, 3); // targetSize
        assert_eq!(uploading[0].3, 3); // totalSize
        let completed = cb.completed.lock().unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].1, 3); // uploadTraffic
        assert_eq!(completed[0].0, "ch1");

        // 流量累计 + 缓冲归还
        assert_eq!(conn.total_traffic().upload_traffic, 3);
    }

    #[test]
    fn folder_record_has_no_data_fields() {
        let root = temp_root("folder");
        let local = Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS);
        let remote = Directory::new("/sdcard/", FILE_SYSTEM_UNIX);
        let rfc = Arc::new(ReadFileCall::new(
            Arc::new(crate::engine::block::BufferPool::new(2)),
            vec![RemoteEntry {
                name: "root".to_string(),
                path: root.to_string_lossy().into_owned(),
                last_modified: mtime(&root),
                size: 0,
                is_directory: true,
            }],
            local.clone(),
            remote.clone(),
            1,
        ));
        rfc.run(&MockSource).unwrap(); // [FOLDER, EP]

        let cb = Arc::new(MockCallback::default());
        let conn = Arc::new(TransferConnection::new("ch1"));
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            conn,
            Codec::new(BufRW(Vec::new())),
            Arc::clone(&cb) as SharedCallback,
        );
        sfc.run().unwrap();

        let out = sfc.channel.into_inner().0;
        let mut dec = Codec::new(std::io::Cursor::new(out));
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::FOLDER);
        assert_eq!(dec.read_i32().unwrap(), 0);
        let path = dec.read_utf().unwrap();
        // 根目录条目 path == 本地目录本身 → Java 语义下生成 remote.path + 全路径段
        let expected = local.generate_transfer_path(&root.to_string_lossy(), &remote);
        assert_eq!(path, expected);
        assert!(dec.read_i64().unwrap() >= 0); // lastModified
        // 无数据字段 → 直接终止记录
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::EOF);
    }

    #[test]
    fn interrupt_special_block_writes_4_and_calls_interrupt_error() {
        let (rfc, conn, _pool) = setup(b"AAA", 2);
        rfc.run(&MockSource).unwrap();
        rfc.shutdown_by_connection_break(); // 队头 1 个 INTERRUPT（N-1=1）

        let cb = Arc::new(MockCallback::default());
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            Arc::clone(&conn),
            Codec::new(BufRW(Vec::new())),
            Arc::clone(&cb) as SharedCallback,
        );
        sfc.run().unwrap();

        let out = sfc.channel.into_inner().0;
        let mut dec = Codec::new(std::io::Cursor::new(out));
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::END_OF_INTERRUPTED);
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1, ERROR_TYPE_INTERRUPT);
        assert_eq!(errors[0].2, None);
    }

    #[test]
    fn write_error_special_block_writes_6() {
        let (rfc, conn, _pool) = setup(b"AAA", 2);
        rfc.run(&MockSource).unwrap();
        rfc.shutdown_by_write_error(); // 队头 2 个 WRITE_ERROR（N=2）

        let cb = Arc::new(MockCallback::default());
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            Arc::clone(&conn),
            Codec::new(BufRW(Vec::new())),
            Arc::clone(&cb) as SharedCallback,
        );
        sfc.run().unwrap();

        let out = sfc.channel.into_inner().0;
        let mut dec = Codec::new(std::io::Cursor::new(out));
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::END_OF_WRITE_ERROR);
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors[0].1, ERROR_TYPE_WRITE_ERROR);
    }

    #[test]
    fn read_error_special_block_writes_5() {
        let root = temp_root("rerr");
        let f = root.join("a.txt");
        fs::write(&f, b"AAA").unwrap();
        let local = Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS);
        let remote = Directory::new("/sdcard/", FILE_SYSTEM_UNIX);
        let rfc = Arc::new(ReadFileCall::new(
            Arc::new(crate::engine::block::BufferPool::new(2)),
            vec![RemoteEntry {
                name: "a.txt".to_string(),
                path: f.to_string_lossy().into_owned(),
                last_modified: 0,
                size: 3,
                is_directory: false,
            }],
            local,
            remote,
            1,
        ));
        rfc.run(&FailingSource).unwrap_err(); // [READ_ERROR]

        let cb = Arc::new(MockCallback::default());
        let conn = Arc::new(TransferConnection::new("ch1"));
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            conn,
            Codec::new(BufRW(Vec::new())),
            Arc::clone(&cb) as SharedCallback,
        );
        sfc.run().unwrap();

        let out = sfc.channel.into_inner().0;
        let mut dec = Codec::new(std::io::Cursor::new(out));
        assert_eq!(dec.read_i16().unwrap(), transfer_ids::END_OF_READ_ERROR);
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors[0].1, ERROR_TYPE_READ_ERROR);
    }

    #[test]
    fn write_failure_recycles_block_and_posts_interrupt() {
        let (rfc, conn, pool) = setup(b"AAA", 2);
        rfc.run(&MockSource).unwrap();

        let cb = Arc::new(MockCallback::default());
        // limit=0：第一次 write_i16 即失败
        let mut sfc = SendFileCall::new(
            Arc::clone(&rfc),
            Arc::clone(&conn),
            Codec::new(FailingWriter {
                limit: 0,
                written: 0,
            }),
            Arc::clone(&cb) as SharedCallback,
        );
        let err = sfc.run().unwrap_err();
        assert!(err.to_string().contains("write failed"));

        // 回调 EXCEPTION + 消息
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1, ERROR_TYPE_EXCEPTION);
        assert!(errors[0].2.is_some());

        // 当前块已回收（catch 回收 + shutdownByConnectionBreak 内 recycleAllBuffer 不重复）
        // 池：4 → rfc.run 取 1 → 3 → 失败回收 → 4
        assert_eq!(pool.len(), 4);
        let b = rfc.take_block();
        assert!(b.is_special());
        assert_eq!(b.path, "INTERRUPT");
    }

    #[test]
    fn constructor_resets_total_traffic() {
        let (rfc, conn, _pool) = setup(b"AAA", 1);
        conn.add_uploaded_bytes(100);
        assert_eq!(conn.total_traffic().upload_traffic, 100);

        let _sfc = SendFileCall::new(
            Arc::clone(&rfc),
            Arc::clone(&conn),
            Codec::new(BufRW(Vec::new())),
            Arc::new(MockCallback::default()) as SharedCallback,
        );
        // 构造时清零累计流量
        assert_eq!(conn.total_traffic().upload_traffic, 0);
    }
}