//! 接收线程（每通道 1 个，DL_<name> 等价）。对应 ReceiveFileCall.java。
//!
//! 循环读 short 头分发：FOLDER/FILE 读字段入本通道写队列；EOF 结束本通道；
//! END_OF_INTERRUPTED/READ_ERROR/WRITE_ERROR 取消整个写线程；未知 short 静默跳过。

use std::io::{self, Read, Write};
use std::sync::Arc;
use std::time::Instant;

use crate::codec::Codec;
use crate::engine::block::{FileBlock, BLOCK_SIZE};
use crate::engine::transfer_ids;
use crate::engine::{
    SharedCallback, SharedWriteTarget, TransferConnection, ERROR_TYPE_EXCEPTION,
    ERROR_TYPE_INTERRUPT, ERROR_TYPE_READ_ERROR, ERROR_TYPE_WRITE_ERROR,
};

/// 写端接口（消费者定义；T12 WriteFileCall 实现，T14 编排注入）。
///
/// 对应 WriteFileCall.java 的 getBuffer/putBlock/finishChannel/cancel。
/// Java 的 getBuffer 声明 InterruptedException（阻塞于缓冲池 take）；Rust 版
/// BufferPool::take 不可失败，统一以 io::Result 返回以便与 putBlock 等对齐。
pub trait WriteTarget {
    /// getBuffer 等价：从缓冲池取一个区块（池空即阻塞）。
    fn get_buffer(&self) -> io::Result<Vec<u8>>;
    /// putBlock 等价：块入本通道队列并唤醒写线程。
    fn put_block(&self, block: FileBlock, t_index: usize) -> io::Result<()>;
    /// finishChannel 等价：标记本通道结束并唤醒写线程。
    fn finish_channel(&self, t_index: usize) -> io::Result<()>;
    /// cancel 等价：停止写线程并回收所有未写块。
    fn cancel(&self) -> io::Result<()>;
}

/// 接收线程（ReceiveFileCall.java 等价）。
///
/// 设计说明（已声明偏差 d）：Java 的 `connection.channel` 在接收流程中仅被本通道
/// 接收线程使用（单线程访问），故 Rust 版将流（Codec）移交本结构独占。
pub struct ReceiveFileCall<W: Read + Write> {
    write_call: SharedWriteTarget,
    t_index: usize,
    channel: Codec<W>,
    callback: SharedCallback,
    connection: Arc<TransferConnection>,
    i_name: String,
}

impl<W: Read + Write> ReceiveFileCall<W> {
    pub fn new(
        t_index: usize,
        connection: Arc<TransferConnection>,
        write_call: SharedWriteTarget,
        callback: SharedCallback,
        channel: Codec<W>,
    ) -> Self {
        // Java 构造函数：connection.resetTotalTrafficInfo()
        connection.reset_total_traffic();
        let i_name = connection.i_name.clone();
        Self {
            write_call,
            t_index,
            channel,
            callback,
            connection,
            i_name,
        }
    }

    /// 对应 Callable.call()（ReceiveFileCall.java）。
    pub fn run(&mut self) -> io::Result<()> {
        let start = Instant::now();
        match self.run_inner(start) {
            Ok(()) => Ok(()),
            Err(e) => {
                // Java catch (IOException)：finishChannel + onChannelError(EXCEPTION) + 上抛
                self.write_call.finish_channel(self.t_index)?;
                self.callback.on_channel_error(
                    &self.i_name,
                    ERROR_TYPE_EXCEPTION,
                    Some(&e.to_string()),
                );
                Err(e)
            }
        }
    }

    fn run_inner(&mut self, start: Instant) -> io::Result<()> {
        loop {
            let header = self.channel.read_i16()?;
            match header {
                transfer_ids::FOLDER => {
                    let file_index = self.channel.read_i32()?;
                    let path = self.channel.read_utf()?;
                    let last_modified = self.channel.read_i64()?;
                    // Java：new FileBlock(false, fileIndex, path, lastModified, 0, 0, null)
                    self.write_call.put_block(
                        FileBlock::new(false, file_index, path, last_modified, 0, 0, None),
                        self.t_index,
                    )?;
                }
                transfer_ids::FILE => {
                    let file_index = self.channel.read_i32()?;
                    let path = self.channel.read_utf()?;
                    let last_modified = self.channel.read_i64()?;
                    let total_size = self.channel.read_i64()?;
                    let index = self.channel.read_i32()?;
                    let length = self.channel.read_i32()?;
                    self.callback.on_file_downloading(
                        &self.i_name,
                        &path,
                        index as i64 * BLOCK_SIZE as i64 + length as i64,
                        total_size,
                    );
                    // Java：buffer.clear(); buffer.limit(length);
                    let mut buffer = self.write_call.get_buffer()?;
                    buffer.clear();
                    buffer.resize(length as usize, 0);
                    // Java：while (hasRemaining) { read; read==-1 → EOFException; addDownloadedBytes(read) }
                    // Java ByteBuffer 的 position 随每次 read 自动前移；Rust 需显式维护
                    // offset，向 buffer[offset..] 续读（若读 buffer[..remaining] 会在短读后
                    // 从缓冲区头部重写，破坏已读数据）。
                    let mut offset = 0usize;
                    while offset < length as usize {
                        let n = self.channel.read_raw(&mut buffer[offset..])?;
                        if n == 0 {
                            // Java：read == -1 → throw new EOFException()
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected end of stream (EOF)",
                            ));
                        }
                        self.connection.add_downloaded_bytes(n as i64);
                        offset += n;
                    }
                    // Java 循环后另有 channel.readFully(buffer)——此时 buffer 已满，
                    // 实际为空操作，忠实保留语义（不重复读取）。
                    self.write_call.put_block(
                        FileBlock::new(
                            true,
                            file_index,
                            path,
                            last_modified,
                            total_size,
                            index,
                            Some(buffer),
                        ),
                        self.t_index,
                    )?;
                }
                transfer_ids::EOF => {
                    self.write_call.finish_channel(self.t_index)?;
                    self.callback.on_channel_complete(
                        &self.i_name,
                        self.connection.total_traffic().download_traffic,
                        start.elapsed().as_millis() as i64,
                    );
                    return Ok(());
                }
                transfer_ids::END_OF_INTERRUPTED => {
                    self.write_call.cancel()?;
                    self.callback.on_channel_error(&self.i_name, ERROR_TYPE_INTERRUPT, None);
                    return Ok(());
                }
                transfer_ids::END_OF_READ_ERROR => {
                    self.write_call.cancel()?;
                    self.callback.on_channel_error(&self.i_name, ERROR_TYPE_READ_ERROR, None);
                    return Ok(());
                }
                transfer_ids::END_OF_WRITE_ERROR => {
                    self.write_call.cancel()?;
                    self.callback.on_channel_error(&self.i_name, ERROR_TYPE_WRITE_ERROR, None);
                    return Ok(());
                }
                // 未知 short 头：静默忽略，循环继续（Java switch 无 default 分支）。
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::engine::TransferFileCallback;
    use crate::engine::TrafficInfo;

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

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

    /// 构造线上字节序列。
    fn wire(build: impl FnOnce(&mut Codec<BufRW>)) -> Vec<u8> {
        let mut c = Codec::new(BufRW(Vec::new()));
        build(&mut c);
        c.into_inner().0
    }

    struct MockWrite {
        pool: crate::engine::block::BufferPool,
        blocks: Mutex<Vec<(FileBlock, usize)>>,
        finished: Mutex<Vec<usize>>,
        canceled: Mutex<bool>,
    }

    impl MockWrite {
        fn new(pool_size: usize) -> Self {
            Self {
                pool: crate::engine::block::BufferPool::new(pool_size),
                blocks: Mutex::new(Vec::new()),
                finished: Mutex::new(Vec::new()),
                canceled: Mutex::new(false),
            }
        }
    }

    impl WriteTarget for MockWrite {
        fn get_buffer(&self) -> io::Result<Vec<u8>> {
            Ok(self.pool.take())
        }
        fn put_block(&self, block: FileBlock, t_index: usize) -> io::Result<()> {
            self.blocks.lock().unwrap().push((block, t_index));
            Ok(())
        }
        fn finish_channel(&self, t_index: usize) -> io::Result<()> {
            self.finished.lock().unwrap().push(t_index);
            Ok(())
        }
        fn cancel(&self) -> io::Result<()> {
            *self.canceled.lock().unwrap() = true;
            Ok(())
        }
    }

    #[derive(Default)]
    struct MockCallback {
        downloading: Mutex<Vec<(String, String, i64, i64)>>,
        completed: Mutex<Vec<(String, i64, i64)>>,
        errors: Mutex<Vec<(String, i32, Option<String>)>>,
    }

    impl TransferFileCallback for MockCallback {
        fn on_file_uploading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_file_downloading(&self, i_name: &str, path: &str, target_size: i64, total_size: i64) {
            self.downloading.lock().unwrap().push((
                i_name.to_string(),
                path.to_string(),
                target_size,
                total_size,
            ));
        }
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

    fn spawn_receive(
        bytes: Vec<u8>,
        pool_size: usize,
    ) -> (
        Arc<MockWrite>,
        Arc<MockCallback>,
        ReceiveFileCall<std::io::Cursor<Vec<u8>>>,
    ) {
        let conn = Arc::new(TransferConnection::new("ch1"));
        let write = Arc::new(MockWrite::new(pool_size));
        let cb = Arc::new(MockCallback::default());
        let rfc = ReceiveFileCall::new(
            0,
            conn,
            Arc::clone(&write) as SharedWriteTarget,
            Arc::clone(&cb) as SharedCallback,
            Codec::new(std::io::Cursor::new(bytes)),
        );
        (write, cb, rfc)
    }

    // -------------------------------------------------------------------------

    #[test]
    fn folder_record_enters_queue_without_data() {
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::FOLDER).unwrap();
            c.write_i32(2).unwrap();
            c.write_utf("/sdcard/pics").unwrap();
            c.write_i64(1700000000000).unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });
        let (write, _cb, mut rfc) = spawn_receive(bytes, 2);
        rfc.run().unwrap();

        let blocks = write.blocks.lock().unwrap();
        assert_eq!(blocks.len(), 1);
        let (b, t_index) = &blocks[0];
        assert!(!b.is_file);
        assert_eq!(b.file_index, 2);
        assert_eq!(b.path, "/sdcard/pics");
        assert_eq!(b.last_modified, 1700000000000);
        assert_eq!(b.total_size, 0);
        assert_eq!(b.index, 0);
        assert!(b.data.is_none());
        assert_eq!(*t_index, 0);
        assert_eq!(*write.finished.lock().unwrap(), vec![0]);
    }

    #[test]
    fn file_record_fills_data_and_accumulates_traffic() {
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap();
            c.write_utf("/sdcard/a.txt").unwrap();
            c.write_i64(1700000000000).unwrap();
            c.write_i64(3).unwrap(); // totalSize
            c.write_i32(1).unwrap(); // index
            c.write_i32(3).unwrap(); // length
            c.write_raw(b"AAA").unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });
        let (write, cb, mut rfc) = spawn_receive(bytes, 2);
        rfc.run().unwrap();

        // onFileDownloading(target = index*BLOCK_SIZE + length)
        let downloading = cb.downloading.lock().unwrap();
        assert_eq!(downloading.len(), 1);
        assert_eq!(downloading[0].0, "ch1");
        assert_eq!(downloading[0].1, "/sdcard/a.txt");
        assert_eq!(downloading[0].2, BLOCK_SIZE as i64 + 3);
        assert_eq!(downloading[0].3, 3);

        let blocks = write.blocks.lock().unwrap();
        assert_eq!(blocks.len(), 1);
        let (b, _) = &blocks[0];
        assert!(b.is_file);
        assert_eq!(b.file_index, 0);
        assert_eq!(b.total_size, 3);
        assert_eq!(b.index, 1);
        assert_eq!(b.data.as_deref(), Some(b"AAA".as_slice()));
    }

    #[test]
    fn eof_finishes_channel_and_reports_complete_with_traffic() {
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap();
            c.write_utf("/sdcard/a.txt").unwrap();
            c.write_i64(0).unwrap();
            c.write_i64(5).unwrap();
            c.write_i32(0).unwrap();
            c.write_i32(5).unwrap();
            c.write_raw(b"AAAAA").unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });
        let (write, cb, mut rfc) = spawn_receive(bytes, 2);
        rfc.run().unwrap();

        assert_eq!(*write.finished.lock().unwrap(), vec![0]);
        assert!(!*write.canceled.lock().unwrap());
        let completed = cb.completed.lock().unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].0, "ch1");
        assert_eq!(completed[0].1, 5); // downloadTraffic
        assert!(completed[0].2 >= 0); // elapsed >= 0
    }

    #[test]
    fn special_headers_cancel_write_thread_with_matching_error() {
        // END_OF_INTERRUPTED → cancel + ERROR_TYPE_INTERRUPT
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::END_OF_INTERRUPTED).unwrap();
        });
        let (write, cb, mut rfc) = spawn_receive(bytes, 1);
        rfc.run().unwrap();
        assert!(*write.canceled.lock().unwrap());
        assert!(write.finished.lock().unwrap().is_empty());
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, "ch1");
        assert_eq!(errors[0].1, ERROR_TYPE_INTERRUPT);
        assert_eq!(errors[0].2, None);

        // END_OF_READ_ERROR → ERROR_TYPE_READ_ERROR
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::END_OF_READ_ERROR).unwrap();
        });
        let (_write, cb, mut rfc) = spawn_receive(bytes, 1);
        rfc.run().unwrap();
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1, ERROR_TYPE_READ_ERROR);

        // END_OF_WRITE_ERROR → ERROR_TYPE_WRITE_ERROR
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::END_OF_WRITE_ERROR).unwrap();
        });
        let (_write, cb, mut rfc) = spawn_receive(bytes, 1);
        rfc.run().unwrap();
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1, ERROR_TYPE_WRITE_ERROR);
    }

    #[test]
    fn unknown_short_header_is_silently_skipped() {
        // 未知 short（999）应被静默跳过，后续 EOF 正常处理
        let bytes = wire(|c| {
            c.write_i16(999).unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });
        let (write, cb, mut rfc) = spawn_receive(bytes, 1);
        rfc.run().unwrap();

        assert_eq!(*write.finished.lock().unwrap(), vec![0]);
        assert_eq!(cb.completed.lock().unwrap().len(), 1);
        assert!(cb.errors.lock().unwrap().is_empty());
        assert!(write.blocks.lock().unwrap().is_empty());
    }

    #[test]
    fn truncated_data_raises_eof_exception_path() {
        // length=5 但数据只有 3 字节 → EOFException → catch：finishChannel + EXCEPTION + 上抛
        let bytes = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap();
            c.write_utf("/sdcard/a.txt").unwrap();
            c.write_i64(0).unwrap();
            c.write_i64(5).unwrap();
            c.write_i32(0).unwrap();
            c.write_i32(5).unwrap();
            c.write_raw(b"AAA").unwrap(); // 只有 3 字节
        });
        let (write, cb, mut rfc) = spawn_receive(bytes, 2);
        let err = rfc.run().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        assert_eq!(*write.finished.lock().unwrap(), vec![0]);
        let errors = cb.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1, ERROR_TYPE_EXCEPTION);
        assert!(errors[0].2.is_some());
        // 数据块未入队（异常发生在 putBlock 之前）
        assert!(write.blocks.lock().unwrap().is_empty());
    }

    #[test]
    fn constructor_resets_total_traffic() {
        let conn = Arc::new(TransferConnection::new("ch1"));
        conn.add_downloaded_bytes(100);
        assert_eq!(conn.total_traffic().download_traffic, 100);

        let write = Arc::new(MockWrite::new(1));
        let cb = Arc::new(MockCallback::default());
        let _rfc = ReceiveFileCall::new(
            0,
            Arc::clone(&conn),
            write as SharedWriteTarget,
            cb as SharedCallback,
            Codec::new(std::io::Cursor::new(Vec::new())),
        );
        assert_eq!(conn.total_traffic().download_traffic, 0);
    }
}