//! 传输引擎（Java core 等价）：缓冲池与块（block）、读/发/收/写线程、编排。
//!
//! 本文件同时承载引擎共享状态（规格 §3.1 公共状态）：
//! TransferConnection/TrafficInfo（流量统计）、transfer_ids（TransferIdentifiers）、
//! TransferFileCallback（回调契约，T16 main.rs 实现）。

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::codec::Codec;
use crate::engine::block::BufferPool;
use crate::engine::read::{ReadFileCall, ReadSource};
use crate::engine::receive::ReceiveFileCall;
use crate::engine::send::SendFileCall;
use crate::engine::speed::SpeedMonitor;
use crate::engine::write::{WriteFileCall, WriteFileSystem};
use crate::platform::directory::Directory;

pub mod block;
pub mod read;
pub mod send;
pub mod receive;
pub mod write;
pub mod speed;

/// Java core.bean.RemoteFile 等价（读线程消费 path/is_directory/last_modified；
/// name/size 供 T15 LIST_FILES 序列化复用）。不排序（对齐 Utils.listRemoteFiles）。
#[derive(Debug, Clone)]
pub struct RemoteEntry {
    pub name: String,
    pub path: String,
    pub last_modified: i64,
    pub size: i64,
    pub is_directory: bool,
}

// ---------------------------------------------------------------------------
// 传输标识符（TransferIdentifiers.java，规格 §2.3）
// ---------------------------------------------------------------------------

/// END_POINT 仅内存内特殊块标记，不上线；FILE_SLICE 已定义未使用（保留）。
pub mod transfer_ids {
    #[allow(dead_code)] // 忠实保留 Java TransferIdentifiers；生产路径用字符串字面量
    pub const END_POINT: i16 = -1;
    pub const FILE: i16 = 0;
    pub const FOLDER: i16 = 1;
    #[allow(dead_code)] // 忠实保留 Java TransferIdentifiers（Java 中同样未使用）
    pub const FILE_SLICE: i16 = 2;
    pub const EOF: i16 = 3;
    pub const END_OF_INTERRUPTED: i16 = 4;
    pub const END_OF_READ_ERROR: i16 = 5;
    pub const END_OF_WRITE_ERROR: i16 = 6;
}

// ---------------------------------------------------------------------------
// 流量统计（TransferConnection.java / TrafficInfo.java，规格 §3.1）
// ---------------------------------------------------------------------------

/// TrafficInfo 等价。Java 的 iName 字段在 PC 端不可观察（周期回调为空实现），省略。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TrafficInfo {
    pub upload_traffic: i64,
    pub download_traffic: i64,
}

/// TransferConnection 等价。
///
/// 设计说明：Java 的 `connection.channel`（DataByteChannel）在发送流程中仅被本通道的
/// 发送线程使用、接收流程中仅被本通道的接收线程使用（单线程访问），故 Rust 版将流
/// （Codec）移交 SendFileCall/ReceiveFileCall 独占，TransferConnection 仅保留名称与
/// 流量计数，语义等价。流量计数用互斥锁（对齐 Java synchronized）。
pub struct TransferConnection {
    pub i_name: String,
    current: Mutex<TrafficInfo>,
    total: Mutex<TrafficInfo>,
}

impl TransferConnection {
    pub fn new(i_name: impl Into<String>) -> Self {
        Self {
            i_name: i_name.into(),
            current: Mutex::new(TrafficInfo::default()),
            total: Mutex::new(TrafficInfo::default()),
        }
    }

    pub fn add_uploaded_bytes(&self, byte_count: i64) {
        let mut cur = self.current.lock().unwrap_or_else(|e| e.into_inner());
        let mut tot = self.total.lock().unwrap_or_else(|e| e.into_inner());
        cur.upload_traffic += byte_count;
        tot.upload_traffic += byte_count;
    }

    pub fn add_downloaded_bytes(&self, byte_count: i64) {
        let mut cur = self.current.lock().unwrap_or_else(|e| e.into_inner());
        let mut tot = self.total.lock().unwrap_or_else(|e| e.into_inner());
        cur.download_traffic += byte_count;
        tot.download_traffic += byte_count;
    }

    /// resetCurrentTrafficInfo 等价：取出当前流量并清零（保留 total）。
    pub fn reset_current_traffic(&self) -> TrafficInfo {
        let mut cur = self.current.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *cur)
    }

    /// resetTotalTrafficInfo 等价：清零累计流量（SendFileCall/ReceiveFileCall 构造时调用）。
    pub fn reset_total_traffic(&self) -> TrafficInfo {
        let mut tot = self.total.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *tot)
    }

    pub fn total_traffic(&self) -> TrafficInfo {
        *self.total.lock().unwrap_or_else(|e| e.into_inner())
    }
}

// ---------------------------------------------------------------------------
// 回调契约（TransferFileCallback.java；T16 main.rs 实现，PC 端周期回调为空实现）
// ---------------------------------------------------------------------------

/// 错误类型（对应 TransferFileCallback 的 ERROR_TYPE_* 常量）。
pub const ERROR_TYPE_EXCEPTION: i32 = 1;
pub const ERROR_TYPE_INTERRUPT: i32 = 2;
pub const ERROR_TYPE_READ_ERROR: i32 = 3;
pub const ERROR_TYPE_WRITE_ERROR: i32 = 4;

pub trait TransferFileCallback {
    fn on_file_uploading(&self, i_name: &str, path: &str, target_size: i64, total_size: i64);
    fn on_file_downloading(&self, i_name: &str, path: &str, target_size: i64, total_size: i64);
    fn on_speed_info(&self, traffic_info_list: &[TrafficInfo]);
    fn on_channel_complete(&self, i_name: &str, traffic: i64, time: i64);
    /// message：异常信息（EXCEPTION 时为 e.toString()）或 None（其余类型）。
    fn on_channel_error(&self, i_name: &str, error_type: i32, message: Option<&str>);
    fn on_read_file_error(&self, message: &str);
    fn on_write_file_error(&self, message: &str);
    fn on_complete(&self, is_upload: bool, traffic: i64, time: i64);
    /// 传输通道有其中一个断开时。
    fn on_incomplete(&self);
}

/// 跨线程共享回调：`thread::spawn` 闭包要求 Send+Sync（规格 §4.7
/// FutureTask+Thread → std::thread::spawn 映射）。T16 main.rs 实现端满足。
pub type SharedCallback = Arc<dyn TransferFileCallback + Send + Sync>;

/// 跨线程共享写目标：WriteFileCall → 各 ReceiveFileCall（规格 §4.7）。
pub type SharedWriteTarget = Arc<dyn receive::WriteTarget + Send + Sync>;

// ---------------------------------------------------------------------------
// 编排（HFXService.java 等价；规格 §3.2 发送 / §3.3 接收 / §4.7 并发映射）
// ---------------------------------------------------------------------------

/// FutureTask.get() 等价：成功 → None；失败 → 错误消息。
///
/// 已声明偏差：Java 以 ExecutionException.cause.toString() 取消息（InterruptedException
/// 同路径处理）；Rust 以 io::Error::to_string() 近似，线程 panic 以下载 payload
/// （&str/String 优先，其余以固定文案）表示。
fn join_failed(r: Result<io::Result<()>, Box<dyn std::any::Any + Send>>) -> Option<String> {
    match r {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(panic) => {
            if let Some(s) = panic.downcast_ref::<&str>() {
                Some((*s).to_string())
            } else if let Some(s) = panic.downcast_ref::<String>() {
                Some(s.clone())
            } else {
                Some("worker thread panicked".to_string())
            }
        }
    }
}

/// sendFiles 等价（HFXService.java:23-90；规格 §3.2）。
///
/// 线程编排（规格 §4.7）：FileRead → SpeedMonitor(1s) → N×UL_；主线程阻塞于控制通道
/// read_bool 等待接收端确认，随后 join 各发送线程与读线程。
///
/// 设计说明（已声明偏差）：Java HFXService 为抽象类，buffers/ctChannel/connections
/// 为字段、文件操作烘焙于 createReadFileCall 子类；Rust 以自由函数 + 显式参数承载，
/// ReadSource 按值移入读线程独占（Java 子类实例即被读线程独占，语义等价）。
/// channels 与 connections 按索引一一对应（Java 通道随 TransferConnection 持有，
/// Rust 移交各发送线程独占——见 TransferConnection 设计说明）。
/// 控制通道与数据通道为独立泛型流类型（生产环境通常同型，如 TcpStream；
/// 分离仅为单元测试模拟便利，语义与 Java 单一 DataByteChannel 等价）。
///
/// 返回值语义（对齐 Java）：
/// - Ok(false)：控制通道读失败，或某发送线程失败（均 on_incomplete）；
/// - Ok(true)：正常完成（on_complete），或写端错误（on_write_file_error +
///   shutdown_by_write_error），或读线程错误（on_read_file_error）。
// 参数数量与 HFXService 字段（buffers/ctChannel/connections）+ 编排所需参数
// 一一对应；超过 clippy 阈值但不拆分，保持与 Java 的直接对应关系。
#[allow(clippy::too_many_arguments)]
pub fn send_files<S, V, W>(
    buffers: Arc<BufferPool>,
    files: Vec<RemoteEntry>,
    local_dir: Directory,
    remote_dir: Directory,
    connections: Vec<Arc<TransferConnection>>,
    source: S,
    ct_channel: &mut Codec<W>,
    channels: Vec<Codec<V>>,
    callback: SharedCallback,
) -> io::Result<bool>
where
    S: ReadSource + Send + 'static,
    V: Read + Write + Send + 'static,
    W: Read + Write + Send + 'static,
{
    // Java：createReadFileCall + FileRead 线程（最先启动）。
    let read_call = Arc::new(ReadFileCall::new(
        Arc::clone(&buffers),
        files,
        local_dir,
        remote_dir,
        connections.len(),
    ));
    let read_handle = {
        let rc = Arc::clone(&read_call);
        thread::spawn(move || rc.run(&source))
    };

    // 测速线程：1 秒周期（对齐 Java 硬编码 1000ms；speed.rs 参数化仅为可测试性）。
    let speed = SpeedMonitor::spawn(
        connections.clone(),
        callback.clone(),
        Duration::from_secs(1),
    );

    let start = Instant::now();
    let mut send_handles: Vec<JoinHandle<io::Result<()>>> = Vec::new();
    for (connection, channel) in connections.iter().cloned().zip(channels) {
        let mut sfc = SendFileCall::new(
            Arc::clone(&read_call),
            connection,
            channel,
            callback.clone(),
        );
        send_handles.push(thread::spawn(move || sfc.run()));
    }

    // 主线程阻塞等待控制通道确认（false = 接收端写错误，附 errMsg）。
    let complete = match ct_channel.read_bool() {
        Ok(v) => v,
        Err(_) => {
            // Java：IOException → speed.cancel + onIncomplete + return false
            speed.cancel();
            callback.on_incomplete();
            return Ok(false);
        }
    };
    speed.cancel();

    if !complete {
        // Java：readUTF 取错误消息；shutdownByWriteError 通知读线程停止。
        let err_msg = ct_channel.read_utf()?;
        callback.on_write_file_error(&err_msg);
        read_call.shutdown_by_write_error();
        return Ok(true);
    }

    // join 各发送线程：任一失败 → onIncomplete + return false。
    for handle in send_handles {
        if join_failed(handle.join()).is_some() {
            callback.on_incomplete();
            return Ok(false);
        }
    }

    let mut total_upload = 0i64;
    for connection in &connections {
        total_upload += connection.reset_total_traffic().upload_traffic;
    }

    // Java：try { readFileTask.get(); ctChannel.writeBoolean(true); }
    // catch (ExecutionException | InterruptedException) → writeBoolean(false) +
    // writeUTF(ex) + onReadFileError + return true。注意：writeBoolean(true) 的
    // IOException 不在 catch 范围 → 上抛（此处以 ? 传播，语义一致）。
    match join_failed(read_handle.join()) {
        None => {
            ct_channel.write_bool(true)?;
        }
        Some(ex) => {
            ct_channel.write_bool(false)?;
            ct_channel.write_utf(&ex)?;
            callback.on_read_file_error(&ex);
            return Ok(true);
        }
    }

    callback.on_complete(true, total_upload, start.elapsed().as_millis() as i64);
    Ok(true)
}

/// receiveFiles 等价（HFXService.java:92-148；规格 §3.3）。
///
/// 线程编排（规格 §4.7）：SpeedMonitor(1s) → N×DL_ → FileWrite；主线程先 join 写线程，
/// 再 join 各接收线程，最后与控制通道交换确认。
///
/// 设计说明（已声明偏差）：Java 的 createWriteFileCall 抽象由具体参数 `fs`
/// （WriteFileSystem 实现）承载；WriteFileCall 在 DL 线程启动之后才启动（对齐 Java 顺序）。
/// channels 与 connections 按索引一一对应。控制通道与数据通道为独立泛型流类型
/// （生产环境通常同型；分离仅为单元测试模拟便利）。
///
/// 返回值语义（对齐 Java）：
/// - Ok(false)：某接收线程失败（写线程正常 → writeBoolean(true) + on_incomplete）；
/// - Ok(true)：正常完成（on_complete 或 on_read_file_error），或写线程错误
///   （writeBoolean(false) + writeUTF + on_write_file_error）。
pub fn receive_files<F, V, W>(
    buffers: Arc<BufferPool>,
    connections: Vec<Arc<TransferConnection>>,
    fs: F,
    ct_channel: &mut Codec<W>,
    channels: Vec<Codec<V>>,
    callback: SharedCallback,
) -> io::Result<bool>
where
    F: WriteFileSystem + Send + Sync + 'static,
    V: Read + Write + Send + 'static,
    W: Read + Write + Send + 'static,
{
    // Java：createWriteFileCall（先创建；写线程在 DL 线程之后才启动）。
    // 写线程以具体类型运行（Java FileWrite future task 直接调用 WriteFileCall.call），
    // DL 线程经 SharedWriteTarget 接口访问（getBuffer/putBlock/finishChannel/cancel）。
    let write_call = Arc::new(WriteFileCall::new(buffers, connections.len(), fs));
    let write_target: SharedWriteTarget = write_call.clone();
    let start = Instant::now();

    let speed = SpeedMonitor::spawn(
        connections.clone(),
        callback.clone(),
        Duration::from_secs(1),
    );

    // 每通道一个接收线程（DL_<name>）。
    let mut dl_handles: Vec<JoinHandle<io::Result<()>>> = Vec::new();
    for (i, (connection, channel)) in connections.iter().cloned().zip(channels).enumerate() {
        let mut rfc = ReceiveFileCall::new(
            i,
            connection,
            Arc::clone(&write_target),
            callback.clone(),
            channel,
        );
        dl_handles.push(thread::spawn(move || rfc.run()));
    }

    // FileWrite 线程（Java：DL 线程之后启动）。
    let write_handle = {
        let wc = Arc::clone(&write_call);
        thread::spawn(move || wc.run())
    };

    // 先 join 写线程：失败 → 对方传输通道已出问题、本端写线程正常 → 通知 + 上抛消息。
    if let Some(ex) = join_failed(write_handle.join()) {
        speed.cancel();
        ct_channel.write_bool(false)?;
        ct_channel.write_utf(&ex)?;
        callback.on_write_file_error(&ex);
        return Ok(true);
    }

    // 再 join 各接收线程：失败 → 写线程没问题，通知对方 + onIncomplete。
    for handle in dl_handles {
        if join_failed(handle.join()).is_some() {
            speed.cancel();
            ct_channel.write_bool(true)?;
            callback.on_incomplete();
            return Ok(false);
        }
    }

    speed.cancel();
    ct_channel.write_bool(true)?;
    if ct_channel.read_bool()? {
        let mut total_download = 0i64;
        for connection in &connections {
            total_download += connection.reset_total_traffic().download_traffic;
        }
        callback.on_complete(false, total_download, start.elapsed().as_millis() as i64);
    } else {
        let msg = ct_channel.read_utf()?;
        callback.on_read_file_error(&msg);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::fs;
    use std::net::{TcpListener, TcpStream};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::platform::directory::{FILE_SYSTEM_UNIX, FILE_SYSTEM_WINDOWS};

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_root(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hfx_svc_{tag}_{}_{}", std::process::id(), n));
        // 先清掉残留：连续测试进程可能复用同一 PID，计数器又从 0 开始，
        // 目录名会与上一轮残留碰撞（create_dir 报 AlreadyExists）。
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn file_entry(root: &Path, name: &str, content: &[u8]) -> RemoteEntry {
        let f = root.join(name);
        fs::write(&f, content).unwrap();
        RemoteEntry {
            name: name.to_string(),
            path: f.to_string_lossy().into_owned(),
            last_modified: 0,
            size: content.len() as i64,
            is_directory: false,
        }
    }

    /// 记录编排级回调（complete/incomplete/文件级错误）。
    #[derive(Default)]
    struct RecordCallback {
        complete: Mutex<Vec<(bool, i64)>>,
        incomplete: AtomicUsize,
        write_file_error: Mutex<Vec<String>>,
        read_file_error: Mutex<Vec<String>>,
    }

    impl TransferFileCallback for RecordCallback {
        fn on_file_uploading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_file_downloading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_speed_info(&self, _: &[TrafficInfo]) {}
        fn on_channel_complete(&self, _: &str, _: i64, _: i64) {}
        fn on_channel_error(&self, _: &str, _: i32, _: Option<&str>) {}
        fn on_read_file_error(&self, msg: &str) {
            self.read_file_error.lock().unwrap().push(msg.to_string());
        }
        fn on_write_file_error(&self, msg: &str) {
            self.write_file_error.lock().unwrap().push(msg.to_string());
        }
        fn on_complete(&self, is_upload: bool, traffic: i64, _: i64) {
            self.complete.lock().unwrap().push((is_upload, traffic));
        }
        fn on_incomplete(&self) {
            self.incomplete.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// 临时目录读平台钩子（JdkReadFileCall 等价，简化）。
    struct TempSource;

    impl ReadSource for TempSource {
        fn file_exists(&self, path: &str) -> io::Result<bool> {
            Ok(Path::new(path).exists())
        }
        fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            let mut entries = Vec::new();
            match fs::read_dir(path) {
                Ok(rd) => {
                    for item in rd.flatten() {
                        let meta = item.metadata().unwrap();
                        entries.push(RemoteEntry {
                            name: item.file_name().to_string_lossy().into_owned(),
                            path: item.path().to_string_lossy().into_owned(),
                            last_modified: 0,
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

    /// 打开文件即失败的源（读线程走 READ_ERROR 路径）。
    struct FailingSource;

    impl ReadSource for FailingSource {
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

    /// 临时目录写平台钩子（JdkWriteFileCall 等价，简化）。
    struct TempFs;

    impl WriteFileSystem for TempFs {
        fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
            if let Some(parent) = Path::new(path).parent() {
                fs::create_dir_all(parent)?;
            }
            Ok(())
        }
        fn try_mkdirs(&self, path: &str) -> io::Result<()> {
            let p = Path::new(path);
            if !p.exists() {
                fs::create_dir_all(p)?;
            }
            Ok(())
        }
        fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<fs::File> {
            let f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            f.set_len(length as u64)?;
            Ok(f)
        }
        fn set_file_last_modified(&self, _: &str, _: i64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// 创建文件即失败的文件系统（写线程走 EXCEPTION 路径）。
    struct FailingFs;

    impl WriteFileSystem for FailingFs {
        fn create_parent_dir_if_not_exists(&self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn try_mkdirs(&self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn create_and_open_file(&self, path: &str, _: i64) -> io::Result<fs::File> {
            Err(io::Error::other(format!("fail create: {path}")))
        }
        fn set_file_last_modified(&self, _: &str, _: i64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// 双向模拟流：读（输入队列）与写（输出缓冲）相互独立——Java DataByteChannel 等价。
    #[derive(Default)]
    struct Duplex {
        input: Mutex<VecDeque<u8>>,
        output: Mutex<Vec<u8>>,
    }

    impl Duplex {
        fn with_input(bytes: &[u8]) -> Self {
            Self {
                input: Mutex::new(bytes.iter().copied().collect()),
                output: Mutex::new(Vec::new()),
            }
        }
    }

    impl Read for Duplex {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let mut input = self.input.lock().unwrap();
            if input.is_empty() {
                return Ok(0);
            }
            let n = buf.len().min(input.len());
            for (i, b) in input.drain(..n).enumerate() {
                buf[i] = b;
            }
            Ok(n)
        }
    }

    impl Write for Duplex {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.output.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// 写收集汇（Read 恒 EOF，满足 Codec 的 Read+Write 约束）。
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

    /// 恒失败的汇（发送线程走 EXCEPTION 路径）。
    struct FailingSink;

    impl Read for FailingSink {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
    }

    impl Write for FailingSink {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("channel broken"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn wire(build: impl FnOnce(&mut Codec<BufRW>)) -> Vec<u8> {
        let mut c = Codec::new(BufRW(Vec::new()));
        build(&mut c);
        c.into_inner().0
    }

    // -------------------------------------------------------------------------

    #[test]
    fn send_files_complete() {
        let root = temp_root("send_ok");
        let entry = file_entry(&root, "a.txt", b"hello");
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        // 控制通道预置 true：接收端确认
        let mut ct = Codec::new(Duplex::with_input(&[1u8]));
        let result = send_files(
            Arc::new(BufferPool::new(2)),
            vec![entry],
            Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
            vec![Arc::clone(&conn)],
            TempSource,
            &mut ct,
            vec![Codec::new(BufRW(Vec::new()))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(result);

        let complete = cb.complete.lock().unwrap();
        assert_eq!(complete.len(), 1);
        assert!(complete[0].0); // is_upload = true
        assert_eq!(complete[0].1, 5); // 上传总流量 = 文件字节数
        assert_eq!(cb.incomplete.load(Ordering::SeqCst), 0);

        // 控制通道收到 true（Java：ctChannel.writeBoolean(true)）
        let duplex = ct.into_inner();
        assert_eq!(*duplex.output.lock().unwrap(), vec![1u8]);
    }

    #[test]
    fn send_files_write_error_returns_true() {
        let root = temp_root("send_werr");
        let entry = file_entry(&root, "a.txt", b"hello");
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        // 控制通道：false + UTF("disk")
        let mut ct = Codec::new(Duplex::with_input(&[
            0u8,
            0x00,
            0x04,
            b'd',
            b'i',
            b's',
            b'k',
        ]));
        let result = send_files(
            Arc::new(BufferPool::new(2)),
            vec![entry],
            Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
            vec![Arc::clone(&conn)],
            TempSource,
            &mut ct,
            vec![Codec::new(BufRW(Vec::new()))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(result); // Java：写端错误 → return true
        let werr = cb.write_file_error.lock().unwrap();
        assert_eq!(werr.len(), 1);
        assert_eq!(werr[0], "disk");
        assert!(cb.complete.lock().unwrap().is_empty());
    }

    #[test]
    fn send_files_channel_failure_returns_false() {
        let root = temp_root("send_fail");
        let entry = file_entry(&root, "a.txt", b"hello");
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        let mut ct = Codec::new(Duplex::with_input(&[1u8]));
        let result = send_files(
            Arc::new(BufferPool::new(2)),
            vec![entry],
            Directory::new(&root.to_string_lossy(), FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
            vec![Arc::clone(&conn)],
            TempSource,
            &mut ct,
            vec![Codec::new(FailingSink)], // 数据通道首写即失败
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(!result); // Java：ExecutionException → onIncomplete + return false
        assert_eq!(cb.incomplete.load(Ordering::SeqCst), 1);
        assert!(cb.complete.lock().unwrap().is_empty());
    }

    #[test]
    fn send_files_read_error_returns_true() {
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        let mut ct = Codec::new(Duplex::with_input(&[1u8]));
        let result = send_files(
            Arc::new(BufferPool::new(2)),
            vec![RemoteEntry {
                name: "a.txt".to_string(),
                path: "missing.txt".to_string(),
                last_modified: 0,
                size: 5,
                is_directory: false,
            }],
            Directory::new("/", FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard/", FILE_SYSTEM_UNIX),
            vec![Arc::clone(&conn)],
            FailingSource, // file_exists=true，open_file 失败 → 读线程 READ_ERROR
            &mut ct,
            vec![Codec::new(BufRW(Vec::new()))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(result);
        assert_eq!(cb.read_file_error.lock().unwrap().len(), 1);
        assert!(cb.complete.lock().unwrap().is_empty());

        // 控制通道：false + UTF（Java 顺序：writeBoolean(false) + writeUTF）
        let duplex = ct.into_inner();
        let out = duplex.output.lock().unwrap();
        assert_eq!(out[0], 0u8);
        assert!(out.len() > 1);
    }

    #[test]
    fn receive_files_complete() {
        let root = temp_root("recv_ok");
        let target = root.join("b.txt");
        let target_str = target.to_string_lossy().into_owned();
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        // 线上字节：FILE 记录 + 数据 + EOF
        let dl = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap(); // fileIndex
            c.write_utf(&target_str).unwrap();
            c.write_i64(0).unwrap(); // lastModified
            c.write_i64(5).unwrap(); // totalSize
            c.write_i32(0).unwrap(); // index
            c.write_i32(5).unwrap(); // length
            c.write_raw(b"world").unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });

        let mut ct = Codec::new(Duplex::with_input(&[1u8]));
        let result = receive_files(
            Arc::new(BufferPool::new(2)),
            vec![Arc::clone(&conn)],
            TempFs,
            &mut ct,
            vec![Codec::new(std::io::Cursor::new(dl))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(result);

        let complete = cb.complete.lock().unwrap();
        assert_eq!(complete.len(), 1);
        assert!(!complete[0].0); // is_upload = false
        assert_eq!(complete[0].1, 5); // 下载总流量
        assert_eq!(fs::read(&target).unwrap(), b"world");

        // 控制通道：true（Java：writeBoolean(true) 先于 readBoolean）
        let duplex = ct.into_inner();
        assert_eq!(*duplex.output.lock().unwrap(), vec![1u8]);
    }

    #[test]
    fn receive_files_write_error_returns_true() {
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        let dl = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap();
            c.write_utf("/x/b.txt").unwrap();
            c.write_i64(0).unwrap();
            c.write_i64(5).unwrap();
            c.write_i32(0).unwrap();
            c.write_i32(5).unwrap();
            c.write_raw(b"world").unwrap();
            c.write_i16(transfer_ids::EOF).unwrap();
        });

        let mut ct = Codec::new(Duplex::default());
        let result = receive_files(
            Arc::new(BufferPool::new(2)),
            vec![Arc::clone(&conn)],
            FailingFs, // 创建文件即失败 → 写线程 EXCEPTION
            &mut ct,
            vec![Codec::new(std::io::Cursor::new(dl))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(result);
        assert_eq!(cb.write_file_error.lock().unwrap().len(), 1);
        assert!(cb.complete.lock().unwrap().is_empty());

        // 控制通道：false + UTF
        let duplex = ct.into_inner();
        let out = duplex.output.lock().unwrap();
        assert_eq!(out[0], 0u8);
        assert!(out.len() > 1);
    }

    #[test]
    fn receive_files_channel_failure_returns_false() {
        let conn = Arc::new(TransferConnection::new("ch0"));
        let cb = Arc::new(RecordCallback::default());

        // FILE 记录声称 length=10，实际仅 5 字节数据 → 接收线程 EOF 错误
        let dl = wire(|c| {
            c.write_i16(transfer_ids::FILE).unwrap();
            c.write_i32(0).unwrap();
            c.write_utf("/x/b.txt").unwrap();
            c.write_i64(0).unwrap();
            c.write_i64(10).unwrap(); // totalSize
            c.write_i32(0).unwrap(); // index
            c.write_i32(10).unwrap(); // length（声称 10）
            c.write_raw(b"world").unwrap(); // 仅 5 字节
            c.write_i16(transfer_ids::EOF).unwrap();
        });

        let mut ct = Codec::new(Duplex::default());
        let result = receive_files(
            Arc::new(BufferPool::new(2)),
            vec![Arc::clone(&conn)],
            TempFs,
            &mut ct,
            vec![Codec::new(std::io::Cursor::new(dl))],
            Arc::clone(&cb) as SharedCallback,
        )
        .unwrap();
        assert!(!result);
        assert_eq!(cb.incomplete.load(Ordering::SeqCst), 1);
        assert!(cb.complete.lock().unwrap().is_empty());

        // 控制通道：true（写线程没问题，通知对方）
        let duplex = ct.into_inner();
        assert_eq!(*duplex.output.lock().unwrap(), vec![1u8]);
    }

    // -------------------------------------------------------------------------
    // T17 引擎集成：路径映射全链路回环（send_files → receive_files）。
    // -------------------------------------------------------------------------

    /// 把 RemoteEntry.path 映射到真实临时文件的读源。
    #[derive(Clone)]
    struct FabricSource {
        map: Arc<Mutex<Vec<(String, PathBuf)>>>,
    }

    impl ReadSource for FabricSource {
        fn file_exists(&self, path: &str) -> io::Result<bool> {
            Ok(self.map.lock().unwrap().iter().any(|(p, _)| p == path))
        }
        fn list_files(&self, _: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            Ok(None)
        }
        fn open_file(&self, path: &str) -> io::Result<fs::File> {
            let found = self
                .map
                .lock()
                .unwrap()
                .iter()
                .find(|(p, _)| p == path)
                .map(|(_, f)| f.clone());
            match found {
                Some(f) => fs::File::open(&f),
                None => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no mapping for {path}"),
                )),
            }
        }
    }

    /// 将远端路径压平为 base 下的单个文件名：分隔符→"__"，盘符冒号→"_"。
    /// 必须消除 "C:" 这类盘符前缀，否则 Path::join 会丢弃 base，
    /// 文件按盘符相对路径落到工作目录（项目根）而非临时目录。
    fn flatten_local_name(path: &str) -> String {
        path.replace(['\\', '/'], "__").replace(':', "_")
    }

    /// 记录 mkdir/file 路径并落盘到 base 下的扁平文件名。
    #[derive(Clone)]
    struct RecordingFs {
        recorded: Arc<Mutex<Vec<String>>>,
        base: PathBuf,
    }

    impl WriteFileSystem for RecordingFs {
        fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
            self.recorded.lock().unwrap().push(format!("mkdir {path}"));
            Ok(())
        }
        fn try_mkdirs(&self, path: &str) -> io::Result<()> {
            self.recorded.lock().unwrap().push(format!("mkdir {path}"));
            Ok(())
        }
        fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<fs::File> {
            self.recorded.lock().unwrap().push(format!("file {path}"));
            let local = self.base.join(flatten_local_name(path));
            let f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&local)?;
            f.set_len(length as u64)?;
            Ok(f)
        }
        fn set_file_last_modified(&self, _: &str, _: i64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// 发送→接收全链路回环：返回接收端记录的路径列表与落盘基目录。
    fn mapping_roundtrip(
        tag: &str,
        entry_path: &str,
        content: &[u8],
        local_dir: Directory,
        remote_dir: Directory,
    ) -> (Vec<String>, PathBuf) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // 先建立控制通道 + 传输通道两条连接；接收端按序 accept。
        let ct_stream = TcpStream::connect(addr).unwrap();
        let ch_stream = TcpStream::connect(addr).unwrap();

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let rec_for_fs = Arc::clone(&recorded);
        let base = temp_root(&format!("map_base_{tag}"));
        let base_for_fs = base.clone();

        let rcb = Arc::new(RecordCallback::default());
        let rcb_for_recv = Arc::clone(&rcb);

        let receiver = thread::spawn(move || {
            let (ct, _) = listener.accept().unwrap();
            let (ch, _) = listener.accept().unwrap();
            let mut ct_codec = Codec::new(ct);
            let conn = Arc::new(TransferConnection::new("ch0"));
            let res = receive_files(
                Arc::new(BufferPool::new(2)),
                vec![conn],
                RecordingFs {
                    recorded: rec_for_fs,
                    base: base_for_fs,
                },
                &mut ct_codec,
                vec![Codec::new(ch)],
                Arc::clone(&rcb_for_recv) as SharedCallback,
            );
            assert!(res.is_ok(), "receive_files err: {:?}", res.err());
        });

        // 源文件实体 + FabricSource 映射（entry_path → 真实文件）。
        let src_dir = temp_root(&format!("map_src_{tag}"));
        let real = src_dir.join("data.bin");
        fs::write(&real, content).unwrap();
        let source = FabricSource {
            map: Arc::new(Mutex::new(vec![(entry_path.to_string(), real)])),
        };
        let entries = vec![RemoteEntry {
            name: "data.bin".to_string(),
            path: entry_path.to_string(),
            last_modified: 0,
            size: content.len() as i64,
            is_directory: false,
        }];

        let scb = Arc::new(RecordCallback::default());
        let mut ct_codec = Codec::new(ct_stream);
        let conn = Arc::new(TransferConnection::new("ch0"));
        let res = send_files(
            Arc::new(BufferPool::new(2)),
            entries,
            local_dir,
            remote_dir,
            vec![conn],
            source,
            &mut ct_codec,
            vec![Codec::new(ch_stream)],
            Arc::clone(&scb) as SharedCallback,
        );
        assert!(res.is_ok(), "send_files err: {:?}", res.err());

        receiver.join().unwrap();
        let complete = rcb.complete.lock().unwrap();
        assert_eq!(complete.len(), 1);
        assert!(!complete[0].0);
        assert_eq!(complete[0].1, content.len() as i64);

        (recorded.lock().unwrap().clone(), base)
    }

    /// 三种本地/远端文件系统组合下 generate_transfer_path 全链路验证。
    #[test]
    fn integration_mapping_three_way() {
        let content = b"jpeg-data-123";

        // 用例1：UNIX → UNIX，"/" 分隔，":" 清洗为 "_"。
        let (rec1, base1) = mapping_roundtrip(
            "m1",
            "/sdcard/17:10:25.jpg",
            content,
            Directory::new("/sdcard", FILE_SYSTEM_UNIX),
            Directory::new("/sdcard2", FILE_SYSTEM_UNIX),
        );
        assert!(
            rec1.contains(&"file /sdcard2/17_10_25.jpg".to_string()),
            "rec1: {rec1:?}"
        );
        let flat = flatten_local_name("/sdcard2/17_10_25.jpg");
        assert_eq!(fs::read(base1.join(flat)).unwrap(), content);

        // 用例2：UNIX → WINDOWS，远端 "\" 分隔。
        let (rec2, base2) = mapping_roundtrip(
            "m2",
            "/sdcard/17:10:25.jpg",
            content,
            Directory::new("/sdcard", FILE_SYSTEM_UNIX),
            Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS),
        );
        assert!(
            rec2.contains(&"file C:\\pics\\17_10_25.jpg".to_string()),
            "rec2: {rec2:?}"
        );
        let flat = flatten_local_name("C:\\pics\\17_10_25.jpg");
        assert_eq!(fs::read(base2.join(flat)).unwrap(), content);

        // 用例3：WINDOWS → UNIX，远端 "/" 分隔。
        let (rec3, base3) = mapping_roundtrip(
            "m3",
            "C:\\pics\\17:10:25.jpg",
            content,
            Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS),
            Directory::new("/sdcard", FILE_SYSTEM_UNIX),
        );
        assert!(
            rec3.contains(&"file /sdcard/17_10_25.jpg".to_string()),
            "rec3: {rec3:?}"
        );
        let flat = flatten_local_name("/sdcard/17_10_25.jpg");
        assert_eq!(fs::read(base3.join(flat)).unwrap(), content);
    }
}