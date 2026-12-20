//! protocol.rs — 控制通道握手与命令循环（HFXClient.java 等价；规格 §2.1/§2.2）。
//!
//! 结构（规格 §4.1）：本文件位于 src/ 顶层。
//!
//! 平台操作钩子（PlatformOps）与回调契约（ConnectServerCallback/ClientCallBack）
//! 由 T16（platform/files.rs + main.rs）实现；本文件仅定义契约与编排。
//!
//! 已声明偏差（汇总，逐条在对应位置说明）：
//! 1. Java HFXClient 为抽象类，平台操作烘焙于 JdkHFXClient 子类方法；Rust 以
//!    显式参数注入（消费者定义模式，与 ReadSource/WriteFileSystem 一致）。
//! 2. Java 跨多次传输复用同一 DataByteChannel；T14 编排将 Codec 按值移入
//!    Send/ReceiveFileCall 并在传输结束后丢弃流——SharedTcp 以 Arc<Mutex> 共享
//!    同一 TcpStream，每次传输包装新 Codec，保持复用语义。
//! 3. Java createBuffer（ByteBuffer.allocateDirect）→ 堆 Vec + try_reserve_exact
//!    （规格 §4.7 允许 Vec 复用；JVM 固定堆上限在 Rust 无对应物）。
//! 4. Java 各阶段 IOException 捕获语义逐阶段保留（见 connect() 文档注释）。
//! 5. Java Socket.bind(本地地址)+connect → 本工具链 std::net 无 TcpSocket，
//!    bind 提示被记录但不生效（仅多宿主主机用到；见 dial() 文档注释）。

use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};

use crate::codec::Codec;
use crate::engine::block::{BufferPool, BLOCK_SIZE};
use crate::engine::read::ReadSource;
use crate::engine::write::WriteFileSystem;
use crate::engine::{
    receive_files, send_files, RemoteEntry, SharedCallback, TransferConnection,
    TransferFileCallback,
};
use crate::platform::directory::{current_file_system, Directory};

/// CLIENT_HEADER（HFXService.java:17）。
pub const CLIENT_HEADER: &str = "HFXC";
/// VERSION_CODE（HFXService.java:18）。
pub const VERSION_CODE: i32 = 300;

/// 控制器标识符（ControllerIdentifiers.java；规格 §2.2）。线上为有符号 short。
pub mod controller_ids {
    pub const SHUTDOWN: i16 = 0;
    pub const LIST_FILES: i16 = 1;
    pub const DELETE_FILE: i16 = 2;
    pub const MKDIR: i16 = 3;
    pub const REQUEST_RECEIVE: i16 = 10;
    pub const REQUEST_SEND: i16 = 11;
}

// ---------------------------------------------------------------------------
// 回调契约
// ---------------------------------------------------------------------------

/// 连接阶段回调（ConnectServerCallback.java 等价；消息文案见 messages_zh_CN.properties）。
pub trait ConnectServerCallback {
    /// onConnectingControlChannel：正在连接控制通道：%s
    fn on_connecting_control_channel(&self, address: &str, port: i32);
    /// onVersionMismatch：协议版本不一致，你的版本：%d，对方版本：%d
    fn on_version_mismatch(&self, local: i32, remote: i32);
    /// onConnectControlFailed：控制通道连接到手机失败，请检查手机的服务端是否启动？
    fn on_connect_control_failed(&self);
    /// onConnectingTransferChannel：正在连接 网卡名：%s 远程地址：%s 绑定地址：%s
    fn on_connecting_transfer_channel(&self, name: &str, address: IpAddr, bind_address: Option<IpAddr>);
    /// onConnectTransferChannelFailed：传输通道连接失败！网卡名：%s 地址：%s 异常信息：%s
    fn on_connect_transfer_failed(&self, name: &str, address: IpAddr, error: &io::Error);
    /// onOOM：内存不足，创建缓冲区块失败！成功创建%d块，需要%d块。当前最大可用内存：%dMB
    fn on_oom(&self, created_buffers: i32, required_buffers: i32, max_memory_mb: i64, os_arch: &str);
    /// onRemoteOOM：连接失败，手机端内存不足，请按照手机端的提示操作
    fn on_remote_oom(&self);
    /// onConnectSuccess：连接完毕（携带全部传输通道名）。
    fn on_connect_success(&self, channel_names: &[String]);
}

/// 传输阶段回调（ClientCallBack.java 等价：TransferFileCallback + 三个连接事件）。
pub trait ClientCallBack: TransferFileCallback {
    /// onReceiving：正在接收文件……
    fn on_receiving(&self);
    /// onSending：正在发送文件……
    fn on_sending(&self);
    /// onExit：收到停止指令，客户端已正常关闭！
    fn on_exit(&self);
}

/// 平台操作钩子（JdkHFXClient 抽象方法等价；消费者定义模式，T16 platform/files.rs 实现）。
///
/// 已声明偏差：Java 中这些方法烘焙于 HFXClient 子类（JdkHFXClient）；Rust 以
/// 显式参数注入（与 ReadSource/WriteFileSystem 同一模式）。
pub trait PlatformOps {
    /// deleteLocalFile：递归删除文件或目录（JdkHFXClient.deleteLocalFile）。
    /// 不存在 → false（Java 打印"文件或目录不存在: " + path）。
    fn delete_local_file(&self, path: &str) -> io::Result<bool>;
    /// mkdir：`new File(parent, child).mkdirs()` 语义——当且仅当创建了才 true
    /// （已存在 → false；失败 → false；规格 §4.8 有 Rust 实现配方）。
    fn mkdir(&self, parent: &str, child: &str) -> io::Result<bool>;
    /// listFiles：列目录（Utils.listRemoteFiles 等价）；不可列 → None（-1 哨兵）。
    fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>>;
    /// File.listRoots() 等价：Windows 各盘符（path == name == getPath()），
    /// Linux 单元素 ["/"]。HFXClient.handleListFiles 以"单根且为 /"区分 Linux。
    fn list_roots(&self) -> io::Result<Vec<RemoteEntry>>;
    /// `new RemoteFile(new File(path))` 等价：本地 stat 取 name/size/mtime/isDirectory
    /// （HFXClient.java:298）。name 为最后一级路径名（Java File.getName() 语义：
    /// 去除尾部斜杠；T16 实现需处理边界）。
    fn stat_local(&self, path: &str) -> io::Result<RemoteEntry>;
    /// getAvailableMemoryMB 等价（JdkHFXClient：Runtime.maxMemory() / 1MB）。
    fn available_memory_mb(&self) -> i64;
}

// ---------------------------------------------------------------------------
// SharedTcp：跨多次传输复用的传输通道句柄
// ---------------------------------------------------------------------------

/// 共享 TcpStream 句柄（已声明偏差，见模块头第 2 条）。
///
/// Java：每个 TransferConnection 持有 DataByteChannel，命令循环跨多次传输复用
/// 同一通道（HFXClient.start 循环）。T14 编排将 Codec 按值移入 Send/ReceiveFileCall，
/// 传输结束后流被丢弃。SharedTcp 以 Arc<Mutex<TcpStream>> 共享底层流：每次传输
/// 包装新 Codec，传输结束后 Codec 丢弃而句柄保留，供下一次复用。
///
/// 语义为单线程（每通道同一时刻仅一个传输在使用），mutex 开销可忽略；
/// 中毒恢复（into_inner）对齐"无锁状态机"的流语义。
pub struct SharedTcp(Arc<Mutex<TcpStream>>);

impl SharedTcp {
    pub fn new(stream: TcpStream) -> Self {
        Self(Arc::new(Mutex::new(stream)))
    }
}

impl Clone for SharedTcp {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

fn lock(stream: &Mutex<TcpStream>) -> std::sync::MutexGuard<'_, TcpStream> {
    stream.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Read for SharedTcp {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        lock(&self.0).read(buf)
    }
}

impl Write for SharedTcp {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        lock(&self.0).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        lock(&self.0).flush()
    }
}

// ---------------------------------------------------------------------------
// HFXClient
// ---------------------------------------------------------------------------

/// 握手通道列表条目（HFXClient.java:55-73）。
struct ChannelInfo {
    name: String,
    address: IpAddr,
    bind: Option<IpAddr>,
}

/// HFXClient.java 等价（规格 §2.1 握手 + §2.2 命令循环）。
pub struct HFXClient {
    server_controller_address: String,
    server_port: i32,
    home_dir: String,
    // 握手后的状态（对应 HFXService 字段 ctChannel/connections/buffers）。
    ct_channel: Option<Codec<TcpStream>>,
    connections: Vec<Arc<TransferConnection>>,
    channels: Vec<SharedTcp>,
    buffers: Option<Arc<BufferPool>>,
    is_run: bool,
}

impl HFXClient {
    /// Java HFXClient(String, int, String) 构造器（HFXClient.java:28-33）。
    pub fn new(
        server_controller_address: impl Into<String>,
        server_port: i32,
        home_dir: impl Into<String>,
    ) -> Self {
        Self {
            server_controller_address: server_controller_address.into(),
            server_port,
            home_dir: home_dir.into(),
            ct_channel: None,
            connections: Vec::new(),
            channels: Vec::new(),
            buffers: None,
            is_run: true,
        }
    }

    /// 握手（HFXClient.java:34-141；规格 §2.1）。
    ///
    /// 错误语义逐阶段对齐 Java：
    /// - 阶段 1（打开控制通道 + 写头/版本 + 读版本 bool）：任何 io 错误 →
    ///   on_connect_control_failed → Ok(false)；版本不一致 → on_version_mismatch →
    ///   关闭 → Ok(false)。（Java try 块 + catch IOException。）
    /// - 阶段 2（读通道列表）：io 错误以 Err 传播（Java 无 catch，上抛）。
    /// - 阶段 3（逐通道拨号）：单通道失败 → on_connect_transfer_failed +
    ///   write false + UTF name + 关闭控制通道 → Ok(false)。
    /// - 阶段 4（缓冲协商）：本地分配失败 → freeBuffers + on_oom + write false →
    ///   Ok(false)；对端 false → on_remote_oom → Ok(false)（Java 不显式关闭，
    ///   Rust 以 drop 关闭——已声明偏差）。
    /// - 阶段 5（上报文件系统 + 主目录）：io 错误以 Err 传播；成功 →
    ///   on_connect_success → Ok(true)。
    pub fn connect<C, P>(&mut self, callback: &C, ops: &P) -> io::Result<bool>
    where
        C: ConnectServerCallback,
        P: PlatformOps,
    {
        // ---- 阶段 1（Java try 块：HFXClient.java:35-53）----
        callback.on_connecting_control_channel(&self.server_controller_address, self.server_port);

        let stream = match TcpStream::connect((
            self.server_controller_address.as_str(),
            self.server_port as u16,
        )) {
            Ok(s) => s,
            Err(_) => {
                callback.on_connect_control_failed();
                return Ok(false);
            }
        };
        let mut ct = Codec::new(stream);
        if ct.write_raw(CLIENT_HEADER.as_bytes()).is_err()
            || ct.write_i32(VERSION_CODE).is_err()
        {
            callback.on_connect_control_failed();
            return Ok(false);
        }
        let version_ok = match ct.read_bool() {
            Ok(v) => v,
            Err(_) => {
                callback.on_connect_control_failed();
                return Ok(false);
            }
        };
        if !version_ok {
            let remote_version = match ct.read_i32() {
                Ok(v) => v,
                Err(_) => {
                    callback.on_connect_control_failed();
                    return Ok(false);
                }
            };
            callback.on_version_mismatch(VERSION_CODE, remote_version);
            drop(ct); // Java：ctChannel.close()
            return Ok(false);
        }

        // ---- 阶段 2：通道列表（HFXClient.java:54-73；错误传播）----
        let ip_count = ct.read_i32()?;
        if ip_count < 0 {
            // Java：new String[ipCount] 负数 → NegativeArraySizeException（上抛）。
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid channel count {ip_count}"),
            ));
        }
        let mut infos: Vec<ChannelInfo> = Vec::with_capacity(ip_count as usize);
        for _ in 0..ip_count {
            let name = ct.read_utf()?;
            // 规格 §2.1：地址为原始字节（u1 长度前缀），非字符串。
            let addr_len = ct.read_u8()?;
            let address = ip_from_bytes(&ct.read_raw_n(addr_len as usize)?)?;
            let bind_len = ct.read_u8()?;
            let bind = if bind_len != 0 {
                Some(ip_from_bytes(&ct.read_raw_n(bind_len as usize)?)?)
            } else {
                None
            };
            infos.push(ChannelInfo { name, address, bind });
        }

        // ---- 阶段 3：逐通道拨号（HFXClient.java:74-108）----
        let port = self.server_port as u16;
        for info in &infos {
            callback.on_connecting_transfer_channel(&info.name, info.address, info.bind);
            let stream = match dial(&info.address, info.bind, port) {
                Ok(s) => s,
                Err(e) => {
                    callback.on_connect_transfer_failed(&info.name, info.address, &e);
                    ct.write_bool(false)?;
                    ct.write_utf(&info.name)?;
                    drop(ct); // Java：ctChannel.close()
                    return Ok(false);
                }
            };
            self.connections
                .push(Arc::new(TransferConnection::new(info.name.clone())));
            self.channels.push(SharedTcp::new(stream));
            // Java：writeBoolean(true) + writeUTF(name) + readBoolean()。
            ct.write_bool(true)?;
            ct.write_utf(&info.name)?;
            ct.read_bool()?;
        }

        // ---- 阶段 4：缓冲协商（HFXClient.java:109-134）----
        let buffer_count = ct.read_i32()?;
        let buffers = Arc::new(BufferPool::new(0));
        let mut created = 0i32;
        for _ in 0..buffer_count {
            match alloc_block() {
                Ok(block) => {
                    buffers.recycle(block);
                    created += 1;
                }
                Err(_) => {
                    buffers.clear(); // Java：freeBuffers()
                    callback.on_oom(
                        created,
                        buffer_count,
                        ops.available_memory_mb(),
                        std::env::consts::ARCH,
                    );
                    ct.write_bool(false)?;
                    return Ok(false);
                }
            }
        }
        ct.write_bool(true)?;
        if !ct.read_bool()? {
            callback.on_remote_oom();
            return Ok(false);
        }

        // ---- 阶段 5：上报文件系统与主目录（HFXClient.java:135-138）----
        ct.write_i32(current_file_system())?;
        ct.write_utf(&self.home_dir)?;

        // 握手完成：保留状态，进入命令循环。
        self.ct_channel = Some(ct);
        self.buffers = Some(buffers);

        let channel_names: Vec<String> =
            self.connections.iter().map(|c| c.i_name.clone()).collect();
        callback.on_connect_success(&channel_names);
        Ok(true)
    }

    /// 命令循环（HFXClient.java:152-178；规格 §2.2）。
    ///
    /// 已声明偏差：Java 的平台操作烘焙于子类（this.deleteLocalFile 等）；Rust 以
    /// 显式参数 `ops` 注入。source/fs 每次传输克隆一份（Java 每次传输新建
    /// ReadFileCall/WriteFileCall；T16 实现为无状态类型，克隆廉价）。
    /// callback 以 trait upcasting 升为 SharedCallback（ClientCallBack:
    /// TransferFileCallback）。
    pub fn start<R, F, P>(
        &mut self,
        ops: &P,
        source: R,
        fs: F,
        callback: Arc<dyn ClientCallBack + Send + Sync>,
    ) -> io::Result<()>
    where
        R: ReadSource + Clone + Send + 'static,
        F: WriteFileSystem + Clone + Send + Sync + 'static,
        P: PlatformOps,
    {
        while self.is_run {
            let id = {
                let ct = self
                    .ct_channel
                    .as_mut()
                    .ok_or_else(|| io::Error::other("control channel closed"))?;
                ct.read_i16()?
            };
            match id {
                controller_ids::LIST_FILES => self.handle_list_files(ops)?,
                controller_ids::DELETE_FILE => self.handle_delete_file(ops)?,
                controller_ids::MKDIR => self.handle_mkdir(ops)?,
                controller_ids::REQUEST_RECEIVE => self.handle_receive_files(&fs, &callback)?,
                controller_ids::REQUEST_SEND => {
                    self.handle_send_files(ops, &source, &callback)?
                }
                controller_ids::SHUTDOWN => self.handle_shutdown(&callback),
                // 未知 id：静默跳过，循环继续（Java switch 无 default 分支；规格 §2.2）。
                _ => {}
            }
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // 命令处理器（私有；与 HFXClient.java 一一对应）
    // -------------------------------------------------------------------------

    /// handleListFiles（HFXClient.java:235-286；规格 §2.2.1）。不排序（排序由手机端 UI 做）。
    fn handle_list_files<P>(&mut self, ops: &P) -> io::Result<()>
    where
        P: PlatformOps,
    {
        let ct = self
            .ct_channel
            .as_mut()
            .ok_or_else(|| io::Error::other("control channel closed"))?;
        let path = ct.read_utf()?;
        if path != "/" {
            // 普通路径（HFXClient.java:237-247）。
            match ops.list_files(&path)? {
                None => ct.write_i32(-1)?,
                Some(files) => {
                    ct.write_i32(files.len() as i32)?;
                    for file in &files {
                        write_remote_entry(ct, file)?;
                    }
                }
            }
            return Ok(());
        }
        // path == "/"：以根列表判别平台（HFXClient.java:248-268）。
        let roots = ops.list_roots()?;
        if roots.len() == 1 && roots[0].path == "/" {
            // Linux：按普通目录处理。
            match ops.list_files("/")? {
                None => {
                    ct.write_i32(-1)?;
                }
                Some(files) => {
                    ct.write_i32(files.len() as i32)?;
                    for file in &files {
                        write_remote_entry(ct, file)?;
                    }
                }
            }
        } else {
            // Windows：写盘符；name 与 path 都写 getPath()
            // （Java 注释：不要 getName，否则空白）。
            ct.write_i32(roots.len() as i32)?;
            for root in &roots {
                ct.write_utf(&root.path)?;
                ct.write_utf(&root.path)?;
                ct.write_i64(root.last_modified)?;
                ct.write_i64(root.size)?;
                ct.write_bool(root.is_directory)?;
            }
        }
        Ok(())
    }

    /// handleDeleteFile（HFXClient.java:180-182）。
    fn handle_delete_file<P>(&mut self, ops: &P) -> io::Result<()>
    where
        P: PlatformOps,
    {
        let ct = self
            .ct_channel
            .as_mut()
            .ok_or_else(|| io::Error::other("control channel closed"))?;
        let path = ct.read_utf()?;
        // deleteLocalFile 语义：不存在 → false（T16 实现自行打印"文件或目录不存在: "）。
        let deleted = ops.delete_local_file(&path)?;
        ct.write_bool(deleted)?;
        Ok(())
    }

    /// handleMkdir（HFXClient.java:200-205）。
    fn handle_mkdir<P>(&mut self, ops: &P) -> io::Result<()>
    where
        P: PlatformOps,
    {
        let ct = self
            .ct_channel
            .as_mut()
            .ok_or_else(|| io::Error::other("control channel closed"))?;
        let parent = ct.read_utf()?;
        let child = ct.read_utf()?;
        // mkdirs() 语义：当且仅当创建了才 true（规格 §4.8；已存在 → false）。
        let created = ops.mkdir(&parent, &child)?;
        ct.write_bool(created)?;
        Ok(())
    }

    /// handleReceiveFiles（HFXClient.java:280-285）。
    fn handle_receive_files<F>(&mut self, fs: &F, callback: &Arc<dyn ClientCallBack + Send + Sync>) -> io::Result<()>
    where
        F: WriteFileSystem + Clone + Send + Sync + 'static,
    {
        // Java：callBack.onReceiving(); isRun = receiveFiles(callBack)。
        callback.on_receiving();

        let buffers = Arc::clone(
            self.buffers
                .as_ref()
                .ok_or_else(|| io::Error::other("buffers not initialized"))?,
        );
        let connections = self.connections.clone();
        // 每次传输包装新 Codec（SharedTcp 句柄复用——见 SharedTcp 文档）。
        let channels: Vec<Codec<SharedTcp>> =
            self.channels.iter().map(|h| Codec::new(h.clone())).collect();
        let ct = self
            .ct_channel
            .as_mut()
            .ok_or_else(|| io::Error::other("control channel closed"))?;
        // trait upcasting：Arc<dyn ClientCallBack + Send + Sync> → SharedCallback。
        let shared: SharedCallback = callback.clone();

        self.is_run =
            receive_files(buffers, connections, fs.clone(), ct, channels, shared)?;
        Ok(())
    }

    /// handleSendFiles（HFXClient.java:289-304；规格 §2.2）。
    fn handle_send_files<R, P>(
        &mut self,
        ops: &P,
        source: &R,
        callback: &Arc<dyn ClientCallBack + Send + Sync>,
    ) -> io::Result<()>
    where
        R: ReadSource + Clone + Send + 'static,
        P: PlatformOps,
    {
        let ct = self
            .ct_channel
            .as_mut()
            .ok_or_else(|| io::Error::other("control channel closed"))?;
        let list_size = ct.read_i32()?;
        if list_size < 0 {
            // Java：new ArrayList<>(listSize) 负数 → IllegalArgumentException（上抛）。
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid file count {list_size}"),
            ));
        }
        let mut files: Vec<RemoteEntry> = Vec::with_capacity(list_size as usize);
        for _ in 0..list_size {
            let path = ct.read_utf()?;
            // new RemoteFile(new File(path))：本地 stat（HFXClient.java:298）。
            files.push(ops.stat_local(&path)?);
        }
        let remote_dir_path = ct.read_utf()?;
        let remote_fs = ct.read_i32()?;
        let remote_dir = Directory::new(&remote_dir_path, remote_fs);
        let local_dir_path = ct.read_utf()?;
        // 本地文件系统类型不发送——强制本机类型（HFXClient.java:300）。
        let local_dir = Directory::new(&local_dir_path, current_file_system());

        callback.on_sending();

        let buffers = Arc::clone(
            self.buffers
                .as_ref()
                .ok_or_else(|| io::Error::other("buffers not initialized"))?,
        );
        let connections = self.connections.clone();
        let channels: Vec<Codec<SharedTcp>> =
            self.channels.iter().map(|h| Codec::new(h.clone())).collect();
        let shared: SharedCallback = callback.clone();

        self.is_run = send_files(
            buffers,
            files,
            local_dir,
            remote_dir,
            connections,
            source.clone(),
            ct,
            channels,
            shared,
        )?;
        Ok(())
    }

    /// handleShutdown（HFXClient.java:212-227）。
    fn handle_shutdown(&mut self, callback: &Arc<dyn ClientCallBack + Send + Sync>) {
        self.is_run = false;
        // Java：ctChannel.close() + 逐连接 close，IOException → printStackTrace（忽略）。
        // Rust：drop 即关闭（fallible 关闭在 Rust 无对应物——已声明偏差）。
        self.ct_channel = None;
        self.channels.clear();
        callback.on_exit();
    }
}

// ---------------------------------------------------------------------------
// 辅助函数
// ---------------------------------------------------------------------------

/// InetAddress.getByAddress 等价（规格 §2.1：原始地址字节，IPv4/IPv6 兼容解析）。
fn ip_from_bytes(bytes: &[u8]) -> io::Result<IpAddr> {
    match bytes.len() {
        4 => Ok(IpAddr::V4(Ipv4Addr::from([
            bytes[0],
            bytes[1],
            bytes[2],
            bytes[3],
        ]))),
        16 => {
            let mut segs = [0u8; 16];
            segs.copy_from_slice(bytes);
            Ok(IpAddr::V6(Ipv6Addr::from(u128::from_be_bytes(segs))))
        }
        // Java：UnknownHostException（IOException）→ 上抛。
        other => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid address length {other}"),
        )),
    }
}

/// 拨号传输通道（Java SocketChannel.open 变体；规格 §2.1）。
///
/// 已声明偏差（模块文档第 5 条）：Java 为 open() + bind(bindAddr:0) +
/// connect(addr:port) 绑定本地出口；本工具链 std::net 未提供 TcpSocket，
/// bind 提示被记录但不生效（仅多宿主主机用到；测试路径 bindLen 恒为 0）。
fn dial(address: &IpAddr, bind: Option<IpAddr>, port: u16) -> io::Result<TcpStream> {
    match bind {
        // bind 分支与 None 行为一致（见上方偏差说明）。
        Some(_) | None => TcpStream::connect(SocketAddr::new(*address, port)),
    }
}

/// 分配单个 1MB 缓冲区块（Java createBuffer → ByteBuffer.allocateDirect 等价）。
///
/// 已声明偏差：Rust 堆分配无 JVM 式固定堆上限；try_reserve_exact 使分配失败
/// 可观察（罕见，但保留 Java 的失败流程）。
fn alloc_block() -> io::Result<Vec<u8>> {
    let mut block: Vec<u8> = Vec::new();
    block
        .try_reserve_exact(BLOCK_SIZE)
        .map_err(|_| io::Error::other("buffer allocation failed"))?;
    block.resize(BLOCK_SIZE, 0);
    Ok(block)
}

/// writeFile 等价（HFXClient.java:280-286）：UTF name + UTF path + long lastModified
/// + long size + boolean isDirectory。
fn write_remote_entry(ct: &mut Codec<TcpStream>, file: &RemoteEntry) -> io::Result<()> {
    ct.write_utf(&file.name)?;
    ct.write_utf(&file.path)?;
    ct.write_i64(file.last_modified)?;
    ct.write_i64(file.size)?;
    ct.write_bool(file.is_directory)
}

// ---------------------------------------------------------------------------
// 单元测试（真实 TCP 模拟服务端；握手各分支 + 全部命令处理器）
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use crate::engine::transfer_ids;
    use crate::engine::{ERROR_TYPE_EXCEPTION, TrafficInfo};
    use crate::platform::directory::FILE_SYSTEM_UNIX;
    use crate::platform::files::LocalFs;

    // -------------------------------------------------------------------------
    // 测试脚手架
    // -------------------------------------------------------------------------

    fn temp_root(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hfx_proto_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// 平台操作 mock（PlatformOps 等价；罐头响应 + 调用记录）。
    struct MockOps {
        list_files_response: Mutex<Option<Vec<RemoteEntry>>>,
        list_files_calls: Mutex<Vec<String>>,
        list_roots_response: Mutex<Vec<RemoteEntry>>,
        delete_response: Mutex<bool>,
        delete_calls: Mutex<Vec<String>>,
        mkdir_response: Mutex<bool>,
        mkdir_calls: Mutex<Vec<(String, String)>>,
        stat_response: Mutex<Option<RemoteEntry>>,
        stat_calls: Mutex<Vec<String>>,
        memory_mb: i64,
    }

    impl MockOps {
        fn new() -> Self {
            Self {
                list_files_response: Mutex::new(None),
                list_files_calls: Mutex::new(Vec::new()),
                list_roots_response: Mutex::new(Vec::new()),
                delete_response: Mutex::new(false),
                delete_calls: Mutex::new(Vec::new()),
                mkdir_response: Mutex::new(false),
                mkdir_calls: Mutex::new(Vec::new()),
                stat_response: Mutex::new(None),
                stat_calls: Mutex::new(Vec::new()),
                memory_mb: 512,
            }
        }
    }

    impl PlatformOps for MockOps {
        fn delete_local_file(&self, path: &str) -> io::Result<bool> {
            self.delete_calls.lock().unwrap().push(path.to_string());
            Ok(*self.delete_response.lock().unwrap())
        }
        fn mkdir(&self, parent: &str, child: &str) -> io::Result<bool> {
            self.mkdir_calls
                .lock()
                .unwrap()
                .push((parent.to_string(), child.to_string()));
            Ok(*self.mkdir_response.lock().unwrap())
        }
        fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            self.list_files_calls.lock().unwrap().push(path.to_string());
            Ok(self.list_files_response.lock().unwrap().clone())
        }
        fn list_roots(&self) -> io::Result<Vec<RemoteEntry>> {
            Ok(self.list_roots_response.lock().unwrap().clone())
        }
        fn stat_local(&self, path: &str) -> io::Result<RemoteEntry> {
            self.stat_calls.lock().unwrap().push(path.to_string());
            self.stat_response
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| io::Error::other("no stat response"))
        }
        fn available_memory_mb(&self) -> i64 {
            self.memory_mb
        }
    }

    /// 传输阶段回调 mock（ClientCallBack 等价）。
    #[derive(Default)]
    struct MockClientCb {
        receiving: AtomicUsize,
        sending: AtomicUsize,
        exited: AtomicUsize,
        complete: Mutex<Vec<(bool, i64)>>,
    }

    impl TransferFileCallback for MockClientCb {
        fn on_file_uploading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_file_downloading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_speed_info(&self, _: &[TrafficInfo]) {}
        fn on_channel_complete(&self, _: &str, _: i64, _: i64) {}
        fn on_channel_error(&self, _: &str, _: i32, _: Option<&str>) {}
        fn on_read_file_error(&self, _: &str) {}
        fn on_write_file_error(&self, _: &str) {}
        fn on_complete(&self, is_upload: bool, traffic: i64, _: i64) {
            self.complete.lock().unwrap().push((is_upload, traffic));
        }
        fn on_incomplete(&self) {}
    }

    impl ClientCallBack for MockClientCb {
        fn on_receiving(&self) {
            self.receiving.fetch_add(1, Ordering::SeqCst);
        }
        fn on_sending(&self) {
            self.sending.fetch_add(1, Ordering::SeqCst);
        }
        fn on_exit(&self) {
            self.exited.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// 连接阶段回调 mock（ConnectServerCallback 等价）。
    #[derive(Default)]
    struct MockConnectCb {
        connecting_control: AtomicUsize,
        version_mismatch: Mutex<Option<(i32, i32)>>,
        control_failed: AtomicUsize,
        connecting_transfer: AtomicUsize,
        transfer_failed: Mutex<Vec<String>>,
        oom: Mutex<Vec<(i32, i32, i64)>>,
        remote_oom: AtomicUsize,
        success: Mutex<Vec<String>>,
    }

    impl ConnectServerCallback for MockConnectCb {
        fn on_connecting_control_channel(&self, _: &str, _: i32) {
            self.connecting_control.fetch_add(1, Ordering::SeqCst);
        }
        fn on_version_mismatch(&self, local: i32, remote: i32) {
            *self.version_mismatch.lock().unwrap() = Some((local, remote));
        }
        fn on_connect_control_failed(&self) {
            self.control_failed.fetch_add(1, Ordering::SeqCst);
        }
        fn on_connecting_transfer_channel(&self, _: &str, _: IpAddr, _: Option<IpAddr>) {
            self.connecting_transfer.fetch_add(1, Ordering::SeqCst);
        }
        fn on_connect_transfer_failed(&self, name: &str, _: IpAddr, _: &io::Error) {
            self.transfer_failed.lock().unwrap().push(name.to_string());
        }
        fn on_oom(&self, created: i32, required: i32, memory_mb: i64, _: &str) {
            self.oom.lock().unwrap().push((created, required, memory_mb));
        }
        fn on_remote_oom(&self) {
            self.remote_oom.fetch_add(1, Ordering::SeqCst);
        }
        fn on_connect_success(&self, names: &[String]) {
            *self.success.lock().unwrap() = names.to_vec();
        }
    }

    /// 临时目录读平台钩子（与 engine 测试同型；Clone 供 start() 每次传输克隆）。
    #[derive(Clone)]
    struct TempSource;

    impl ReadSource for TempSource {
        fn file_exists(&self, path: &str) -> io::Result<bool> {
            Ok(std::path::Path::new(path).exists())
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

    /// 临时目录写平台钩子（与 engine 测试同型）。
    #[derive(Clone)]
    struct TempFs;

    impl WriteFileSystem for TempFs {
        fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
            if let Some(parent) = std::path::Path::new(path).parent() {
                fs::create_dir_all(parent)?;
            }
            Ok(())
        }
        fn try_mkdirs(&self, path: &str) -> io::Result<()> {
            let p = std::path::Path::new(path);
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

    /// 模拟服务端完整握手：头/版本 → 通道列表 → 拨号确认 → 缓冲协商。
    /// 返回（控制通道、传输通道、对端收到的 fs 类型、对端收到的主目录）。
    type Handshake = (Codec<TcpStream>, Vec<Codec<TcpStream>>, i32, String);

    fn accept_and_handshake(
        listener: &TcpListener,
        version_ok: bool,
        peer_version: i32,
        channel_names: &[&str],
        buffer_count: i32,
        remote_buffer_ack: bool,
    ) -> io::Result<Handshake> {
        let (stream, _) = listener.accept()?;
        let mut ct = Codec::new(stream);

        let mut header = [0u8; 4];
        ct.read_raw(&mut header)?;
        assert_eq!(&header, b"HFXC");
        assert_eq!(ct.read_i32()?, VERSION_CODE);

        ct.write_bool(version_ok)?;
        if !version_ok {
            ct.write_i32(peer_version)?;
            return Ok((ct, Vec::new(), 0, String::new()));
        }

        ct.write_i32(channel_names.len() as i32)?;
        for name in channel_names {
            ct.write_utf(name)?;
            ct.write_u8(4)?;
            ct.write_raw(&[127, 0, 0, 1])?;
            ct.write_u8(0)?;
        }

        let mut transfers = Vec::new();
        for name in channel_names {
            let (tstream, _) = listener.accept()?;
            transfers.push(Codec::new(tstream));
            // Java：true+UTF name+ack 确认在控制通道完成（HFXClient.java:104-106）；
            // 传输通道仅承载数据，不做握手。
            assert!(ct.read_bool()?);
            assert_eq!(ct.read_utf()?, *name);
            ct.write_bool(true)?;
        }

        ct.write_i32(buffer_count)?;
        assert!(ct.read_bool()?); // 本地缓冲分配成功（测试环境）
        ct.write_bool(remote_buffer_ack)?;
        let mut fs_type = 0;
        let mut home = String::new();
        if remote_buffer_ack {
            fs_type = ct.read_i32()?;
            home = ct.read_utf()?;
        }
        Ok((ct, transfers, fs_type, home))
    }

    // -------------------------------------------------------------------------
    // 握手测试
    // -------------------------------------------------------------------------

    #[test]
    fn handshake_success_then_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _transfers, fs_type, home) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            assert_eq!(fs_type, current_file_system());
            assert_eq!(home, "/home/tester");
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home/tester");
        assert!(client.connect(&cb, &MockOps::new()).unwrap());
        assert_eq!(cb.connecting_control.load(Ordering::SeqCst), 1);
        assert_eq!(*cb.success.lock().unwrap(), vec!["ch0".to_string()]);

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &MockOps::new(),
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);

        server.join().unwrap();
    }

    #[test]
    fn version_mismatch_reports_peer_version() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            accept_and_handshake(&listener, false, 999, &[], 0, false).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(!client.connect(&cb, &MockOps::new()).unwrap());
        assert_eq!(*cb.version_mismatch.lock().unwrap(), Some((VERSION_CODE, 999)));

        server.join().unwrap();
    }

    #[test]
    fn control_connect_failure_reports_failed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener); // 端口不再监听 → ECONNREFUSED

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(!client.connect(&cb, &MockOps::new()).unwrap());
        assert_eq!(cb.connecting_control.load(Ordering::SeqCst), 1);
        assert_eq!(cb.control_failed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn transfer_dial_failure_closes_and_reports() {
        // 通道列表指向无人监听的回环别名（127.0.0.2:port）→ 拨号失败。
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut ct = Codec::new(stream);
            let mut header = [0u8; 4];
            ct.read_raw(&mut header).unwrap();
            ct.read_i32().unwrap();
            ct.write_bool(true).unwrap(); // 版本一致
            ct.write_i32(1).unwrap();
            ct.write_utf("ch0").unwrap();
            ct.write_u8(4).unwrap();
            ct.write_raw(&[127, 0, 0, 2]).unwrap(); // 无监听 → 拨号失败
            ct.write_u8(0).unwrap();
            // 客户端回 false + name 后关闭控制通道。
            assert!(!ct.read_bool().unwrap());
            assert_eq!(ct.read_utf().unwrap(), "ch0");
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(!client.connect(&cb, &MockOps::new()).unwrap());
        assert_eq!(cb.connecting_transfer.load(Ordering::SeqCst), 1);
        assert_eq!(*cb.transfer_failed.lock().unwrap(), vec!["ch0".to_string()]);

        server.join().unwrap();
    }

    #[test]
    fn remote_oom_fails_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            accept_and_handshake(&listener, true, 0, &["ch0"], 1, false).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(!client.connect(&cb, &MockOps::new()).unwrap());
        assert_eq!(cb.remote_oom.load(Ordering::SeqCst), 1);

        server.join().unwrap();
    }

    // -------------------------------------------------------------------------
    // LIST_FILES / DELETE_FILE / MKDIR 测试
    // -------------------------------------------------------------------------

    #[test]
    fn list_files_normal_path_returns_entries() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf("/data").unwrap();
            assert_eq!(ct.read_i32().unwrap(), 1);
            assert_eq!(ct.read_utf().unwrap(), "a.txt");
            assert_eq!(ct.read_utf().unwrap(), "/sdcard/a.txt");
            assert_eq!(ct.read_i64().unwrap(), 1700000000000);
            assert_eq!(ct.read_i64().unwrap(), 5);
            assert!(!ct.read_bool().unwrap());
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();
        *ops.list_files_response.lock().unwrap() = Some(vec![RemoteEntry {
            name: "a.txt".to_string(),
            path: "/sdcard/a.txt".to_string(),
            last_modified: 1700000000000,
            size: 5,
            is_directory: false,
        }]);

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(*ops.list_files_calls.lock().unwrap(), vec!["/data".to_string()]);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
        server.join().unwrap();
    }

    #[test]
    fn list_files_null_sentinel_and_unknown_id_skip() {
        // list_files_response = None → -1 哨兵；未知 id（999）静默跳过后 SHUTDOWN 正常处理。
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf("/bad").unwrap();
            assert_eq!(ct.read_i32().unwrap(), -1);
            ct.write_i16(999).unwrap(); // 未知 id：客户端应静默跳过
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new(); // list_files_response 默认 None

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        // 循环未在未知 id 处断开：SHUTDOWN 被处理（on_exit 调用）。
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
        server.join().unwrap();
    }

    #[test]
    fn list_files_root_linux_goes_through_list_files() {
        // list_roots → ["/"] → Linux 分支：按普通目录 listFiles("/")。
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf("/").unwrap();
            assert_eq!(ct.read_i32().unwrap(), 1);
            assert_eq!(ct.read_utf().unwrap(), "root_entry");
            assert_eq!(ct.read_utf().unwrap(), "/root_entry");
            // 完整消费响应（i64 mtime + i64 size + bool is_dir）：否则服务端关闭时
            // 残留未读字节 → Windows 发 RST，与 SHUTDOWN 送达竞态（ConnectionReset 抖动）。
            assert_eq!(ct.read_i64().unwrap(), 0);
            assert_eq!(ct.read_i64().unwrap(), 0);
            assert!(ct.read_bool().unwrap());
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();
        *ops.list_roots_response.lock().unwrap() = vec![RemoteEntry {
            name: String::new(),
            path: "/".to_string(),
            last_modified: 0,
            size: 0,
            is_directory: true,
        }];
        *ops.list_files_response.lock().unwrap() = Some(vec![RemoteEntry {
            name: "root_entry".to_string(),
            path: "/root_entry".to_string(),
            last_modified: 0,
            size: 0,
            is_directory: true,
        }]);

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(*ops.list_files_calls.lock().unwrap(), vec!["/".to_string()]);
        server.join().unwrap();
    }

    #[test]
    fn list_files_root_windows_writes_drives() {
        // list_roots → 两个盘符 → Windows 分支：name == path == getPath()。
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf("/").unwrap();
            assert_eq!(ct.read_i32().unwrap(), 2);
            for (expected_path, mtime, size) in [("C:\\", 100i64, 111i64), ("D:\\", 200, 222)] {
                let name = ct.read_utf().unwrap();
                let path = ct.read_utf().unwrap();
                assert_eq!(name, expected_path); // 不要 getName（Java 注释）
                assert_eq!(path, expected_path);
                assert_eq!(ct.read_i64().unwrap(), mtime);
                assert_eq!(ct.read_i64().unwrap(), size);
                assert!(ct.read_bool().unwrap());
            }
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();
        *ops.list_roots_response.lock().unwrap() = vec![
            RemoteEntry {
                name: "C:".to_string(),
                path: "C:\\".to_string(),
                last_modified: 100,
                size: 111,
                is_directory: true,
            },
            RemoteEntry {
                name: "D:".to_string(),
                path: "D:\\".to_string(),
                last_modified: 200,
                size: 222,
                is_directory: true,
            },
        ];

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        // Windows 分支不走 list_files。
        assert!(ops.list_files_calls.lock().unwrap().is_empty());
        server.join().unwrap();
    }

    #[test]
    fn delete_file_returns_ops_result() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::DELETE_FILE).unwrap();
            ct.write_utf("/sdcard/a.txt").unwrap();
            assert!(ct.read_bool().unwrap());
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();
        *ops.delete_response.lock().unwrap() = true;

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(*ops.delete_calls.lock().unwrap(), vec!["/sdcard/a.txt".to_string()]);
        server.join().unwrap();
    }

    #[test]
    fn mkdir_returns_ops_result() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            ct.write_i16(controller_ids::MKDIR).unwrap();
            ct.write_utf("/x").unwrap();
            ct.write_utf("sub").unwrap();
            // mkdir_response = false（目录已存在 → false）。
            assert!(!ct.read_bool().unwrap());
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new(); // mkdir_response 默认 false

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(
            *ops.mkdir_calls.lock().unwrap(),
            vec![("/x".to_string(), "sub".to_string())]
        );
        server.join().unwrap();
    }

    // -------------------------------------------------------------------------
    // REQUEST_RECEIVE / REQUEST_SEND 测试（真实传输）
    // -------------------------------------------------------------------------

    #[test]
    fn receive_files_through_command_loop() {
        let root = temp_root("proto_recv");
        let target = root.join("b.txt");
        let target_str = target.to_string_lossy().into_owned();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, mut transfers, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            // REQUEST_RECEIVE（无载荷）。
            ct.write_i16(controller_ids::REQUEST_RECEIVE).unwrap();
            // 传输通道：FILE 记录 + EOF（与 T14 接收测试同线格式）。
            let tct = &mut transfers[0];
            tct.write_i16(transfer_ids::FILE).unwrap();
            tct.write_i32(0).unwrap(); // fileIndex
            tct.write_utf(&target_str).unwrap();
            tct.write_i64(0).unwrap(); // lastModified
            tct.write_i64(5).unwrap(); // totalSize
            tct.write_i32(0).unwrap(); // index
            tct.write_i32(5).unwrap(); // length
            tct.write_raw(b"world").unwrap();
            tct.write_i16(transfer_ids::EOF).unwrap();
            // 客户端接收完成 → 写 true；服务端确认后回 true。
            assert!(ct.read_bool().unwrap());
            ct.write_bool(true).unwrap();
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(tclient.receiving.load(Ordering::SeqCst), 1);
        assert_eq!(*tclient.complete.lock().unwrap(), vec![(false, 5)]);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
        assert_eq!(fs::read(&target).unwrap(), b"world");
        server.join().unwrap();
    }

    #[test]
    fn send_files_through_command_loop() {
        let root = temp_root("proto_send");
        let file = root.join("a.txt");
        fs::write(&file, b"hello").unwrap();
        let file_str = file.to_string_lossy().into_owned();
        let stat_path = file_str.clone();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = thread::spawn(move || {
            let (mut ct, _transfers, _, _) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 1, true).unwrap();
            // REQUEST_SEND：listSize + path + remoteDir + remoteFS + localDir。
            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(1).unwrap();
            ct.write_utf(&file_str).unwrap();
            ct.write_utf("/sdcard/").unwrap();
            ct.write_i32(0).unwrap(); // 对方文件系统 = UNIX
            ct.write_utf("/sdcard/dest").unwrap();
            // 接收端确认（客户端主线程阻塞于 read_bool）。
            ct.write_bool(true).unwrap();
            // 客户端发送完成后写最终确认（小文件可滞留 TCP 缓冲，服务端无需读传输通道）。
            assert!(ct.read_bool().unwrap());
            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let ops = MockOps::new();
        *ops.stat_response.lock().unwrap() = Some(RemoteEntry {
            name: "a.txt".to_string(),
            path: stat_path.clone(),
            last_modified: 0,
            size: 5,
            is_directory: false,
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/");
        assert!(client.connect(&cb, &ops).unwrap());

        let tclient = Arc::new(MockClientCb::default());
        client
            .start(
                &ops,
                TempSource,
                TempFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert_eq!(tclient.sending.load(Ordering::SeqCst), 1);
        assert_eq!(*tclient.complete.lock().unwrap(), vec![(true, 5)]);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
        assert_eq!(*ops.stat_calls.lock().unwrap(), vec![stat_path]);
        server.join().unwrap();
    }

    // =========================================================================
    // T17 集成测试（规格 §6.4 mock 服务端矩阵）：本地回环全链路。
    // =========================================================================

    /// 传输阶段回调记录器（ClientCallBack + TransferFileCallback 全量记录）。
    #[derive(Default)]
    struct RecordClientCb {
        receiving: AtomicUsize,
        sending: AtomicUsize,
        exited: AtomicUsize,
        complete: Mutex<Vec<(bool, i64)>>,
        incomplete: AtomicUsize,
        read_file_error: Mutex<Vec<String>>,
        write_file_error: Mutex<Vec<String>>,
        channel_errors: Mutex<Vec<(String, i32)>>,
    }

    impl TransferFileCallback for RecordClientCb {
        fn on_file_uploading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_file_downloading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_speed_info(&self, _: &[TrafficInfo]) {}
        fn on_channel_complete(&self, _: &str, _: i64, _: i64) {}
        fn on_channel_error(&self, name: &str, ty: i32, _: Option<&str>) {
            self.channel_errors.lock().unwrap().push((name.to_string(), ty));
        }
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

    impl ClientCallBack for RecordClientCb {
        fn on_receiving(&self) {
            self.receiving.fetch_add(1, Ordering::SeqCst);
        }
        fn on_sending(&self) {
            self.sending.fetch_add(1, Ordering::SeqCst);
        }
        fn on_exit(&self) {
            self.exited.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// 打开即失败的读源（触发 READ_ERROR；file_exists/list_files 委托 TempSource）。
    #[derive(Clone)]
    struct OpenFailSource;

    impl ReadSource for OpenFailSource {
        fn file_exists(&self, path: &str) -> io::Result<bool> {
            Ok(std::path::Path::new(path).exists())
        }
        fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
            TempSource.list_files(path)
        }
        fn open_file(&self, path: &str) -> io::Result<fs::File> {
            Err(io::Error::other(format!("fail open: {path}")))
        }
    }

    /// 路径含 "bad" 即创建失败的文件系统（触发 EXCEPTION 写错误）。
    #[derive(Clone)]
    struct FailOnBadFs;

    impl WriteFileSystem for FailOnBadFs {
        fn create_parent_dir_if_not_exists(&self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn try_mkdirs(&self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<fs::File> {
            if path.contains("bad") {
                return Err(io::Error::other(format!("fail create: {path}")));
            }
            TempFs.create_and_open_file(path, length)
        }
        fn set_file_last_modified(&self, _: &str, _: i64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// 记录 mkdir/file 调用后委托 TempFs 落盘（验证路径映射同时保留内容）。
    #[derive(Clone)]
    struct RecordingFs {
        recorded: Arc<Mutex<Vec<String>>>,
    }

    impl WriteFileSystem for RecordingFs {
        fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
            self.recorded.lock().unwrap().push(format!("mkdir {path}"));
            TempFs.create_parent_dir_if_not_exists(path)
        }
        fn try_mkdirs(&self, path: &str) -> io::Result<()> {
            self.recorded.lock().unwrap().push(format!("mkdir {path}"));
            TempFs.try_mkdirs(path)
        }
        fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<fs::File> {
            self.recorded.lock().unwrap().push(format!("file {path}"));
            TempFs.create_and_open_file(path, length)
        }
        fn set_file_last_modified(&self, _: &str, _: i64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// 1 通道：LIST_FILES（"/" 盘符分支 + 普通目录 + -1）、DELETE、MKDIR、SHUTDOWN。
    #[test]
    fn integration_list_delete_mkdir_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t1_pc");
        fs::write(pc_dir.join("a.txt"), b"abc").unwrap();
        fs::create_dir(pc_dir.join("sub")).unwrap();
        let pc_s = pc_dir.to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, _transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 4, true).unwrap();

            // LIST_FILES "/"：Windows 盘符分支（name==path，尾随 ":\\"）。
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf("/").unwrap();
            let count = ct.read_i32().unwrap();
            assert!(count >= 1);
            for _ in 0..count {
                let name = ct.read_utf().unwrap();
                let path = ct.read_utf().unwrap();
                assert_eq!(name, path);
                assert!(path.ends_with(":\\"));
                ct.read_i64().unwrap();
                ct.read_i64().unwrap();
                ct.read_bool().unwrap();
            }

            // LIST_FILES 普通目录：2 项（a.txt、sub）。
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf(&pc_s).unwrap();
            let count = ct.read_i32().unwrap();
            assert_eq!(count, 2);
            let mut names: Vec<String> = Vec::new();
            for _ in 0..count {
                let name = ct.read_utf().unwrap();
                ct.read_utf().unwrap();
                ct.read_i64().unwrap();
                ct.read_i64().unwrap();
                ct.read_bool().unwrap();
                names.push(name);
            }
            names.sort();
            assert_eq!(names, vec!["a.txt".to_string(), "sub".to_string()]);

            // LIST_FILES 不存在 → -1。
            ct.write_i16(controller_ids::LIST_FILES).unwrap();
            ct.write_utf(&format!("{pc_s}\\nope")).unwrap();
            assert_eq!(ct.read_i32().unwrap(), -1);

            // DELETE a.txt → true，再次 → false。
            ct.write_i16(controller_ids::DELETE_FILE).unwrap();
            ct.write_utf(&format!("{pc_s}\\a.txt")).unwrap();
            assert!(ct.read_bool().unwrap());
            ct.write_i16(controller_ids::DELETE_FILE).unwrap();
            ct.write_utf(&format!("{pc_s}\\a.txt")).unwrap();
            assert!(!ct.read_bool().unwrap());

            // MKDIR newdir → true，再次 → false。
            ct.write_i16(controller_ids::MKDIR).unwrap();
            ct.write_utf(&pc_s).unwrap();
            ct.write_utf("newdir").unwrap();
            assert!(ct.read_bool().unwrap());
            ct.write_i16(controller_ids::MKDIR).unwrap();
            ct.write_utf(&pc_s).unwrap();
            ct.write_utf("newdir").unwrap();
            assert!(!ct.read_bool().unwrap());

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
        assert!(!pc_dir.join("a.txt").exists());
        assert!(pc_dir.join("newdir").exists());
    }

    /// 2 通道上传：0 长度文件 + 中文文件名 + 子目录文件；总流量=文件字节和。
    #[test]
    fn integration_upload_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t2_pc");
        let android_dir = temp_root("t2_android");
        fs::create_dir_all(pc_dir.join("sub")).unwrap();
        fs::write(pc_dir.join("empty.txt"), b"").unwrap();
        fs::write(pc_dir.join("中文.txt"), "你好世界".as_bytes()).unwrap();
        fs::write(pc_dir.join("sub").join("inner.txt"), b"inner-data").unwrap();
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = android_dir.to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0", "ch1"], 4, true).unwrap();

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(3).unwrap();
            ct.write_utf(&format!("{pc_s}\\empty.txt")).unwrap();
            ct.write_utf(&format!("{pc_s}\\中文.txt")).unwrap();
            ct.write_utf(&format!("{pc_s}\\sub\\inner.txt")).unwrap();
            ct.write_utf(&android_dir_s).unwrap();
            ct.write_i32(current_file_system()).unwrap();
            ct.write_utf(&pc_s).unwrap();

            let conns = vec![
                Arc::new(TransferConnection::new("ch0")),
                Arc::new(TransferConnection::new("ch1")),
            ];
            let scb = Arc::new(RecordClientCb::default());
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                conns,
                TempFs,
                &mut ct,
                transfers,
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);
            let complete = scb.complete.lock().unwrap();
            assert_eq!(complete.len(), 1);
            assert!(!complete[0].0); // 接收端 is_upload=false
            assert_eq!(complete[0].1, 22); // 0 + 12 + 10
            assert!(scb.channel_errors.lock().unwrap().is_empty());

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        assert_eq!(tclient.sending.load(Ordering::SeqCst), 1);
        let complete = tclient.complete.lock().unwrap();
        assert_eq!(complete.len(), 1);
        assert!(complete[0].0); // 发送端 is_upload=true
        assert_eq!(complete[0].1, 22);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);

        assert_eq!(fs::read(android_dir.join("empty.txt")).unwrap(), b"");
        assert_eq!(
            fs::read(android_dir.join("中文.txt")).unwrap(),
            "你好世界".as_bytes()
        );
        assert_eq!(
            fs::read(android_dir.join("sub").join("inner.txt")).unwrap(),
            b"inner-data"
        );
    }

    /// 2 通道下载：客户端 receive_files 落盘；中文文件名 + 总流量。
    #[test]
    fn integration_download_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let android_src = temp_root("t3_src");
        let pc_out = temp_root("t3_out");
        fs::write(android_src.join("dl.txt"), b"download-me").unwrap();
        fs::write(android_src.join("中文2.txt"), "下载测试".as_bytes()).unwrap();
        let android_src_s = android_src.to_string_lossy().into_owned();
        let pc_out_s = pc_out.to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0", "ch1"], 4, true).unwrap();

            // REQUEST_RECEIVE 无载荷。
            ct.write_i16(controller_ids::REQUEST_RECEIVE).unwrap();

            let ops = LocalFs;
            let files = vec![
                ops.stat_local(&format!("{android_src_s}\\dl.txt")).unwrap(),
                ops.stat_local(&format!("{android_src_s}\\中文2.txt")).unwrap(),
            ];
            let conns = vec![
                Arc::new(TransferConnection::new("ch0")),
                Arc::new(TransferConnection::new("ch1")),
            ];
            let scb = Arc::new(RecordClientCb::default());
            let res = send_files(
                Arc::new(BufferPool::new(4)),
                files,
                Directory::new(&android_src_s, current_file_system()),
                Directory::new(&pc_out_s, current_file_system()),
                conns,
                LocalFs,
                &mut ct,
                transfers,
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);
            let complete = scb.complete.lock().unwrap();
            assert_eq!(complete.len(), 1);
            assert!(complete[0].0); // 发送端 is_upload=true
            assert_eq!(complete[0].1, 23); // 11 + 12

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        assert_eq!(tclient.receiving.load(Ordering::SeqCst), 1);
        let complete = tclient.complete.lock().unwrap();
        assert_eq!(complete.len(), 1);
        assert!(!complete[0].0); // 接收端 is_upload=false
        assert_eq!(complete[0].1, 23);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);

        assert_eq!(fs::read(pc_out.join("dl.txt")).unwrap(), b"download-me");
        assert_eq!(
            fs::read(pc_out.join("中文2.txt")).unwrap(),
            "下载测试".as_bytes()
        );
    }

    /// 2 通道乱序：3×3MB 跨通道交织，seek 归并后逐字节一致。
    #[test]
    fn integration_out_of_order_multichannel() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t4_pc");
        let android_dir = temp_root("t4_android");

        const FILE_SIZE: usize = 3 * 1024 * 1024;
        let mut paths: Vec<String> = Vec::new();
        for i in 0..3usize {
            let name = format!("f{i}.bin");
            let content: Vec<u8> = (0..FILE_SIZE)
                .map(|j| ((j as i64 * 31 + i as i64 * 7) % 251) as u8)
                .collect();
            fs::write(pc_dir.join(&name), &content).unwrap();
            paths.push(pc_dir.join(&name).to_string_lossy().into_owned());
        }
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = android_dir.to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0", "ch1"], 4, true).unwrap();

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(3).unwrap();
            for p in &paths {
                ct.write_utf(p).unwrap();
            }
            ct.write_utf(&android_dir_s).unwrap();
            ct.write_i32(current_file_system()).unwrap();
            ct.write_utf(&pc_s).unwrap();

            let conns = vec![
                Arc::new(TransferConnection::new("ch0")),
                Arc::new(TransferConnection::new("ch1")),
            ];
            let scb = Arc::new(RecordClientCb::default());
            let total = (3 * FILE_SIZE) as i64;
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                conns,
                TempFs,
                &mut ct,
                transfers,
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);
            let complete = scb.complete.lock().unwrap();
            assert_eq!(complete.len(), 1);
            assert!(!complete[0].0);
            assert_eq!(complete[0].1, total);
            assert!(scb.channel_errors.lock().unwrap().is_empty());

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        for i in 0..3usize {
            let name = format!("f{i}.bin");
            let expected: Vec<u8> = (0..FILE_SIZE)
                .map(|j| ((j as i64 * 31 + i as i64 * 7) % 251) as u8)
                .collect();
            let actual = fs::read(android_dir.join(&name)).unwrap();
            assert_eq!(actual, expected, "file {name} mismatch");
        }
        assert_eq!(tclient.sending.load(Ordering::SeqCst), 1);
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
    }

    /// 通道中断：ch0 中途断开 → INTERRUPT 传播 → onIncomplete + EXCEPTION。
    #[test]
    fn integration_channel_interrupt_propagates() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t5_pc");
        fs::create_dir_all(&pc_dir).unwrap();
        const FILE_SIZE: usize = 5 * 1024 * 1024; // 4×5MB = 20 块（2^-20 竞态可忽略）
        let mut paths: Vec<String> = Vec::new();
        for i in 0..4usize {
            let name = format!("g{i}.bin");
            let content: Vec<u8> = (0..FILE_SIZE)
                .map(|j| ((j as i64 * 13 + i as i64 * 5) % 251) as u8)
                .collect();
            fs::write(pc_dir.join(&name), &content).unwrap();
            paths.push(pc_dir.join(&name).to_string_lossy().into_owned());
        }
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = temp_root("t5_android").to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, mut transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0", "ch1"], 4, true).unwrap();

            // ch0 断开：客户端 SendFileCall0 写 ch0 必失败 → EXCEPTION + INTERRUPT。
            drop(transfers.remove(0).into_inner());

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(4).unwrap();
            for p in &paths {
                ct.write_utf(p).unwrap();
            }
            ct.write_utf(&android_dir_s).unwrap();
            ct.write_i32(current_file_system()).unwrap();
            ct.write_utf(&pc_s).unwrap();

            // 仅 ch1 接收；客户端发送线程失败 → receive_files 以 Err/Ok(false) 收尾。
            let ch1 = transfers.remove(0);
            let conn = Arc::new(TransferConnection::new("ch1"));
            let scb = Arc::new(RecordClientCb::default());
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                vec![conn],
                TempFs,
                &mut ct,
                vec![ch1],
                Arc::clone(&scb) as SharedCallback,
            );
            match res {
                // Err：客户端提前退出后 ct 被 drop，服务端 read_bool 得 EOF（忠实 Java）。
                Ok(false) | Err(_) => {}
                Ok(true) => panic!("unexpected complete"),
            }
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();

        assert!(tclient.incomplete.load(Ordering::SeqCst) >= 1);
        let errs = tclient.channel_errors.lock().unwrap();
        assert!(errs.iter().any(|(_, ty)| *ty == ERROR_TYPE_EXCEPTION));
        drop(errs);

        // drop 客户端使服务端 ct.read_bool 得 EOF 后退出。
        drop(client);
        server.join().unwrap();
    }

    /// 读错误：客户端 open_file 失败 → READ_ERROR → 双端 on_read_file_error。
    #[test]
    fn integration_read_error_propagates() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t6_pc");
        fs::write(pc_dir.join("bad.txt"), b"will-fail").unwrap();
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = temp_root("t6_android").to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, mut transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 4, true).unwrap();

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(1).unwrap();
            ct.write_utf(&format!("{pc_s}\\bad.txt")).unwrap();
            ct.write_utf(&android_dir_s).unwrap();
            ct.write_i32(current_file_system()).unwrap();
            ct.write_utf(&pc_s).unwrap();

            let conn = Arc::new(TransferConnection::new("ch0"));
            let scb = Arc::new(RecordClientCb::default());
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                vec![conn],
                TempFs,
                &mut ct,
                vec![transfers.remove(0)],
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);
            assert_eq!(scb.read_file_error.lock().unwrap().len(), 1);

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                OpenFailSource,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        assert!(!tclient.read_file_error.lock().unwrap().is_empty());
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
    }

    /// 写错误：服务端 create_and_open_file 失败 → 双端 on_write_file_error。
    #[test]
    fn integration_write_error_propagates() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t7_pc");
        fs::write(pc_dir.join("bad.txt"), b"0123456789").unwrap();
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = temp_root("t7_android").to_string_lossy().into_owned();

        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, mut transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 4, true).unwrap();

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(1).unwrap();
            ct.write_utf(&format!("{pc_s}\\bad.txt")).unwrap();
            ct.write_utf(&android_dir_s).unwrap();
            ct.write_i32(current_file_system()).unwrap();
            ct.write_utf(&pc_s).unwrap();

            let conn = Arc::new(TransferConnection::new("ch0"));
            let scb = Arc::new(RecordClientCb::default());
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                vec![conn],
                FailOnBadFs,
                &mut ct,
                vec![transfers.remove(0)],
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);
            assert_eq!(scb.write_file_error.lock().unwrap().len(), 1);

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        assert!(!tclient.write_file_error.lock().unwrap().is_empty());
        assert_eq!(tclient.exited.load(Ordering::SeqCst), 1);
    }

    /// 路径映射：Windows 本地 → UNIX 远端，分隔符 "/"（混合分隔符在 Windows 可读写）。
    #[test]
    fn integration_mapping_windows_to_linux() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let pc_dir = temp_root("t8_pc");
        fs::write(pc_dir.join("photo.jpg"), b"jpeg-bytes").unwrap();
        let pc_s = pc_dir.to_string_lossy().into_owned();
        let android_dir_s = temp_root("t8_android").to_string_lossy().into_owned();

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_main = Arc::clone(&recorded);
        let android_dir_s_main = android_dir_s.clone();
        let tclient = Arc::new(RecordClientCb::default());

        let server = thread::spawn(move || {
            let (mut ct, mut transfers, _fs, _home) =
                accept_and_handshake(&listener, true, 0, &["ch0"], 4, true).unwrap();

            ct.write_i16(controller_ids::REQUEST_SEND).unwrap();
            ct.write_i32(1).unwrap();
            ct.write_utf(&format!("{pc_s}\\photo.jpg")).unwrap();
            ct.write_utf(&android_dir_s).unwrap(); // remote_dir
            ct.write_i32(FILE_SYSTEM_UNIX).unwrap(); // remote_fs
            ct.write_utf(&pc_s).unwrap(); // local_dir

            let fs_impl = RecordingFs { recorded };
            let conn = Arc::new(TransferConnection::new("ch0"));
            let scb = Arc::new(RecordClientCb::default());
            let res = receive_files(
                Arc::new(BufferPool::new(4)),
                vec![conn],
                fs_impl,
                &mut ct,
                vec![transfers.remove(0)],
                Arc::clone(&scb) as SharedCallback,
            )
            .unwrap();
            assert!(res);

            ct.write_i16(controller_ids::SHUTDOWN).unwrap();
        });

        let cb = MockConnectCb::default();
        let mut client = HFXClient::new("127.0.0.1", port as i32, "/home");
        assert!(client.connect(&cb, &LocalFs).unwrap());
        client
            .start(
                &LocalFs,
                LocalFs,
                LocalFs,
                Arc::clone(&tclient) as Arc<dyn ClientCallBack + Send + Sync>,
            )
            .unwrap();
        server.join().unwrap();

        let rec = recorded_main.lock().unwrap();
        assert!(
            rec.contains(&format!("file {android_dir_s_main}/photo.jpg")),
            "recorded: {rec:?}"
        );
        drop(rec);
        assert_eq!(
            fs::read(format!("{android_dir_s_main}/photo.jpg")).unwrap(),
            b"jpeg-bytes"
        );
    }
}