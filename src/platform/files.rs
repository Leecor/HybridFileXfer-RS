//! files.rs — LocalFs：本地文件系统钩子（规格 §4.8）。
//!
//! Java 对应物（三个类合并为一个无状态类型）：
//! - JdkHFXClient → PlatformOps（deleteLocalFile/mkdir/listFiles/listRoots/stat/availableMemoryMB）
//! - JdkWriteFileCall → WriteFileSystem（接收端）
//! - JdkReadFileCall → ReadSource（发送端）
//!
//! 已声明偏差（汇总；逐条见对应位置注释）：
//! 1. available_memory_mb：Java 用 `Runtime.maxMemory() / 1MB`（JVM 堆上限）；Rust 无
//!    固定堆上限对应物，改用系统当前可用物理内存（Windows：GlobalMemoryStatusEx
//!    .ullAvailPhys；其余平台：/proc/meminfo MemAvailable）。
//! 2. set_file_last_modified 用 `std::fs::set_times` 而非 filetime crate：filetime 0.2.30
//!    在 rustc ≥ 1.99（本机 1.100）下将所有路径型函数标记 deprecated，其弃用提示即
//!    "use `std::fs::set_times` instead"；filetime 内部亦委托 std，语义一致，且无需
//!    `#[allow(deprecated)]`。实测（探针 5/6）：std 对文件与目录均生效，负毫秒
//!    （1970 前）精确往返。
//! 3. deleteLocalFile 递归使用 read_dir 子项路径而非 Java `getAbsolutePath()`：递归仅
//!    影响竞态下的"文件或目录不存在"提示文案（枚举所得子项必然存在），删除结果一致。

use std::fs;
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::engine::read::ReadSource;
use crate::engine::write::WriteFileSystem;
use crate::engine::RemoteEntry;
use crate::protocol::PlatformOps;

#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::GetLogicalDrives;
#[cfg(windows)]
use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

/// SystemTime → 距 epoch 毫秒（允许负值，忠实 Java long 语义）。
fn millis_of(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}

/// Java `File.getName()` 等价：取最后一级路径名（纯字符串运算）。
/// 根路径时 Rust `file_name()` 返回 None，而 Java getName() 返回去掉尾部分隔符的
/// 路径——"C:\\" → "C:"、"/" → ""、"." → "."、".." → ".."——此处对齐。
fn java_file_name(path: &str) -> String {
    if let Some(n) = Path::new(path).file_name() {
        return n.to_string_lossy().into_owned();
    }
    path.trim_end_matches(['\\', '/']).to_string()
}

/// 本地文件系统（单元结构体：无状态；Clone 派生，Send/Sync/'static 自动满足）。
///
/// 同时实现三个钩子（发送端 ReadSource、接收端 WriteFileSystem、平台操作
/// PlatformOps），与 Java 端 JdkReadFileCall/JdkWriteFileCall/JdkHFXClient 的
/// 分工对应（规格 §4.1：平台操作显式注入，偏差见 protocol.rs 模块头）。
#[derive(Clone)]
pub struct LocalFs;

impl LocalFs {
    /// Utils.listRemoteFiles 等价：listFiles() == null → Ok(None)（-1 哨兵）；
    /// 否则逐文件构造 RemoteEntry。
    ///
    /// RemoteFile(File)：name/path 为纯字符串运算（不失败）；isDirectory/
    /// lastModified/size 依赖 stat，失败 → 默认（false/0/0）。此处以单次
    /// metadata() 等价（三字段同源于一次 stat；Java 的多次独立调用在实践中等效）。
    fn list_entries(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
        let read_dir = match fs::read_dir(path) {
            Ok(rd) => rd,
            Err(_) => return Ok(None), // Java：listFiles() == null → null
        };
        let mut entries = Vec::new();
        for item in read_dir {
            // Java listFiles 数组无 null 项；read_dir 迭代错误 → 跳过。
            let Ok(item) = item else { continue };
            let (last_modified, size, is_directory) = match item.metadata() {
                Ok(m) => (
                    millis_of(m.modified().unwrap_or(UNIX_EPOCH)),
                    m.len() as i64,
                    m.is_dir(),
                ),
                Err(_) => (0, 0, false), // RemoteFile 独立取值：失败 → 默认
            };
            entries.push(RemoteEntry {
                name: item.file_name().to_string_lossy().into_owned(),
                path: item.path().to_string_lossy().into_owned(),
                last_modified,
                size,
                is_directory,
            });
        }
        Ok(Some(entries))
    }

    /// JdkWriteFileCall.mkdirsOrThrow 等价（规格 §4.8 配方）：
    /// - 存在且为文件 → 先删（失败 → "cannot delete file X"），再建目录
    ///   （失败 → "cannot mkdirs X"）；
    /// - 存在且为目录 → 不动（Ok）；
    /// - 不存在 → 递归创建（失败 → "cannot mkdirs X"）。
    fn mkdir_or_throw(&self, path: &Path) -> io::Result<()> {
        if path.exists() && path.is_file() && fs::remove_file(path).is_err() {
            return Err(io::Error::other(format!("cannot delete file {}", path.display())));
        }
        if !path.exists() && fs::create_dir_all(path).is_err() {
            return Err(io::Error::other(format!("cannot mkdirs {}", path.display())));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PlatformOps（JdkHFXClient 等价）
// ---------------------------------------------------------------------------

impl PlatformOps for LocalFs {
    /// JdkHFXClient.deleteLocalFile：不存在 → 打印（硬编码中文，忠实 Java）→ false；
    /// 目录 → 递归删除子项后删除空目录；文件 → 删除。
    fn delete_local_file(&self, path: &str) -> io::Result<bool> {
        let p = Path::new(path);
        if !p.exists() {
            println!("文件或目录不存在: {path}");
            return Ok(false);
        }
        if p.is_dir() && let Ok(read_dir) = fs::read_dir(p) {
            for child in read_dir.flatten() {
                // Java：deleteLocalFile(subFile.getAbsolutePath())——见模块头偏差 3。
                let _ = self.delete_local_file(&child.path().to_string_lossy());
            }
        }
        // Java：file.delete()（按当前类型分派）。
        Ok(if p.is_dir() {
            fs::remove_dir(p).is_ok()
        } else {
            fs::remove_file(p).is_ok()
        })
    }

    /// JdkHFXClient.mkdir：`new File(parent, child).mkdirs()`——当且仅当创建了才
    /// true（已存在 → false；失败 → false；规格 §4.8）。
    fn mkdir(&self, parent: &str, child: &str) -> io::Result<bool> {
        let path = Path::new(parent).join(child);
        if path.exists() {
            return Ok(false);
        }
        Ok(fs::create_dir_all(&path).is_ok())
    }

    fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
        self.list_entries(path)
    }

    /// File.listRoots() 等价：Windows 各盘符（path == name，线上写 path 两次）；
    /// 其余平台单元素 ["/"]（handle_list_files 以"单根且为 /"判别 Linux）。
    fn list_roots(&self) -> io::Result<Vec<RemoteEntry>> {
        Ok(list_roots_impl())
    }

    /// `new RemoteFile(new File(path))` 等价（HFXClient.java:298）：name 为最后一级
    /// 路径名（纯字符串运算，无需存在；根路径对齐 Java getName()，见 java_file_name）；
    /// path 原样保留；stat 失败 → 默认。
    fn stat_local(&self, path: &str) -> io::Result<RemoteEntry> {
        let p = Path::new(path);
        let (last_modified, size, is_directory) = match fs::metadata(p) {
            Ok(m) => (
                millis_of(m.modified().unwrap_or(UNIX_EPOCH)),
                m.len() as i64,
                m.is_dir(),
            ),
            Err(_) => (0, 0, false),
        };
        Ok(RemoteEntry {
            name: java_file_name(path),
            path: path.to_string(),
            last_modified,
            size,
            is_directory,
        })
    }

    /// getAvailableMemoryMB 等价。见模块头偏差 1（Java maxMemory → 系统可用内存）。
    fn available_memory_mb(&self) -> i64 {
        available_memory_mb_impl()
    }
}

// ---------------------------------------------------------------------------
// ReadSource（JdkReadFileCall 等价；发送端）
// ---------------------------------------------------------------------------

impl ReadSource for LocalFs {
    /// JdkReadFileCall.fileExists：`new File(path).exists()`（stat 失败 → false，
    /// 不抛）。
    fn file_exists(&self, path: &str) -> io::Result<bool> {
        Ok(Path::new(path).exists())
    }

    fn list_files(&self, path: &str) -> io::Result<Option<Vec<RemoteEntry>>> {
        self.list_entries(path)
    }

    /// JdkReadFileCall.openFile：`new RandomAccessFile(path, "r")` → 只读打开。
    fn open_file(&self, path: &str) -> io::Result<fs::File> {
        fs::File::open(path)
    }
}

// ---------------------------------------------------------------------------
// WriteFileSystem（JdkWriteFileCall 等价；接收端）
// ---------------------------------------------------------------------------

impl WriteFileSystem for LocalFs {
    /// JdkWriteFileCall.createParentDirIfNotExists：父目录不存在则创建；
    /// 无父目录（根/裸文件名）→ 直接返回。
    fn create_parent_dir_if_not_exists(&self, path: &str) -> io::Result<()> {
        match Path::new(path).parent() {
            None => Ok(()),
            Some(parent) => self.mkdir_or_throw(parent),
        }
    }

    /// JdkWriteFileCall.tryMkdirs：`mkdirOrThrow(new File(path))`。
    fn try_mkdirs(&self, path: &str) -> io::Result<()> {
        self.mkdir_or_throw(Path::new(path))
    }

    /// JdkWriteFileCall.createAndOpenFile：`RandomAccessFile(path,"rw")` +
    /// `setLength(length)`——创建/打开（不截断）并预分配/调整到 length。
    fn create_and_open_file(&self, path: &str, length: i64) -> io::Result<fs::File> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.set_len(length as u64)?;
        Ok(file)
    }

    /// JdkWriteFileCall.setFileLastModified：`new File(path).setLastModified(time)`
    /// ——失败返回 false（不抛）。见模块头偏差 2（std::fs::set_times 替代 filetime；
    /// 仅设 mtime，与 Java 一致；负毫秒支持已实测）。
    fn set_file_last_modified(&self, path: &str, time: i64) -> io::Result<bool> {
        let system_time = if time >= 0 {
            UNIX_EPOCH + Duration::from_millis(time as u64)
        } else {
            UNIX_EPOCH - Duration::from_millis((-time) as u64)
        };
        Ok(fs::set_times(path, fs::FileTimes::new().set_modified(system_time)).is_ok())
    }
}

// ---------------------------------------------------------------------------
// 平台相关实现
// ---------------------------------------------------------------------------

/// Windows：GetLogicalDrives 位掩码 → 各盘符；逐个 stat（不可用盘符 → 默认值，
/// 与 Java File.listRoots() + RemoteFile 取值语义一致）。
#[cfg(windows)]
fn list_roots_impl() -> Vec<RemoteEntry> {
    let mask = unsafe { GetLogicalDrives() };
    let mut roots = Vec::new();
    for letter in b'A'..=b'Z' {
        if mask & (1u32 << u32::from(letter - b'A')) == 0 {
            continue;
        }
        let path = format!("{}:\\", letter as char);
        let (last_modified, size, is_directory) = match fs::metadata(&path) {
            Ok(m) => (
                millis_of(m.modified().unwrap_or(UNIX_EPOCH)),
                m.len() as i64,
                m.is_dir(),
            ),
            Err(_) => (0, 0, false),
        };
        roots.push(RemoteEntry {
            name: path.clone(),
            path,
            last_modified,
            size,
            is_directory,
        });
    }
    roots
}

/// 其余平台：File.listRoots() 单元素 "/"。
#[cfg(not(windows))]
fn list_roots_impl() -> Vec<RemoteEntry> {
    let path = "/".to_string();
    let (last_modified, size, is_directory) = match fs::metadata(&path) {
        Ok(m) => (
            millis_of(m.modified().unwrap_or(UNIX_EPOCH)),
            m.len() as i64,
            m.is_dir(),
        ),
        Err(_) => (0, 0, false),
    };
    vec![RemoteEntry {
        name: path.clone(),
        path,
        last_modified,
        size,
        is_directory,
    }]
}

/// Windows：GlobalMemoryStatusEx.ullAvailPhys（kB → MB）。失败 → 0。
#[cfg(windows)]
fn available_memory_mb_impl() -> i64 {
    let mut status: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
    status.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
    if unsafe { GlobalMemoryStatusEx(&mut status) } != 0 {
        (status.ullAvailPhys / (1024 * 1024)) as i64
    } else {
        0
    }
}

/// 其余平台：/proc/meminfo MemAvailable（kB → MB）。失败 → 0。
#[cfg(not(windows))]
fn available_memory_mb_impl() -> i64 {
    let text = match fs::read_to_string("/proc/meminfo") {
        Ok(t) => t,
        Err(_) => return 0,
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemAvailable:") {
            let kb: i64 = rest
                .trim()
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            return kb / 1024;
        }
    }
    0
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("hfx_t16_{}_{}", std::process::id(), name))
    }

    fn cleanup(p: &Path) {
        let _ = fs::remove_dir_all(p);
        let _ = fs::remove_file(p);
    }

    /// 每个测试独立目录：前后清理，避免残留与串扰。
    fn fresh(name: &str) -> std::path::PathBuf {
        let p = temp_path(name);
        cleanup(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn delete_missing_returns_false() {
        let dir = fresh("del_missing");
        let p = dir.join("nope.txt");
        let fs_impl = LocalFs;
        assert!(!fs_impl.delete_local_file(p.to_str().unwrap()).unwrap());
        cleanup(&dir);
    }

    #[test]
    fn delete_file_returns_true() {
        let dir = fresh("del_file");
        let p = dir.join("f.txt");
        fs::write(&p, b"x").unwrap();
        let fs_impl = LocalFs;
        assert!(fs_impl.delete_local_file(p.to_str().unwrap()).unwrap());
        assert!(!p.exists());
        cleanup(&dir);
    }

    #[test]
    fn delete_directory_recursive() {
        let dir = fresh("del_dir");
        let sub = dir.join("sub");
        fs::create_dir_all(&sub).unwrap();
        fs::write(sub.join("a.txt"), b"aaa").unwrap();
        fs::write(dir.join("b.txt"), b"bbb").unwrap();
        let fs_impl = LocalFs;
        assert!(fs_impl.delete_local_file(dir.to_str().unwrap()).unwrap());
        assert!(!dir.exists());
    }

    #[test]
    fn mkdir_semantics() {
        let dir = fresh("mkdir");
        let fs_impl = LocalFs;
        // 新建 → true
        assert!(fs_impl.mkdir(dir.to_str().unwrap(), "newdir").unwrap());
        assert!(dir.join("newdir").is_dir());
        // 已存在 → false
        assert!(!fs_impl.mkdir(dir.to_str().unwrap(), "newdir").unwrap());
        // 同名是文件 → false
        fs::write(dir.join("afile"), b"x").unwrap();
        assert!(!fs_impl.mkdir(dir.to_str().unwrap(), "afile").unwrap());
        cleanup(&dir);
    }

    #[test]
    fn list_entries_fields_and_none() {
        let dir = fresh("list");
        let sub = dir.join("subdir");
        fs::create_dir_all(&sub).unwrap();
        fs::write(dir.join("f.txt"), b"12345").unwrap();

        let fs_impl = LocalFs;
        let entries = fs_impl.list_entries(dir.to_str().unwrap()).unwrap().unwrap();
        let mut sorted: Vec<&RemoteEntry> = entries.iter().collect();
        sorted.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(sorted.len(), 2);
        let f = sorted.iter().find(|e| e.name == "f.txt").unwrap();
        assert_eq!(f.size, 5);
        assert!(!f.is_directory);
        assert_eq!(f.path, dir.join("f.txt").to_string_lossy());
        let d = sorted.iter().find(|e| e.name == "subdir").unwrap();
        assert!(d.is_directory);

        // 不可列 → None
        assert!(fs_impl.list_entries(dir.join("missing").to_str().unwrap()).unwrap().is_none());
        cleanup(&dir);
    }

    #[test]
    fn stat_local_fields() {
        let dir = fresh("stat");
        let p = dir.join("f.txt");
        fs::write(&p, b"12345").unwrap();
        let fs_impl = LocalFs;

        let e = fs_impl.stat_local(p.to_str().unwrap()).unwrap();
        assert_eq!(e.name, "f.txt");
        assert_eq!(e.size, 5);
        assert!(!e.is_directory);
        assert_eq!(e.path, p.to_string_lossy());
        assert!(e.last_modified > 0);

        // 不存在 → path/name 原样（纯字符串运算），stat 字段默认
        let missing = dir.join("nope.txt");
        let e2 = fs_impl.stat_local(missing.to_str().unwrap()).unwrap();
        assert_eq!(e2.name, "nope.txt");
        assert_eq!(e2.path, missing.to_string_lossy());
        assert_eq!((e2.last_modified, e2.size, e2.is_directory), (0, 0, false));
        cleanup(&dir);
    }

    #[test]
    fn stat_local_root_path_name_matches_java() {
        let fs_impl = LocalFs;
        // 根路径对齐 Java File.getName()："C:\" → "C:"，"/" → ""。
        #[cfg(windows)]
        {
            let e = fs_impl.stat_local("C:\\").unwrap();
            assert_eq!(e.name, "C:");
            assert_eq!(e.path, "C:\\");
        }
        #[cfg(not(windows))]
        {
            let e = fs_impl.stat_local("/").unwrap();
            assert_eq!(e.name, "");
            assert_eq!(e.path, "/");
        }
        // "." / ".." 对齐 Java getName()（name 为纯字符串运算，与存在性无关）。
        assert_eq!(fs_impl.stat_local(".").unwrap().name, ".");
        assert_eq!(fs_impl.stat_local("..").unwrap().name, "..");
    }

    #[test]
    fn create_and_open_file_sets_length() {
        let dir = fresh("open");
        let fs_impl = LocalFs;
        // 新建 → 预分配 length
        let p = dir.join("new.bin");
        let f = fs_impl.create_and_open_file(p.to_str().unwrap(), 10).unwrap();
        assert_eq!(f.metadata().unwrap().len(), 10);
        drop(f);
        // 已存在 → 截断到 length（不截断内容开头——truncate(false)）
        fs::write(&p, b"0123456789ABC").unwrap();
        let f = fs_impl.create_and_open_file(p.to_str().unwrap(), 5).unwrap();
        assert_eq!(f.metadata().unwrap().len(), 5);
        cleanup(&dir);
    }

    #[test]
    fn try_mkdirs_replaces_file_creates_dirs() {
        let dir = fresh("mkdirs");
        let fs_impl = LocalFs;
        // 新建目录
        fs_impl.try_mkdirs(dir.join("d1").to_str().unwrap()).unwrap();
        assert!(dir.join("d1").is_dir());
        // 已存在目录 → Ok
        fs_impl.try_mkdirs(dir.join("d1").to_str().unwrap()).unwrap();
        // 同名文件 → 删文件建目录
        let f = dir.join("d2");
        fs::write(&f, b"x").unwrap();
        fs_impl.try_mkdirs(f.to_str().unwrap()).unwrap();
        assert!(f.is_dir());
        // 嵌套创建
        fs_impl
            .try_mkdirs(dir.join("a/b/c").to_str().unwrap())
            .unwrap();
        assert!(dir.join("a/b/c").is_dir());
        cleanup(&dir);
    }

    #[test]
    fn create_parent_dir_semantics() {
        let dir = fresh("parent");
        let fs_impl = LocalFs;
        // 嵌套 → 父目录创建
        fs_impl
            .create_parent_dir_if_not_exists(dir.join("x/y.txt").to_str().unwrap())
            .unwrap();
        assert!(dir.join("x").is_dir());
        // 无父目录（裸文件名）→ Ok 不创建
        fs_impl.create_parent_dir_if_not_exists("bare.txt").unwrap();
        // 父目录已存在 → Ok
        fs_impl
            .create_parent_dir_if_not_exists(dir.join("x/y.txt").to_str().unwrap())
            .unwrap();
        cleanup(&dir);
    }

    #[test]
    fn set_file_last_modified_round_trip() {
        let dir = fresh("mtime");
        let fs_impl = LocalFs;
        // 文件：精确毫秒往返
        let p = dir.join("f.txt");
        fs::write(&p, b"x").unwrap();
        assert!(fs_impl.set_file_last_modified(p.to_str().unwrap(), 1_600_000_000_000).unwrap());
        let back = fs::metadata(&p).unwrap().modified().unwrap();
        assert_eq!(millis_of(back), 1_600_000_000_000);
        // 目录：同样生效（探针 5 验证 std 对目录可用）
        let d = dir.join("sub");
        fs::create_dir_all(&d).unwrap();
        assert!(fs_impl.set_file_last_modified(d.to_str().unwrap(), 1_700_000_000_000).unwrap());
        let back = fs::metadata(&d).unwrap().modified().unwrap();
        assert_eq!(millis_of(back), 1_700_000_000_000);
        // 负毫秒（1970 前，探针 6 验证）
        assert!(fs_impl.set_file_last_modified(p.to_str().unwrap(), -1_500).unwrap());
        let back = fs::metadata(&p).unwrap().modified().unwrap();
        assert_eq!(millis_of(back), -1_500);
        // 不存在 → false（不抛）
        assert!(!fs_impl.set_file_last_modified(dir.join("nope").to_str().unwrap(), 0).unwrap());
        cleanup(&dir);
    }

    #[test]
    fn list_roots_shape() {
        let fs_impl = LocalFs;
        let roots = fs_impl.list_roots().unwrap();
        #[cfg(windows)]
        {
            assert!(!roots.is_empty());
            for root in &roots {
                assert_eq!(root.path.len(), 3, "盘符路径形如 X:\\");
                assert!(root.path.ends_with(":\\"));
                // 线上写 path 两次：name 与 path 同值（T15 契约）。
                assert_eq!(root.name, root.path);
                assert!(root.is_directory);
            }
        }
        #[cfg(not(windows))]
        {
            assert_eq!(roots.len(), 1);
            assert_eq!(roots[0].path, "/");
            assert!(roots[0].is_directory);
        }
    }

    #[test]
    fn read_source_hooks() {
        let dir = fresh("read");
        let p = dir.join("f.txt");
        fs::write(&p, b"hello").unwrap();
        let fs_impl = LocalFs;
        assert!(fs_impl.file_exists(p.to_str().unwrap()).unwrap());
        assert!(!fs_impl.file_exists(dir.join("nope").to_str().unwrap()).unwrap());
        let mut f = fs_impl.open_file(p.to_str().unwrap()).unwrap();
        let mut buf = [0u8; 5];
        std::io::Read::read_exact(&mut f, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
        cleanup(&dir);
    }

    #[test]
    fn available_memory_positive() {
        assert!(LocalFs.available_memory_mb() > 0);
    }

    #[test]
    fn local_fs_shared_requirements() {
        fn assert_shared<T: Clone + Send + Sync + 'static>() {}
        assert_shared::<LocalFs>();
        // 克隆独立可用（无状态）
        let a = LocalFs;
        let b = a.clone();
        assert_eq!(a.available_memory_mb(), b.available_memory_mb());
    }
}