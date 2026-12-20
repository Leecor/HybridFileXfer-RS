//! 路径规范化与传输路径映射（对齐 Directory.java，规格 §4.8）。

/// 对齐 Directory.FILE_SYSTEM_UNIX = 0（Directory.java:13）。
pub const FILE_SYSTEM_UNIX: i32 = 0;
/// 对齐 Directory.FILE_SYSTEM_WINDOWS = 1（Directory.java:14）。
pub const FILE_SYSTEM_WINDOWS: i32 = 1;

/// 对齐 Directory.getCurrentFileSystem()（Directory.java:154-160）：
/// Java 以 `File.separator.equals("\\")` 判定；Rust 以 `cfg!(windows)` 等价判定。
pub fn current_file_system() -> i32 {
    if cfg!(windows) {
        FILE_SYSTEM_WINDOWS
    } else {
        FILE_SYSTEM_UNIX
    }
}

fn separator_for(file_system: i32) -> char {
    if file_system == FILE_SYSTEM_WINDOWS {
        '\\'
    } else {
        '/'
    }
}

/// 对齐 Directory.normalizePath（Directory.java:25-47）。
/// 空/"/" → "/"；Windows 端 "/"→"\\"；"C:" 补分隔符；非根路径保证以分隔符结尾。
fn normalize_path(path: &str, file_system: i32) -> String {
    if path.is_empty() || path == "/" {
        return "/".to_string();
    }
    let separator = separator_for(file_system);
    let mut path = path.to_string();
    if file_system == FILE_SYSTEM_WINDOWS {
        path = path.replace('/', "\\");
    }
    // 盘符形式 "C:" 补分隔符（对齐正则 ^[A-Za-z]:$）
    if file_system == FILE_SYSTEM_WINDOWS && is_bare_drive(&path) {
        path.push('\\');
    }
    if !path.ends_with(separator) {
        path.push(separator);
    }
    path
}

fn is_bare_drive(path: &str) -> bool {
    let b = path.as_bytes();
    b.len() == 2 && b[0].is_ascii_alphabetic() && b[1] == b':'
}

/// 逐段清洗：`[\\ : * ? " < > |]` → `_`（对齐 Directory.java:141-147 正则 `[\\\\:*?\"<>|]`）。
/// 注意：两端平台都执行本清洗（规格 §4.5.1 第 3 条澄清：Linux 仅"规范化阶段"不替换 `\`）。
fn sanitize_segment(seg: &str) -> String {
    seg.chars()
        .map(|c| {
            if matches!(c, '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '_'
            } else {
                c
            }
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directory {
    pub path: String,
    pub file_system: i32,
}

impl Directory {
    /// 对齐 Directory 构造函数：内部做 normalizePath。
    pub fn new(path: &str, file_system: i32) -> Self {
        Self {
            path: normalize_path(path, file_system),
            file_system,
        }
    }

    /// 对齐 Directory.parent()（Directory.java:49-65）。根目录返回 None。
    /// Windows 盘符目录（如 "C:\"）的上级为 Directory("/", WINDOWS)（原样复刻）。
    #[allow(dead_code)] // 仅单元测试使用；生产路径的父目录由 std::path 处理
    pub fn parent(&self) -> Option<Directory> {
        if self.path == "/" {
            return None;
        }
        let trimmed = &self.path[..self.path.len() - 1]; // 去掉末尾分隔符
        if self.file_system == FILE_SYSTEM_UNIX {
            match trimmed.rfind('/') {
                Some(idx) if idx > 0 => Some(Directory::new(&trimmed[..idx + 1], FILE_SYSTEM_UNIX)),
                _ => Some(Directory::new("/", FILE_SYSTEM_UNIX)),
            }
        } else {
            match trimmed.rfind('\\') {
                // idx <= 2：盘符目录 "C:\..." 的上级为 "/"（对齐 Java）
                Some(idx) if idx > 2 => Some(Directory::new(&trimmed[..idx + 1], FILE_SYSTEM_WINDOWS)),
                _ => Some(Directory::new("/", FILE_SYSTEM_WINDOWS)),
            }
        }
    }

    /// 对齐 Directory.append()（Directory.java:67-73）：去除 child 前导分隔符后拼接。
    #[allow(dead_code)] // 仅单元测试使用；生产路径的拼接由 std::path 处理
    pub fn append(&self, child: &str) -> Directory {
        if child.is_empty() {
            return self.clone();
        }
        let mut child = child;
        while child.starts_with('/') || child.starts_with('\\') {
            child = &child[1..];
        }
        Directory::new(&format!("{}{}", self.path, child), self.file_system)
    }

    /// 对齐 Directory.generateTransferPath（Directory.java:107-152）——发送路径映射核心。
    pub fn generate_transfer_path(&self, file: &str, remote: &Directory) -> String {
        let local_sep = separator_for(self.file_system);
        let remote_sep = separator_for(remote.file_system);

        // 规范化输入：Windows 端把 "/" 替换为 "\\"；Linux 端原样
        let normalized_file = if self.file_system == FILE_SYSTEM_WINDOWS {
            file.replace('/', "\\")
        } else {
            file.to_string()
        };

        // 求相对路径：以本地目录（已含尾分隔符）开头则截掉前缀；否则去掉前导分隔符
        let relative_path = if normalized_file.starts_with(self.path.as_str()) {
            &normalized_file[self.path.len()..]
        } else if normalized_file.starts_with(local_sep) {
            &normalized_file[1..]
        } else {
            &normalized_file
        };

        // 按 localSep 拆段，逐段清洗（跳过空段）
        let mut sanitized: Vec<String> = Vec::new();
        for seg in relative_path.split(local_sep) {
            if seg.is_empty() {
                continue;
            }
            sanitized.push(sanitize_segment(seg));
        }
        let sanitized_relative: String = sanitized
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(&remote_sep.to_string());

        if sanitized_relative.is_empty() {
            remote.path.clone()
        } else {
            format!("{}{}", remote.path, sanitized_relative)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_path_rules() {
        // 空与根
        assert_eq!(Directory::new("", FILE_SYSTEM_UNIX).path, "/");
        assert_eq!(Directory::new("/", FILE_SYSTEM_UNIX).path, "/");
        assert_eq!(Directory::new("/", FILE_SYSTEM_WINDOWS).path, "/");
        // UNIX：补尾分隔符
        assert_eq!(Directory::new("/sdcard", FILE_SYSTEM_UNIX).path, "/sdcard/");
        assert_eq!(Directory::new("/mnt/ssd/", FILE_SYSTEM_UNIX).path, "/mnt/ssd/");
        // Windows：" / "→"\"，补尾分隔符
        assert_eq!(Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS).path, "C:\\pics\\");
        assert_eq!(Directory::new("C:/pics", FILE_SYSTEM_WINDOWS).path, "C:\\pics\\");
        // 盘符补分隔符
        assert_eq!(Directory::new("C:", FILE_SYSTEM_WINDOWS).path, "C:\\");
        assert_eq!(Directory::new("d:", FILE_SYSTEM_WINDOWS).path, "d:\\");
    }

    #[test]
    fn parent_unix() {
        let root = Directory::new("/", FILE_SYSTEM_UNIX);
        assert_eq!(root.parent(), None);
        let sdcard = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        assert_eq!(sdcard.parent().unwrap().path, "/");
        let mnt = Directory::new("/mnt/ssd", FILE_SYSTEM_UNIX);
        assert_eq!(mnt.parent().unwrap().path, "/mnt/");
    }

    #[test]
    fn parent_windows_drive_parent_is_root() {
        // 复刻 Java 怪癖："C:\" 的上级是 Directory("/", WINDOWS)
        let drive = Directory::new("C:\\", FILE_SYSTEM_WINDOWS);
        let p = drive.parent().unwrap();
        assert_eq!(p.path, "/");
        assert_eq!(p.file_system, FILE_SYSTEM_WINDOWS);
        let pics = Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS);
        assert_eq!(pics.parent().unwrap().path, "/");
        let sub = Directory::new("C:\\pics\\sub", FILE_SYSTEM_WINDOWS);
        assert_eq!(sub.parent().unwrap().path, "C:\\pics\\");
    }

    #[test]
    fn append_strips_leading_separators() {
        let local = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        // 复刻 Java：append 经构造函数规范化，文件路径也会补尾分隔符
        assert_eq!(local.append("1.jpg").path, "/sdcard/1.jpg/");
        assert_eq!(local.append("/1.jpg").path, "/sdcard/1.jpg/");
        assert_eq!(local.append("\\\\1.jpg").path, "/sdcard/1.jpg/");
        assert_eq!(local.append("").path, "/sdcard/");
        let win = Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS);
        assert_eq!(win.append("1.jpg").path, "C:\\pics\\1.jpg\\");
    }

    // 规格 Directory.java:74-81 五行对照表
    #[test]
    fn transfer_path_table_linux_to_windows() {
        let local = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        let remote = Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS);
        // 行1：/sdcard/1.jpg → C:\pics\1.jpg
        assert_eq!(
            local.generate_transfer_path("/sdcard/1.jpg", &remote),
            "C:\\pics\\1.jpg"
        );
        // 行2：/sdcard/\.jpg → C:\pics\_.jpg（\ 清洗为 _）
        assert_eq!(
            local.generate_transfer_path("/sdcard/\\.jpg", &remote),
            "C:\\pics\\_.jpg"
        );
        // 行3：冒号文件名 → 下划线
        assert_eq!(
            local.generate_transfer_path("/sdcard/2025-2-8 17:10:25.jpg", &remote),
            "C:\\pics\\2025-2-8 17_10_25.jpg"
        );
    }

    #[test]
    fn transfer_path_table_linux_to_linux() {
        let local = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        let remote = Directory::new("/mnt/ssd", FILE_SYSTEM_UNIX);
        assert_eq!(
            local.generate_transfer_path("/sdcard/2025-2-8 17:10:25.jpg", &remote),
            "/mnt/ssd/2025-2-8 17_10_25.jpg"
        );
        // 澄清点：Linux 端逐段清洗仍把文件名中的 `\` 替换为 `_`
        assert_eq!(
            local.generate_transfer_path("/sdcard/a\\b.jpg", &remote),
            "/mnt/ssd/a_b.jpg"
        );
    }

    #[test]
    fn transfer_path_table_windows_to_linux() {
        let local = Directory::new("C:\\pics", FILE_SYSTEM_WINDOWS);
        let remote = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        assert_eq!(
            local.generate_transfer_path("C:\\pics\\1.jpg", &remote),
            "/sdcard/1.jpg"
        );
    }

    #[test]
    fn transfer_path_relative_fallback() {
        // 文件不以本地目录开头：去掉前导分隔符后照传
        let local = Directory::new("/sdcard", FILE_SYSTEM_UNIX);
        let remote = Directory::new("/mnt/ssd", FILE_SYSTEM_UNIX);
        assert_eq!(
            local.generate_transfer_path("/other/2.jpg", &remote),
            "/mnt/ssd/other/2.jpg"
        );
        // 相对路径结果与本地目录重合时返回 remote.path（空串分支）
        assert_eq!(
            local.generate_transfer_path("/sdcard/", &remote),
            "/mnt/ssd/"
        );
    }

    #[test]
    fn current_file_system_matches_cfg() {
        let fs = current_file_system();
        if cfg!(windows) {
            assert_eq!(fs, FILE_SYSTEM_WINDOWS);
        } else {
            assert_eq!(fs, FILE_SYSTEM_UNIX);
        }
    }
}