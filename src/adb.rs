//! adb 模块（规格 §4.4，定稿策略实现）。
//!
//! 三级回退：PATH 中 `adb` → 工作目录 `./adb`（Windows 含 `./adb.exe`）→
//! 打印 `adb_not_found` + 官方下载链接并 exit(1)。
//!
//! Java 怪癖注明：Java 用 `Runtime.exec("adb version")`，PATH 中完全没有 adb 时
//! 抛 IOException，被外层 catch 捕获后直接失败返回（仅打印堆栈），`./adb` 回退
//! 实际只在 "adb 存在但 version 退出码非 0" 时可达（Main.java:262-274）。
//! Rust 版按定稿策略实现三级回退，不复刻该怪癖。
//!
//! forward 输出（复刻 Main.java:288-306）：stderr 逐行透传到 stderr；
//! stdout 逐行加 `adb:` 前缀打印到 stdout；退出码 0 → 成功。

use std::io::{BufRead, BufReader, IsTerminal};
use std::process::{Command, Stdio};

use crate::i18n;

pub const ADB_DOWNLOAD_URL: &str = "https://developer.android.com/studio/releases/platform-tools";

/// 启动命令并等待：能运行且退出码 0 → true；启动失败或非 0 → false。
fn probe_success(cmd: &mut Command) -> bool {
    match cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn() {
        Ok(mut child) => child.wait().map(|s| s.success()).unwrap_or(false),
        Err(_) => false,
    }
}

/// 工作目录候选（Windows 下可执行文件为 adb.exe；Java CreateProcess 对无扩展名
/// 自动补 .exe，故两者都检查）。
pub fn local_candidates() -> &'static [&'static str] {
    if cfg!(windows) {
        &["./adb.exe", "./adb"]
    } else {
        &["./adb"]
    }
}

/// 三级回退查找 adb；全部失败时打印提示 + 链接并 exit(1)（规格 §4.4.2，
/// 退出码 1 为定稿改进——原 Java 行为是返回 0）。
pub fn find_adb() -> String {
    // 1) PATH 中查找
    if probe_success(Command::new("adb").arg("version")) {
        return "adb".to_string();
    }
    // 2) 工作目录回退
    for candidate in local_candidates() {
        if std::path::Path::new(candidate).exists()
            && probe_success(Command::new(candidate).arg("version"))
        {
            return (*candidate).to_string();
        }
    }
    // 3) 提示下载并退出
    report_not_found();
    std::process::exit(1);
}

fn report_not_found() {
    i18n::printf("adb_not_found");
    print_link(ADB_DOWNLOAD_URL);
}

/// OSC 8 超链接（现代终端）；非终端（重定向/管道）降级为纯文本 URL。
fn osc8(url: &str) -> String {
    format!("\x1b]8;;{url}\x1b\\{url}\x1b]8;;\x1b\\")
}

fn print_link(url: &str) {
    if std::io::stdout().is_terminal() {
        println!("{}", osc8(url));
    } else {
        println!("{url}");
    }
}

/// 构建 forward 命令参数（`[-s device] forward tcp:P tcp:P`）。
fn forward_args(port: u16, device: Option<&str>) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(device) = device {
        args.push("-s".to_string());
        args.push(device.to_string());
    }
    args.push("forward".to_string());
    args.push(format!("tcp:{port}"));
    args.push(format!("tcp:{port}"));
    args
}

/// 用给定 adb 路径执行 forward（find_adb 的产物传入）。
/// 返回退出码是否为 0。
pub fn execute_forward_with(adb_path: &str, port: u16, device: Option<&str>) -> bool {
    let mut cmd = Command::new(adb_path);
    cmd.args(forward_args(port, device))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            // Java：IOException → printStackTrace + return false
            eprintln!("{e}");
            return false;
        }
    };
    // 先读 stderr（复刻 Java 读取顺序），再读 stdout
    if let Some(pipe) = child.stderr.take() {
        let mut reader = BufReader::new(pipe);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => eprintln!("{}", line.trim_end_matches(['\n', '\r'])),
                Err(_) => break,
            }
        }
    }
    if let Some(pipe) = child.stdout.take() {
        let mut reader = BufReader::new(pipe);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => println!("adb:{}", line.trim_end_matches(['\n', '\r'])),
                Err(_) => break,
            }
        }
    }
    child.wait().map(|s| s.success()).unwrap_or(false)
}

/// find_adb + execute_forward_with 的组合（adb 模式主路径）。
pub fn execute_forward(port: u16, device: Option<&str>) -> bool {
    let adb_path = find_adb();
    execute_forward_with(&adb_path, port, device)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forward_args_without_device() {
        assert_eq!(
            forward_args(5740, None),
            ["forward", "tcp:5740", "tcp:5740"]
        );
    }

    #[test]
    fn forward_args_with_device() {
        assert_eq!(
            forward_args(5740, Some("dev1")),
            ["-s", "dev1", "forward", "tcp:5740", "tcp:5740"]
        );
    }

    #[test]
    fn osc8_format() {
        assert_eq!(
            osc8("http://x"),
            "\x1b]8;;http://x\x1b\\http://x\x1b]8;;\x1b\\"
        );
    }

    #[test]
    fn local_candidates_per_platform() {
        if cfg!(windows) {
            assert_eq!(local_candidates(), ["./adb.exe", "./adb"]);
        } else {
            assert_eq!(local_candidates(), ["./adb"]);
        }
    }

    #[test]
    fn probe_success_exit_codes() {
        let mut ok = Command::new(if cfg!(windows) { "cmd" } else { "sh" });
        if cfg!(windows) {
            ok.args(["/c", "exit 0"]);
        } else {
            ok.args(["-c", "exit 0"]);
        }
        assert!(probe_success(&mut ok));

        let mut bad = Command::new(if cfg!(windows) { "cmd" } else { "sh" });
        if cfg!(windows) {
            bad.args(["/c", "exit 1"]);
        } else {
            bad.args(["-c", "exit 1"]);
        }
        assert!(!probe_success(&mut bad));

        // 不存在的命令 → false（不 panic）
        let mut missing = Command::new("definitely-not-a-real-command-xyz");
        assert!(!probe_success(&mut missing));
    }

    #[test]
    fn execute_forward_with_missing_binary_returns_false() {
        assert!(!execute_forward_with("definitely-not-a-real-command-xyz", 5740, None));
    }
}