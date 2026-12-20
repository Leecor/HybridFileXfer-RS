//! main.rs — 程序入口（Main.java 等价；规格 §4.11）。
//!
//! 流程：控制台 UTF-8 → 参数解析（未知选项 exit 1）→ 主流程判定（cli::decide）：
//! -v → 版本；-h/空参 → 帮助；-c 缺失/空 → stderr 提示 + see_help；
//! -c == "adb" → adb forward 5740（失败静默返回）→ 127.0.0.1；其余 → 直连。
//! 连接成功 → start 命令循环。所有正常路径退出码 0。
//!
//! 已声明偏差：
//! 1. connect/start 返回 Err 时打印到 stderr 并退出码 0；Java `main throws
//!    Exception` 异常上抛（JVM 打印堆栈，退出码非 0）。规格 §4.11 规定退出码 0。
//! 2. on_connect_transfer_failed 的异常信息为 io::Error 的 Display（仅消息）；
//!    Java e.toString() 含类名前缀（如 "java.io.IOException: ..."）。
//! 3. on_complete 的 time == 0 → 速度 "∞"；Java 此处无守卫 → ArithmeticException
//!    上抛（规格 §5 第 7 条允许 "∞"）。on_channel_complete 的 "∞" 守卫与 Java 一致。
//! 4. on_oom 的 32 位警告判断：Java `osArch != null && !osArch.contains("64")`；
//!    Rust `std::env::consts::ARCH` 恒非空 → 仅 contains 判断。

mod adb;
mod cli;
mod codec;
mod console;
mod engine;
mod format;
mod i18n;
mod platform;
mod protocol;

use std::io;
use std::net::IpAddr;
use std::sync::Arc;

use crate::engine::TrafficInfo;
use crate::engine::{
    TransferFileCallback, ERROR_TYPE_EXCEPTION, ERROR_TYPE_INTERRUPT, ERROR_TYPE_READ_ERROR,
    ERROR_TYPE_WRITE_ERROR,
};
use crate::platform::files::LocalFs;
use crate::protocol::{ClientCallBack, ConnectServerCallback, HFXClient};

fn main() {
    console::init_console();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let map = cli::parse_args_or_exit(&args);

    match cli::decide(&map) {
        cli::MainFlow::Version => i18n::printf("version"),
        cli::MainFlow::Help => i18n::printf("help_pages"),
        cli::MainFlow::MissingConnect => {
            if let Some(msg) = i18n::get("control_chanel_null") {
                eprintln!("{msg}");
            }
            i18n::printf("see_help");
        }
        cli::MainFlow::Adb => {
            // Java：forward 失败 → 静默返回（退出码 0）。
            if adb::execute_forward(5740, cli::device(&map).as_deref()) {
                i18n::printf("adb_forward_succeed");
                run_client("127.0.0.1", &map);
            }
        }
        cli::MainFlow::Direct(addr) => run_client(&addr, &map),
    }
}

/// 连接并进入命令循环（Main.java:183-188）。
fn run_client(address: &str, map: &cli::ArgMap) {
    let mut client = HFXClient::new(address, 5740, cli::home_dir(map));
    match client.connect(&ConsoleConnectCallback, &LocalFs) {
        // 偏差 1：见模块头。
        Err(e) => eprintln!("{e}"),
        Ok(false) => {}
        Ok(true) => {
            let callback: Arc<dyn ClientCallBack + Send + Sync> = Arc::new(ConsoleClientCallback);
            if let Err(e) = client.start(&LocalFs, LocalFs, LocalFs, callback) {
                eprintln!("{e}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 连接阶段回调（Main.java:28-67 等价）
// ---------------------------------------------------------------------------

struct ConsoleConnectCallback;

impl ConnectServerCallback for ConsoleConnectCallback {
    fn on_connecting_control_channel(&self, address: &str, _port: i32) {
        i18n::printf_fmt("connecting_control_channel", &[address]);
    }

    fn on_version_mismatch(&self, local: i32, remote: i32) {
        i18n::printf_fmt("version_mismatch", &[&local.to_string(), &remote.to_string()]);
    }

    fn on_connect_control_failed(&self) {
        i18n::printf("connect_control_failed");
    }

    fn on_connecting_transfer_channel(&self, name: &str, address: IpAddr, bind_address: Option<IpAddr>) {
        let bind = bind_address
            .map(|a| a.to_string())
            .unwrap_or_else(|| "null".to_string());
        i18n::printf_fmt("connecting_transfer_channel", &[name, &address.to_string(), &bind]);
    }

    fn on_connect_transfer_failed(&self, name: &str, address: IpAddr, error: &io::Error) {
        // 偏差 2：io::Error Display 仅消息（无 Java 类名前缀）。
        i18n::printf_fmt("connect_transfer_failed", &[name, &address.to_string(), &error.to_string()]);
    }

    fn on_oom(&self, created_buffers: i32, required_buffers: i32, max_memory_mb: i64, os_arch: &str) {
        i18n::printf_fmt(
            "out_of_memory",
            &[
                &created_buffers.to_string(),
                &required_buffers.to_string(),
                &max_memory_mb.to_string(),
            ],
        );
        // 偏差 4：os_arch 恒非空。
        if !os_arch.contains("64") {
            i18n::printf("java_32bit_warning");
        }
    }

    fn on_remote_oom(&self) {
        i18n::printf("remote_out_of_memory");
    }

    fn on_connect_success(&self, _channel_names: &[String]) {
        // Java 忽略 channelNames，忠实复刻。
        i18n::printf("connect_success");
    }
}

// ---------------------------------------------------------------------------
// 传输阶段回调（Main.java:70-147 等价）
// ---------------------------------------------------------------------------

struct ConsoleClientCallback;

impl TransferFileCallback for ConsoleClientCallback {
    fn on_file_uploading(&self, _i_name: &str, _path: &str, _target_size: i64, _total_size: i64) {}

    fn on_file_downloading(&self, _i_name: &str, _path: &str, _target_size: i64, _total_size: i64) {}

    fn on_speed_info(&self, _traffic_info_list: &[TrafficInfo]) {}

    fn on_channel_complete(&self, i_name: &str, traffic: i64, time: i64) {
        let speed = if time == 0 {
            "∞".to_string()
        } else {
            format::format_speed(traffic / time * 1000)
        };
        i18n::printf_fmt("channel_complete", &[i_name, &speed]);
    }

    fn on_channel_error(&self, i_name: &str, error_type: i32, message: Option<&str>) {
        match error_type {
            ERROR_TYPE_EXCEPTION => {
                i18n::printf_fmt("channel_error_exception", &[i_name, message.unwrap_or("")]);
            }
            ERROR_TYPE_INTERRUPT => i18n::printf_fmt("channel_error_interrupt", &[i_name]),
            ERROR_TYPE_READ_ERROR => i18n::printf_fmt("channel_error_read", &[i_name]),
            ERROR_TYPE_WRITE_ERROR => i18n::printf_fmt("channel_error_write", &[i_name]),
            _ => {}
        }
    }

    fn on_read_file_error(&self, message: &str) {
        i18n::printf_fmt("file_read_error", &[message]);
    }

    fn on_write_file_error(&self, message: &str) {
        i18n::printf_fmt("file_write_error", &[message]);
    }

    fn on_complete(&self, is_upload: bool, traffic: i64, time: i64) {
        // 偏差 3：time == 0 → "∞"（Java ArithmeticException 上抛）。
        let speed = if time == 0 {
            "∞".to_string()
        } else {
            format::format_speed(traffic / time * 1000)
        };
        let duration = format::format_time(time).unwrap_or_default();
        let size = format::format_file_size(traffic);
        let key = if is_upload { "upload_complete" } else { "download_complete" };
        i18n::printf_fmt(key, &[&speed, &duration, &size]);
    }

    fn on_incomplete(&self) {
        i18n::printf("transfer_failed");
    }
}

impl ClientCallBack for ConsoleClientCallback {
    fn on_receiving(&self) {
        i18n::printf("receiving_files");
    }

    fn on_sending(&self) {
        i18n::printf("sending_files");
    }

    fn on_exit(&self) {
        i18n::printf("client_exit");
    }
}
