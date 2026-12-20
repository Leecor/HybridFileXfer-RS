//! console 模块（规格 §4.5）：程序启动时设置控制台编码 UTF-8。
//!
//! Windows：`SetConsoleOutputCP(65001)` + `SetConsoleCP(65001)`
//! （替代 start.c 的 `SetConsoleOutputCP(CP_UTF8)`）；
//! Linux/macOS：默认 UTF-8，无需处理。

/// 设置控制台输入/输出编码为 UTF-8（65001）。
/// 成功（或非 Windows 平台）返回 true。
pub fn init_console() -> bool {
    init_console_inner()
}

#[cfg(windows)]
fn init_console_inner() -> bool {
    use windows_sys::Win32::System::Console::{SetConsoleCP, SetConsoleOutputCP};
    const CP_UTF8: u32 = 65001;
    unsafe {
        let output_ok = SetConsoleOutputCP(CP_UTF8);
        let input_ok = SetConsoleCP(CP_UTF8);
        output_ok != 0 && input_ok != 0
    }
}

#[cfg(not(windows))]
fn init_console_inner() -> bool {
    true
}

#[cfg(test)]
mod tests {
    #[test]
    fn init_sets_utf8_when_console_available() {
        let ok = super::init_console();
        #[cfg(windows)]
        {
            // 无控制台的环境（部分 CI）Set 会失败，只要不 panic 即可
            if ok {
                use windows_sys::Win32::System::Console::GetConsoleOutputCP;
                unsafe {
                    assert_eq!(GetConsoleOutputCP(), 65001);
                }
            }
        }
    }
}