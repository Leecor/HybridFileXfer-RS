//! cli 模块（规格 §4.2）——逐条复刻 `Main.parseArguments`（Main.java:208-257）
//! 与主流程判定（Main.java:149-192）。手写解析器，不用 clap。
//!
//! 复刻要点：
//! - 不以 `-` 开头的参数静默忽略（位置参数被跳过，不报错）；
//! - 含 `=`：首个 `=` 为分隔符；`eqPos == len-1`（等号在末尾）时 value 为 null；
//! - 不含 `=`：下一参数存在且不以 `-` 开头 → 取其为 value 并跳过；否则 value 为 null；
//! - 别名：`--connect→-c`、`--switch-device→-s`、`--dir→-d`、`--help→-h`、`--version→-v`；
//! - 未知 key → `unknown_option`(key) + `see_help` + exit(1)；
//!   注：Java 的 `invalid_argument` 分支不可达（死代码，该判断总在 `startsWith("-")`
//!   块内，Main.java:245-252），键保留但不实现分支；
//! - 主流程判定：`-v` → 版本；`-h` 或参数表为空 → 帮助；`-c` 缺失/空串 → 错误；
//!   `-c == "adb"` → adb 模式；否则直连地址。

use std::collections::HashMap;

use crate::i18n;

/// 参数表：key 为短选项（`-c`/`-s`/`-d`/`-h`/`-v`），value 可为 null
/// （对应 Java `Map<String, String>` 的 null 值）。
pub type ArgMap = HashMap<String, Option<String>>;

#[derive(Debug)]
pub enum ParseResult {
    Args(ArgMap),
    /// 未知选项 key（调用方负责打印与 exit）
    UnknownOption(String),
}

/// 纯解析（不打印、不退出），便于单元测试。
pub fn parse_args(args: &[String]) -> ParseResult {
    let mut map: ArgMap = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        i += 1;

        if !arg.starts_with('-') {
            continue; // 位置参数静默忽略
        }

        let mut value: Option<String> = None;
        let mut key: &str = arg.as_str();

        if let Some(eq_pos) = arg.find('=') {
            if eq_pos < arg.len() - 1 {
                value = Some(arg[eq_pos + 1..].to_string());
            }
            // else: eqPos == len-1，value 保持 null
            key = &arg[..eq_pos];
        } else if i < args.len() && !args[i].starts_with('-') {
            value = Some(args[i].clone());
            i += 1; // 跳过下一参数（复刻 Java 的 i++）
        }

        // 长参数 → 短参数
        match key {
            "--connect" => key = "-c",
            "--switch-device" => key = "-s",
            "--dir" => key = "-d",
            "--help" => key = "-h",
            "--version" => key = "-v",
            "-c" | "-s" | "-d" | "-h" | "-v" => {}
            _ => return ParseResult::UnknownOption(key.to_string()),
        }
        map.insert(key.to_string(), value);
    }
    ParseResult::Args(map)
}

/// 解析并复刻 Java 的打印 + exit(1) 行为。
pub fn parse_args_or_exit(args: &[String]) -> ArgMap {
    match parse_args(args) {
        ParseResult::Args(map) => map,
        ParseResult::UnknownOption(key) => {
            i18n::printf_fmt("unknown_option", &[key.as_str()]);
            i18n::printf("see_help");
            std::process::exit(1);
        }
    }
}

/// 主流程判定（Main.java:149-181 的分支，不含副作用）。
#[derive(Debug)]
pub enum MainFlow {
    /// `-v` 存在 → 打印 version，退出码 0
    Version,
    /// `-h` 存在或参数表为空 → 打印 help_pages，退出码 0
    Help,
    /// `-c` 缺失或空串 → stderr control_chanel_null + stdout see_help，退出码 0
    MissingConnect,
    /// `-c == "adb"` → adb 模式
    Adb,
    /// 其余 → 服务器地址 = `-c` 值
    Direct(String),
}

pub fn decide(map: &ArgMap) -> MainFlow {
    if map.contains_key("-v") {
        return MainFlow::Version;
    }
    if map.contains_key("-h") || map.is_empty() {
        return MainFlow::Help;
    }
    // Java：connect = paramMap.get("-c")；null（键缺失或值为 null）或空串 → 报错
    let connect = map.get("-c").and_then(Option::as_ref);
    match connect {
        None => MainFlow::MissingConnect,
        Some(c) if c.is_empty() => MainFlow::MissingConnect,
        Some(c) if c == "adb" => MainFlow::Adb,
        Some(c) => MainFlow::Direct(c.clone()),
    }
}

/// `-d` 缺省（键缺失或值为 null）→ `"/"`；空串 `""` 不触发默认（忠实 Java）。
pub fn home_dir(map: &ArgMap) -> String {
    map.get("-d")
        .cloned()
        .flatten()
        .unwrap_or_else(|| "/".to_string())
}

/// `-s` 设备 ID（可空）。
pub fn device(map: &ArgMap) -> Option<String> {
    map.get("-s").cloned().flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn ok(list: &[&str]) -> ArgMap {
        match parse_args(&args(list)) {
            ParseResult::Args(map) => map,
            ParseResult::UnknownOption(k) => panic!("unexpected unknown option {k}"),
        }
    }

    #[test]
    fn value_from_next_arg() {
        let map = ok(&["-c", "192.168.1.114", "-d", "C:\\pics"]);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("192.168.1.114"));
        assert_eq!(map.get("-d").unwrap().as_deref(), Some("C:\\pics"));
    }

    #[test]
    fn next_arg_starting_with_dash_is_not_consumed() {
        // ["-c","-s","-s","dev1"]："-c" 后是 "-s"（以 - 开头）→ 不取；
        // 第二个 "-s" 后是 "dev1" → 取为值并跳过
        let map = ok(&["-c", "-s", "-s", "dev1"]);
        assert_eq!(map.get("-c").unwrap(), &None);
        assert_eq!(map.get("-s").unwrap().as_deref(), Some("dev1"));
    }

    #[test]
    fn equals_form() {
        let map = ok(&["--connect=adb", "--dir=C:\\x"]);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("adb"));
        assert_eq!(map.get("-d").unwrap().as_deref(), Some("C:\\x"));
    }

    #[test]
    fn equals_at_end_yields_null_value() {
        let map = ok(&["-c="]);
        assert_eq!(map.get("-c").unwrap(), &None);
    }

    #[test]
    fn first_equals_is_separator() {
        let map = ok(&["-c=a=b"]);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("a=b"));
    }

    #[test]
    fn trailing_option_without_value_is_null() {
        let map = ok(&["-c", "host"]);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("host"));
        let map2 = ok(&["-h", "-v"]);
        assert_eq!(map2.get("-h").unwrap(), &None);
        assert_eq!(map2.get("-v").unwrap(), &None);
    }

    #[test]
    fn positional_args_ignored() {
        let map = ok(&["foo", "-c", "adb", "bar"]);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("adb"));
    }

    #[test]
    fn unknown_option_detected() {
        match parse_args(&args(&["-x", "1"])) {
            ParseResult::UnknownOption(k) => assert_eq!(k, "-x"),
            other => panic!("expected unknown, got {other:?}"),
        }
        match parse_args(&args(&["--foo=bar"])) {
            ParseResult::UnknownOption(k) => assert_eq!(k, "--foo"),
            other => panic!("expected unknown, got {other:?}"),
        }
        // "--" 也按未知选项处理（忠实 Java：key="--" 落入 default 分支）
        match parse_args(&args(&["--"])) {
            ParseResult::UnknownOption(k) => assert_eq!(k, "--"),
            other => panic!("expected unknown, got {other:?}"),
        }
    }

    #[test]
    fn all_aliases_map() {
        let map = ok(&[
            "--connect", "host",
            "--switch-device", "dev",
            "--dir", "D:\\t",
            "--help",
            "--version",
        ]);
        assert_eq!(map.get("-c").unwrap().as_deref(), Some("host"));
        assert_eq!(map.get("-s").unwrap().as_deref(), Some("dev"));
        assert_eq!(map.get("-d").unwrap().as_deref(), Some("D:\\t"));
        assert!(map.contains_key("-h"));
        assert!(map.contains_key("-v"));
    }

    #[test]
    fn decide_priority() {
        // -v 优先于 -h 与 -c
        let map = ok(&["-v", "-h", "-c", "adb"]);
        assert!(matches!(decide(&map), MainFlow::Version));
        // -h 优先于 -c
        let map = ok(&["-h", "-c", "adb"]);
        assert!(matches!(decide(&map), MainFlow::Help));
        // 空参数表 → Help（含全为位置参数的情形）
        let map = ok(&["foo"]);
        assert!(map.is_empty());
        assert!(matches!(decide(&map), MainFlow::Help));
        // -c 缺失 → MissingConnect
        let map = ok(&["-d", "C:\\x"]);
        assert!(matches!(decide(&map), MainFlow::MissingConnect));
        // -c 空串 → MissingConnect
        let map = ok(&["-c", ""]);
        assert!(matches!(decide(&map), MainFlow::MissingConnect));
        // -c 无值（null）→ MissingConnect
        let map = ok(&["-c"]);
        assert!(matches!(decide(&map), MainFlow::MissingConnect));
        // adb
        let map = ok(&["-c", "adb"]);
        assert!(matches!(decide(&map), MainFlow::Adb));
        // 直连
        match decide(&ok(&["-c", "192.168.1.114"])) {
            MainFlow::Direct(addr) => assert_eq!(addr, "192.168.1.114"),
            other => panic!("expected Direct, got {other:?}"),
        }
    }

    #[test]
    fn home_dir_defaults_only_on_null() {
        // 键缺失 → "/"
        assert_eq!(home_dir(&ok(&["-c", "adb"])), "/");
        // 值为 null（等号在末尾）→ "/"
        assert_eq!(home_dir(&ok(&["-c", "adb", "-d="])), "/");
        // 空串不触发默认（忠实 Java：仅 null 触发）
        assert_eq!(home_dir(&ok(&["-c", "adb", "-d", ""])), "");
        // 正常值
        assert_eq!(home_dir(&ok(&["-c", "adb", "-d", "C:\\pics"])), "C:\\pics");
    }

    #[test]
    fn device_optional() {
        assert_eq!(device(&ok(&["-c", "adb"])), None);
        assert_eq!(device(&ok(&["-c", "adb", "-s", "dev1"])).as_deref(), Some("dev1"));
        assert_eq!(device(&ok(&["-c", "adb", "-s="])).as_deref(), None);
    }
}