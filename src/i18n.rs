//! i18n 模块（规格 §4.3）。
//!
//! 复刻 Java `Strings.java`（ResourceBundle + String.format）：
//! - 5 份语言文件内嵌（include_str!，UTF-8，无 BOM，CRLF 与原仓库一致）；
//! - properties 解析复刻 `java.util.Properties.load0` 的语义子集：
//!   行尾 `\` 续行（help_pages 使用）、`\n` `\t` `\r` `\\` `\uXXXX` 转义、
//!   未知转义 `\x`→`x`、`#`/`!` 注释、空值合法、值去除前导空白；
//! - 占位符 `%s`/`%d` → 迷你 format（`{}` 按序填充；参数多于占位符忽略，
//!   少于占位符时保留 `{}` 原样——Java 会抛 MissingFormatArgumentException，
//!   此为声明偏差）；
//! - 语言选择：环境变量 `LC_ALL` > `LANGUAGE`（冒号分隔列表取首个）> `LANG`，
//!   匹配 zh_TW/zh-Hant→zh_TW、zh→zh_CN、ja→ja、ko→ko、其余→en；都缺失→en
//!   （Java 用 Locale.getDefault()，Rust 无标准库等价物，规格 §4.3）。

use std::collections::BTreeMap;
use std::sync::OnceLock;

/// 键清单：原 29 键 + 新增 `adb_not_found`（规格 §4.4.2，共 30 键）。
#[allow(dead_code)] // 仅单元测试使用（语言文件完整性校验）；运行时按键名直接查询
pub const KEYS: &[&str] = &[
    "adb_forward_succeed",
    "connecting_control_channel",
    "version_mismatch",
    "connect_control_failed",
    "connecting_transfer_channel",
    "connect_transfer_failed",
    "out_of_memory",
    "java_32bit_warning",
    "remote_out_of_memory",
    "connect_success",
    "receiving_files",
    "sending_files",
    "client_exit",
    "channel_complete",
    "channel_error_exception",
    "channel_error_interrupt",
    "channel_error_read",
    "channel_error_write",
    "file_read_error",
    "file_write_error",
    "upload_complete",
    "download_complete",
    "transfer_failed",
    "control_chanel_null",
    "unknown_option",
    "invalid_argument",
    "see_help",
    "version",
    "help_pages",
    "adb_not_found",
];

// ---------------------------------------------------------------------------
// 语言选择
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Locale {
    ZhCn,
    ZhTw,
    En,
    Ja,
    Ko,
}

impl Locale {
    /// 按 LC_ALL > LANGUAGE > LANG 选择；取第一个非空变量并映射。
    pub fn from_envs(lc_all: Option<&str>, language: Option<&str>, lang: Option<&str>) -> Locale {
        for value in [lc_all, language, lang] {
            let Some(value) = value.map(str::trim) else {
                continue;
            };
            if value.is_empty() {
                continue;
            }
            return Locale::from_tag(first_tag(value));
        }
        Locale::En
    }

    fn from_tag(tag: &str) -> Locale {
        let t = tag.to_ascii_lowercase().replace('_', "-");
        if t.starts_with("zh") {
            if t.contains("tw") || t.contains("hant") {
                Locale::ZhTw
            } else {
                Locale::ZhCn
            }
        } else if t.starts_with("ja") {
            Locale::Ja
        } else if t.starts_with("ko") {
            Locale::Ko
        } else {
            Locale::En
        }
    }
}

/// LANGUAGE 可能是冒号分隔列表（如 `zh_CN:en`）；并剥去编码后缀与 @修饰符。
fn first_tag(value: &str) -> &str {
    let first = value.split(':').next().unwrap_or(value);
    let without_encoding = first.split('.').next().unwrap_or(first);
    without_encoding
        .split('@')
        .next()
        .unwrap_or(without_encoding)
}

const ZH_CN: &str = include_str!("lang/messages_zh_CN.properties");
const ZH_TW: &str = include_str!("lang/messages_zh_TW.properties");
const EN: &str = include_str!("lang/messages_en.properties");
const JA: &str = include_str!("lang/messages_ja.properties");
const KO: &str = include_str!("lang/messages_ko.properties");

pub fn bundle_text(locale: Locale) -> &'static str {
    match locale {
        Locale::ZhCn => ZH_CN,
        Locale::ZhTw => ZH_TW,
        Locale::En => EN,
        Locale::Ja => JA,
        Locale::Ko => KO,
    }
}

// ---------------------------------------------------------------------------
// properties 解析（java.util.Properties.load0 语义子集）
// ---------------------------------------------------------------------------

pub fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    // 第一步：拼装逻辑行（行尾 `\` 续行；注释/空行仅在逻辑行开头判定）。
    let mut logical: Vec<String> = Vec::new();
    let mut current: Option<String> = None;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(buf) = current.as_mut() {
            // 续行：拼入当前逻辑行（跳过前导空白）
            buf.push_str(trimmed);
            if ends_with_unescaped_slash(buf) {
                buf.pop(); // 去掉续行反斜杠
            } else {
                logical.push(buf.clone());
                current = None;
            }
            continue;
        }
        // 逻辑行开头：空行与 `#`/`!` 注释跳过
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
            continue;
        }
        let mut buf = trimmed.to_string();
        if ends_with_unescaped_slash(&buf) {
            buf.pop();
            current = Some(buf);
        } else {
            logical.push(buf);
        }
    }
    if let Some(buf) = current {
        logical.push(buf); // 文件以续行结尾
    }
    // 第二步：切分键值并反转义（键去首尾空白，值去前导空白）。
    for line in logical {
        let (raw_key, raw_value) = split_key_value(&line);
        map.insert(unescape(raw_key.trim()), unescape(raw_value.trim_start()));
    }
    map
}

/// 行尾是否存在未转义的反斜杠（末尾连续 `\` 计数为奇数）。
fn ends_with_unescaped_slash(s: &str) -> bool {
    let bytes = s.as_bytes();
    let mut count = 0;
    while count < bytes.len() && bytes[bytes.len() - 1 - count] == b'\\' {
        count += 1;
    }
    count % 2 == 1
}

/// 第一个未转义的 `=` 为键值分隔符；无分隔符则整行为键、值为空。
fn split_key_value(line: &str) -> (&str, &str) {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2; // 跳过被转义的字符（按字节安全跳过）
            continue;
        }
        if bytes[i] == b'=' {
            return (&line[..i], &line[i + 1..]);
        }
        i += 1;
    }
    (line, "")
}

/// `\n`→换行、`\t`→制表、`\r`→回车、`\\`→反斜杠、`\uXXXX`→字符、其余 `\x`→x。
fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            None => {}
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                if let Ok(cp) = u32::from_str_radix(&hex, 16)
                    && let Some(ch) = char::from_u32(cp)
                {
                    out.push(ch);
                }
            }
            Some(other) => out.push(other),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 文案查询与格式化输出
// ---------------------------------------------------------------------------

pub struct Strings {
    map: BTreeMap<String, String>,
}

impl Strings {
    pub fn for_locale(locale: Locale) -> Self {
        Self {
            map: parse_properties(bundle_text(locale)),
        }
    }

    /// 对应 Java `Strings.get(key)`：返回原始文案（不格式化）。
    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(String::as_str)
    }

    /// 对应 Java `Strings.get(key, args)`：`%s`/`%d` 按序替换。
    pub fn get_fmt(&self, key: &str, args: &[&str]) -> Option<String> {
        self.get(key).map(|m| fill(&placeholders(m), args))
    }

    /// 对应 Java `Strings.printf(key)`：打印到 stdout。
    pub fn printf(&self, key: &str) {
        match self.get(key) {
            Some(m) => println!("{m}"),
            None => eprintln!("i18n: missing key '{key}'"),
        }
    }

    /// 对应 Java `Strings.printf(key, args)`：格式化后打印到 stdout。
    pub fn printf_fmt(&self, key: &str, args: &[&str]) {
        match self.get_fmt(key, args) {
            Some(m) => println!("{m}"),
            None => eprintln!("i18n: missing key '{key}'"),
        }
    }
}

fn placeholders(message: &str) -> String {
    message.replace("%s", "{}").replace("%d", "{}")
}

/// 迷你 format：`{}` 按序取参数；`{{`/`}}` 为字面 `{`/`}`；
/// 参数少于占位符时保留 `{}` 原样（Java 抛异常，声明偏差）；多余参数忽略。
fn fill(template: &str, args: &[&str]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut next_arg = 0;
    let mut chars = template.char_indices().peekable();
    while let Some((_, c)) = chars.next() {
        match c {
            '{' => match chars.peek().map(|&(_, c)| c) {
                Some('{') => {
                    chars.next();
                    out.push('{');
                }
                Some('}') => {
                    chars.next();
                    if next_arg < args.len() {
                        out.push_str(args[next_arg]);
                        next_arg += 1;
                    } else {
                        out.push_str("{}");
                    }
                }
                _ => out.push('{'),
            },
            '}' => {
                if chars.peek().map(|&(_, c)| c) == Some('}') {
                    chars.next();
                    out.push('}');
                } else {
                    out.push('}');
                }
            }
            _ => out.push(c),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 全局实例（环境变量在进程内取一次）
// ---------------------------------------------------------------------------

static CURRENT: OnceLock<Strings> = OnceLock::new();

pub fn current() -> &'static Strings {
    CURRENT.get_or_init(|| {
        let lc_all = std::env::var("LC_ALL").ok();
        let language = std::env::var("LANGUAGE").ok();
        let lang = std::env::var("LANG").ok();
        Strings::for_locale(Locale::from_envs(
            lc_all.as_deref(),
            language.as_deref(),
            lang.as_deref(),
        ))
    })
}

/// 便捷入口（对应 Java `Strings.printf` 静态调用）。
pub fn printf(key: &str) {
    current().printf(key);
}

pub fn printf_fmt(key: &str, args: &[&str]) {
    current().printf_fmt(key, args);
}

pub fn get(key: &str) -> Option<String> {
    current().get(key).map(str::to_string)
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_basic_comments_and_empty_values() {
        let map = parse_properties("a=1\nb=2\n# comment\n! comment2\nempty=\n");
        assert_eq!(map.get("a").map(String::as_str), Some("1"));
        assert_eq!(map.get("b").map(String::as_str), Some("2"));
        assert_eq!(map.get("empty").map(String::as_str), Some(""));
        assert!(!map.contains_key("comment"));
        assert_eq!(map.len(), 3);
    }

    #[test]
    fn parse_continuation_and_escapes() {
        // 物理行：help=A\n\  +  "  \tB"  →  逻辑行拼装后反转义
        let map = parse_properties("help=A\\n\\\n  \\tB\n");
        assert_eq!(map.get("help").map(String::as_str), Some("A\n\tB"));
    }

    #[test]
    fn parse_unknown_escape_and_unicode() {
        // 属性文本：k=a\tb\tc\\d\u0041\z
        let map = parse_properties("k=a\\tb\\tc\\\\d\\u0041\\z\n");
        assert_eq!(map.get("k").map(String::as_str), Some("a\tb\tc\\dAz"));
    }

    #[test]
    fn locale_tag_mapping() {
        assert_eq!(Locale::from_envs(Some("zh_TW.UTF-8"), None, None), Locale::ZhTw);
        assert_eq!(Locale::from_envs(Some("zh-Hant"), None, None), Locale::ZhTw);
        assert_eq!(Locale::from_envs(Some("zh_CN"), None, None), Locale::ZhCn);
        assert_eq!(Locale::from_envs(Some("zh"), None, None), Locale::ZhCn);
        assert_eq!(Locale::from_envs(Some("ja_JP"), None, None), Locale::Ja);
        assert_eq!(Locale::from_envs(Some("ko_KR"), None, None), Locale::Ko);
        assert_eq!(Locale::from_envs(Some("C"), None, None), Locale::En);
        assert_eq!(Locale::from_envs(None, None, None), Locale::En);
        // LANGUAGE 冒号列表取首个；优先级 LC_ALL > LANGUAGE > LANG
        assert_eq!(Locale::from_envs(None, Some("zh_TW:en"), None), Locale::ZhTw);
        assert_eq!(
            Locale::from_envs(Some("ko_KR"), Some("ja_JP"), Some("zh_CN")),
            Locale::Ko
        );
        assert_eq!(Locale::from_envs(Some(""), Some("ja_JP"), None), Locale::Ja);
        assert_eq!(Locale::from_envs(Some("en_US@euro"), None, None), Locale::En);
    }

    #[test]
    fn placeholders_fill_in_order() {
        let s = Strings::for_locale(Locale::En);
        assert_eq!(s.get_fmt("connecting_control_channel", &["eth0"]).as_deref(), Some("Connecting to control channel: eth0"));
        assert_eq!(
            s.get_fmt("version_mismatch", &["3", "4"]).as_deref(),
            Some("Protocol version mismatch. Your version: 3, Remote version: 4")
        );
    }

    #[test]
    fn fill_extra_args_ignored_missing_left_as_is() {
        assert_eq!(fill("a={} b={}", &["X"]), "a=X b={}");
        assert_eq!(fill("a={}", &["X", "Y"]), "a=X");
        // 字面花括号转义
        assert_eq!(fill("{{lit}}", &[]), "{lit}");
    }

    #[test]
    fn all_bundles_have_all_keys() {
        for locale in [Locale::ZhCn, Locale::ZhTw, Locale::En, Locale::Ja, Locale::Ko] {
            let map = parse_properties(bundle_text(locale));
            for key in KEYS {
                assert!(
                    map.contains_key(*key),
                    "{locale:?} missing key {key}"
                );
            }
            assert_eq!(map.len(), KEYS.len(), "{locale:?} has extra keys");
        }
    }

    #[test]
    fn zh_cn_verbatim_spot_checks() {
        let s = Strings::for_locale(Locale::ZhCn);
        // 规格要求逐字保留（含 "USB_ADB : " 的空格）；程序名统一为 "HybridFileXfer-RS"
        assert_eq!(s.get("adb_forward_succeed"), Some("USB_ADB : 5740 端口转发成功！"));
        assert!(s.get("version").unwrap().contains("HybridFileXfer-RS"));
        let help = s.get("help_pages").unwrap();
        assert!(help.starts_with("Usage: HybridFileXfer-RS [OPTION]...\n\t"));
        assert!(help.contains("使用多 I/O 通道"));
        assert!(help.contains("C:\\Users\\Downloads"));
    }
}