//! 格式化函数（对齐 Utils.java:30-83，规格 §4.9/§4.10）。
//!
//! 怪癖复刻说明：
//! - format_speed 无 GB 档（Utils.formatSpeed 最大到 MB/s）；
//! - 调用方速度 = `traffic / time * 1000`（先整除再乘，Main.java:103/137/139），
//!   该整除怪癖在调用方实现，本模块只接收已算好的 bps；
//! - 小数点：Java 用 `Locale.getDefault()`（zh/en 均为 "."），Rust 统一 "."（可接受偏差，§4.10）。

use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub struct NegativeTimeError;

impl fmt::Display for NegativeTimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 对齐 Java IllegalArgumentException("毫秒数不能为负数")
        write!(f, "毫秒数不能为负数")
    }
}

impl std::error::Error for NegativeTimeError {}

/// 对齐 Utils.formatSpeed：<1024 → `{n}B/s`；<1MB → `{:.2}KB/s`；否则 `{:.2}MB/s`（无 GB 档）。
pub fn format_speed(bps: i64) -> String {
    if bps < 1024 {
        return format!("{}B/s", bps);
    }
    if bps < 1024 * 1024 {
        return format!("{:.2}KB/s", bps as f64 / 1024.0);
    }
    format!("{:.2}MB/s", bps as f64 / (1024.0 * 1024.0))
}

/// 对齐 Utils.formatFileSize：B/KB/MB/GB 四档，`{:.2}`。
pub fn format_file_size(size: i64) -> String {
    if size < 1024 {
        return format!("{}B", size);
    }
    if size < 1024 * 1024 {
        return format!("{:.2}KB", size as f64 / 1024.0);
    }
    if size < 1024 * 1024 * 1024 {
        return format!("{:.2}MB", size as f64 / (1024.0 * 1024.0));
    }
    format!("{:.2}GB", size as f64 / (1024.0 * 1024.0 * 1024.0))
}

/// 对齐 Utils.formatTime：<1000ms → `{n}ms`；<1h → `{MM}:{SS}`；≥1h → `{HH}:{MM}:{SS}`。
/// 负数：Java 抛 IllegalArgumentException；Rust 返回 Err（已声明偏差，§4.10）。
pub fn format_time(ms: i64) -> Result<String, NegativeTimeError> {
    if ms < 0 {
        return Err(NegativeTimeError);
    }
    if ms < 1000 {
        return Ok(format!("{}ms", ms));
    }
    let total_seconds = ms / 1000;
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;
    if hours == 0 {
        Ok(format!("{:02}:{:02}", minutes, seconds))
    } else {
        Ok(format!("{:02}:{:02}:{:02}", hours, minutes, seconds))
    }
}

/// 对齐 Utils.formatDateTime：`yy-MM-dd HH:mm`。
/// PC 端当前未被调用（规格 §4.10：可不移植，保留签名备用）。
/// 偏差说明：无 chrono 依赖，按 UTC 换算；调用方若需本地时区，接线时再补。
#[allow(dead_code)] // 规格 §4.10 保留签名备用；仅单元测试使用
pub fn format_date_time(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let ms_of_day = ms.rem_euclid(86_400_000);
    let hours = ms_of_day / 3_600_000;
    let minutes = (ms_of_day % 3_600_000) / 60_000;
    let (year, month, day) = civil_from_days(days);
    format!("{:02}-{:02}-{:02} {:02}:{:02}", year.rem_euclid(100), month, day, hours, minutes)
}

/// Howard Hinnant civil_from_days 算法（days → (y, m, d)，公历，支持负值）。
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // doe ≥ 0
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    // 算法以 3 月为年首，1/2 月需进位年份
    (y + i64::from(m <= 2), m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speed_b_tier() {
        assert_eq!(format_speed(0), "0B/s");
        assert_eq!(format_speed(512), "512B/s");
        assert_eq!(format_speed(1023), "1023B/s");
    }

    #[test]
    fn speed_kb_tier() {
        assert_eq!(format_speed(1024), "1.00KB/s");
        assert_eq!(format_speed(1536), "1.50KB/s");
        // 档位由输入决定（对齐 Java）：1048575 < 1MB 走 KB 档，四舍五入显示 1024.00
        assert_eq!(format_speed(1024 * 1024 - 1), "1024.00KB/s");
    }

    #[test]
    fn speed_mb_tier_no_gb() {
        assert_eq!(format_speed(1024 * 1024), "1.00MB/s");
        assert_eq!(format_speed(1572864), "1.50MB/s");
        // 无 GB 档：1GB/s 仍显示 MB/s（对齐 Java）
        assert_eq!(format_speed(1024 * 1024 * 1024), "1024.00MB/s");
    }

    #[test]
    fn file_size_tiers() {
        assert_eq!(format_file_size(0), "0B");
        assert_eq!(format_file_size(1023), "1023B");
        assert_eq!(format_file_size(1024), "1.00KB");
        assert_eq!(format_file_size(1024 * 1024), "1.00MB");
        assert_eq!(format_file_size(1024 * 1024 * 1024), "1.00GB");
        assert_eq!(format_file_size(1536), "1.50KB");
    }

    #[test]
    fn time_formats() {
        assert_eq!(format_time(0).unwrap(), "0ms");
        assert_eq!(format_time(999).unwrap(), "999ms");
        assert_eq!(format_time(1000).unwrap(), "00:01");
        assert_eq!(format_time(61_000).unwrap(), "01:01");
        assert_eq!(format_time(3_599_000).unwrap(), "59:59");
        assert_eq!(format_time(3_600_000).unwrap(), "01:00:00");
        assert_eq!(format_time(3_661_000).unwrap(), "01:01:01");
    }

    #[test]
    fn time_negative_is_err() {
        assert_eq!(format_time(-1), Err(NegativeTimeError));
        assert_eq!(format_time(-1).unwrap_err().to_string(), "毫秒数不能为负数");
    }

    #[test]
    fn date_time_epoch_and_known() {
        assert_eq!(format_date_time(0), "70-01-01 00:00");
        // 2024-07-01 00:00:00 UTC
        assert_eq!(format_date_time(1_719_792_000_000), "24-07-01 00:00");
        // 1969-12-31 23:59:59 UTC
        assert_eq!(format_date_time(-1), "69-12-31 23:59");
    }
}