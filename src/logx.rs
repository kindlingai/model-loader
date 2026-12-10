//! Timestamped log lines written to stderr: `YYYY/MM/DD HH:MM:SS message`.

use std::io::Write;

/// Local-time timestamp prefix (`YYYY/MM/DD HH:MM:SS`).
pub fn prefix() -> String {
    let now = time::OffsetDateTime::now_local().unwrap_or_else(|_| time::OffsetDateTime::now_utc());
    let fmt = time::macros::format_description!("[year]/[month]/[day] [hour]:[minute]:[second]");
    now.format(&fmt).unwrap_or_default()
}

/// Writes one timestamped log line to stderr.
pub fn line(msg: &str) {
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{} {}", prefix(), msg.trim_end_matches('\n'));
}

/// Formats and writes one timestamped log line to stderr.
#[macro_export]
macro_rules! logf {
    ($($arg:tt)*) => { $crate::logx::line(&format!($($arg)*)) };
}
