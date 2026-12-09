//! Log lines as Go's standard `log` package writes them: `YYYY/MM/DD HH:MM:SS message` on stderr.

use std::io::Write;

/// The local-time prefix Go's `log.LstdFlags` writes.
pub fn prefix() -> String {
    let now = time::OffsetDateTime::now_local().unwrap_or_else(|_| time::OffsetDateTime::now_utc());
    let fmt = time::macros::format_description!("[year]/[month]/[day] [hour]:[minute]:[second]");
    now.format(&fmt).unwrap_or_default()
}

/// Writes one log line.
pub fn line(msg: &str) {
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{} {}", prefix(), msg.trim_end_matches('\n'));
}

/// `log.Printf`.
#[macro_export]
macro_rules! logf {
    ($($arg:tt)*) => { $crate::logx::line(&format!($($arg)*)) };
}
