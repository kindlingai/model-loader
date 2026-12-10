//! Logging where a root's pull-through transfers spend their time. Port of
//! `pullstats.go`.

use std::time::Duration;

use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use super::Daemon;
use crate::logf;
use crate::transfer::StatsSnapshot;

/// How often a root logs where its origin transfers spent their time, when
/// it made any.
pub(super) const PULL_STATS_EVERY: Duration = Duration::from_secs(60);

impl Daemon {
    /// Logs, every period until `cancel` ends, what the pull-through
    /// transfers did in it: how many, how fast, and per transfer how long
    /// each stage took (kindlingai/model-loader#49). A stage much slower
    /// than read is what holds the slots.
    pub(super) async fn log_pull_stats(&self, cancel: CancellationToken, period: Duration) {
        let mut t = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        t.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = t.tick() => {}
            }
            let s = self.pull_stats.take();
            if s.transfers > 0 {
                let mut line = format_pull_stats(&s, period);
                if let Some(c) = self.origin_rate.as_ref().map(|r| r.bytes_per_second())
                    && c > 0
                {
                    line += &format!("; origin cap {:.1} MiB/s", c as f64 / f64::from(1 << 20));
                }
                logf!("{}", line);
            }
        }
    }
}

pub(super) fn format_pull_stats(s: &StatsSnapshot, period: Duration) -> String {
    let per = |v: Duration| {
        let n = u32::try_from(s.transfers.max(1)).unwrap_or(u32::MAX);
        go_duration(round_ms(v / n))
    };
    let mib = s.bytes as f64 / f64::from(1 << 20);
    format!(
        "model-loader: pull-through, last {}: {} transfers, {:.0} MiB, {:.1} MiB/s; per transfer: wait {}, read {}, write {}, hash {}, sync {}, save {}",
        go_duration(period),
        s.transfers,
        mib,
        mib / period.as_secs_f64(),
        per(s.wait),
        per(s.read),
        per(s.write),
        per(s.hash),
        per(s.sync),
        per(s.save)
    )
}

/// Go's `Duration.Round(time.Millisecond)`: halves away from zero.
fn round_ms(d: Duration) -> Duration {
    let ns = d.as_nanos();
    let r = ns % 1_000_000;
    let down = ns - r;
    let ns = if r >= 500_000 { down + 1_000_000 } else { down };
    Duration::from_nanos(u64::try_from(ns).unwrap_or(u64::MAX))
}

/// Go's `time.Duration.String`.
pub(super) fn go_duration(d: Duration) -> String {
    let ns = d.as_nanos();
    if ns == 0 {
        return "0s".to_string();
    }
    // Writes v / 10^prec with its trailing zeros (and point) dropped.
    let frac = |v: u128, prec: u32| {
        let p = 10u128.pow(prec);
        let (int, mut f) = (v / p, v % p);
        if f == 0 {
            return int.to_string();
        }
        let mut digits = prec as usize;
        while f % 10 == 0 {
            f /= 10;
            digits -= 1;
        }
        format!("{int}.{f:0digits$}")
    };
    if ns < 1_000_000_000 {
        return if ns < 1_000 {
            format!("{ns}ns")
        } else if ns < 1_000_000 {
            format!("{}µs", frac(ns, 3))
        } else {
            format!("{}ms", frac(ns, 6))
        };
    }
    let (h, rest) = (ns / 3_600_000_000_000, ns % 3_600_000_000_000);
    let (m, s) = (rest / 60_000_000_000, rest % 60_000_000_000);
    let secs = format!("{}s", frac(s, 9));
    if h > 0 {
        format!("{h}h{m}m{secs}")
    } else if m > 0 {
        format!("{m}m{secs}")
    } else {
        secs
    }
}
