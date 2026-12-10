//! Port of `rate_test.go` and `pullstats_test.go`.

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::pullstats::format_pull_stats;
use super::testutil::*;
use crate::store::TRUST_MANIFEST;
use crate::transfer::StatsSnapshot;

const MIB: usize = 1 << 20;
const RATE: usize = 4 * MIB;

/// A root with an origin cap downloads no faster than it, across the files
/// it fetches at once, and gets every byte.
#[tokio::test(flavor = "multi_thread")]
async fn origin_rate_caps_a_whole_pass() {
    let _c = with_chunk(MIB as i64);
    let (a, b) = (pattern(3 * MIB, b'a'), pattern(3 * MIB, b'b'));
    let f = PullFleet::with(
        &[("a.bin", &a), ("b.bin", &b)],
        Some(wanted(&["glm"])),
        |_| {},
        |c| {
            c.segment_size = MIB as i64;
            c.origin_rate = RATE as i64;
        },
    )
    .await;
    let start = Instant::now();
    f.root
        .reconcile(&CancellationToken::new())
        .await
        .expect("Reconcile");
    let took = start.elapsed();
    // 6 MiB, the first of it a burst: no sooner than (6-1)/4 s.
    let min = Duration::from_secs_f64((5 * MIB) as f64 / RATE as f64);
    assert!(
        took >= min * 9 / 10,
        "6 MiB came in {took:?} at a {} MiB/s cap, want at least {min:?}",
        RATE / MIB
    );
    assert!(
        took <= Duration::from_secs(10),
        "6 MiB took {took:?} at a {} MiB/s cap",
        RATE / MIB
    );
    for (path, c) in [("a.bin", &a), ("b.bin", &b)] {
        check_held(&f.root_st, path, c, &[true, true, true], TRUST_MANIFEST);
    }
}

/// A peer with a peer cap copies no faster than it, from a root that holds
/// the model, and the root's own pace is not the cap's.
#[tokio::test(flavor = "multi_thread")]
async fn peer_rate_caps_a_copy() {
    let _c = with_chunk(MIB as i64);
    let a = pattern(6 * MIB, b'a');
    let f = PullFleet::with(
        &[("a.bin", &a)],
        Some(wanted(&["glm"])),
        |_| {},
        |c| c.segment_size = MIB as i64,
    )
    .await;
    f.root
        .reconcile(&CancellationToken::new())
        .await
        .expect("root Reconcile");
    let (peer, st) = f.peer_with(wanted(&["glm"]), |c| c.peer_rate = RATE as i64);
    let start = Instant::now();
    peer.reconcile(&CancellationToken::new())
        .await
        .expect("Reconcile");
    let took = start.elapsed();
    let min = Duration::from_secs_f64((5 * MIB) as f64 / RATE as f64);
    assert!(
        took >= min * 9 / 10,
        "6 MiB copied in {took:?} at a {} MiB/s cap, want at least {min:?}",
        RATE / MIB
    );
    check_held(&st, "a.bin", &a, &[true; 6], TRUST_MANIFEST);
}

/// The minute's log line names each stage per transfer, so the stage that
/// holds the slots stands out (#49).
#[test]
fn format_pull_stats_names_each_stage() {
    let got = format_pull_stats(
        &StatsSnapshot {
            transfers: 60,
            bytes: 60 << 26,
            wait: Duration::from_secs(6),
            read: Duration::from_secs(60),
            write: Duration::from_secs(3),
            hash: Duration::from_secs(12),
            sync: Duration::from_secs(48),
            save: Duration::from_millis(600),
        },
        Duration::from_secs(60),
    );
    for want in [
        "60 transfers",
        "3840 MiB",
        "64.0 MiB/s",
        "wait 100ms",
        "read 1s",
        "write 50ms",
        "hash 200ms",
        "sync 800ms",
        "save 10ms",
    ] {
        assert!(got.contains(want), "{got:?} does not contain {want:?}");
    }
}
