//! Port of `review_pullchunk_test.go`. Regression (review of #30):
//! pull-through dedup is keyed per chunk but a leader fetches only its own
//! caller's segments, so concurrent pulls of *different* segments of one
//! chunk serialize behind each other (and the third and later callers
//! bypass dedup altogether).

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::testutil::*;
use crate::catalog::SegmentSizeRule;
use crate::transfer::Ctx;

/// Regression (review of #30): pullChunk's once() key is the chunk, and
/// the leader's fetch covers only the segments its own caller asked for.
/// In the interleaved release every 64 MiB chunk holds halves of every
/// rank, so N ranks asking a root for their halves of one chunk at once
/// took ~N x the origin latency. Disjoint segments must run in parallel.
#[tokio::test(flavor = "multi_thread")]
async fn review_pull_chunk_serializes_disjoint_callers() {
    let _c = with_chunk(1 << 20);
    const SEG_SIZE: i64 = 4 << 10;
    const DELAY: Duration = Duration::from_millis(150);
    let content = pattern(1 << 20, b'p'); // one chunk of 256 segments
    let f = PullFleet::with(
        &[("w.k4.safetensors", &content)],
        None,
        |m| {
            m.segment_sizes = vec![SegmentSizeRule {
                path: "*.k4.safetensors".into(),
                size: SEG_SIZE,
            }]
        },
        |_| {},
    )
    .await;
    f.origin.set_delay(DELAY);
    let ctx = Ctx::new(CancellationToken::new());
    f.root.manifest(&ctx, "glm", "r1").await.expect("Manifest");
    let before = f.origin.ranges.load(Ordering::SeqCst);
    // Four callers, four disjoint ranges of the same chunk, at once, as
    // four ranks ask for their halves.
    const CALLERS: i64 = 4;
    let start = Instant::now();
    let mut tasks = Vec::new();
    for k in 0..CALLERS {
        let (root, ctx) = (f.root.clone(), ctx.clone());
        tasks.push(tokio::spawn(async move {
            let off = k * 64 * SEG_SIZE;
            root.pull(
                &ctx,
                "glm",
                "r1",
                "w.k4.safetensors",
                off,
                off + 3 * SEG_SIZE,
                &[],
            )
            .await
        }));
    }
    let mut errs = Vec::new();
    for t in tasks {
        errs.push(t.await.expect("join"));
    }
    let took = start.elapsed();
    for (k, err) in errs.iter().enumerate() {
        assert!(err.is_ok(), "caller {k}: {err:?}");
    }
    let fetches = f.origin.ranges.load(Ordering::SeqCst) - before;
    eprintln!(
        "{CALLERS} concurrent pulls of disjoint ranges in one chunk took {took:?} with a {DELAY:?} origin (ideal ~{DELAY:?}); {fetches} origin requests"
    );
    assert!(
        took <= 2 * DELAY,
        "pulls of disjoint segments of one chunk serialized ({took:?} for {CALLERS} callers, {DELAY:?} each): dedup per chunk makes callers wait on a leader that fetches other bytes"
    );
}
