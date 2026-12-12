//! Port of `review_pullchunk_test.go`. Regression (review of #30):
//! pull-through dedup is keyed per chunk but a leader fetches only its own
//! caller's segments, so concurrent pulls of *different* segments of one
//! chunk serialize behind each other (and the third and later callers
//! bypass dedup altogether).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Barrier;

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
    const CALLERS: i64 = 4;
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
    let ctx = Ctx::new(CancellationToken::new());
    f.root.manifest(&ctx, "glm", "r1").await.expect("Manifest");
    // No response can finish until all four disjoint requests reach the origin.
    let barrier = Arc::new(Barrier::new(CALLERS as usize));
    f.origin.set_on_range(move |_, _| {
        let barrier = barrier.clone();
        Box::pin(async move {
            barrier.wait().await;
        })
    });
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
    tokio::time::timeout(Duration::from_secs(10), async {
        for (k, task) in tasks.into_iter().enumerate() {
            let result = task.await.expect("join");
            assert!(result.is_ok(), "caller {k}: {result:?}");
        }
    })
    .await
    .expect("disjoint segments of one chunk did not reach the origin concurrently");
}
