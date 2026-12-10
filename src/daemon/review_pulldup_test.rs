//! Port of `review_pulldup_test.go`. Regression (review of #30):
//! pullChunk's attempt-2 fallback bypassed dedup, so callers that lost two
//! leader elections for a chunk all fetched the same segments from the
//! origin at once.

use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::testutil::*;
use crate::catalog::SegmentSizeRule;
use crate::transfer::Ctx;

/// One leader A for segment 0; five callers for segment 1 and five for
/// segment 2 all waiting on A. However the elections go, each distinct
/// segment is fetched from the origin once: at most 3 origin requests.
#[tokio::test(flavor = "multi_thread")]
async fn review_pull_chunk_duplicates_origin_fetches() {
    let _c = with_chunk(1 << 20);
    const SEG_SIZE: i64 = 4 << 10;
    const DELAY: Duration = Duration::from_millis(120);
    let content = pattern(1 << 20, b'd'); // one chunk of 256 segments
    let f = PullFleet::with(
        &[("w.k4.safetensors", &content)],
        None,
        |m| {
            m.segment_sizes = vec![SegmentSizeRule {
                path: "*.k4.safetensors".into(),
                size: SEG_SIZE,
            }]
        },
        |c| c.pull_workers = 16,
    )
    .await;
    f.origin.set_delay(DELAY);
    let ctx = Ctx::new(CancellationToken::new());
    f.root.manifest(&ctx, "glm", "r1").await.expect("Manifest");
    let before = f.origin.ranges.load(Ordering::SeqCst);
    let pull = |seg: i64| {
        let (root, ctx) = (f.root.clone(), ctx.clone());
        tokio::spawn(async move {
            root.pull(
                &ctx,
                "glm",
                "r1",
                "w.k4.safetensors",
                seg * SEG_SIZE,
                (seg + 1) * SEG_SIZE,
                &[],
            )
            .await
        })
    };
    let mut tasks = vec![pull(0)];
    tokio::time::sleep(DELAY / 3).await; // A is the leader for the chunk, fetching segment 0.
    for _ in 0..5 {
        tasks.push(pull(1));
        tasks.push(pull(2));
    }
    for t in tasks {
        let r = t.await.expect("join");
        assert!(r.is_ok(), "pull: {r:?}");
    }
    let fetches = f.origin.ranges.load(Ordering::SeqCst) - before;
    eprintln!("{fetches} origin requests for 3 distinct segments wanted by 11 callers");
    assert!(
        fetches <= 3,
        "{fetches} origin requests for 3 distinct segments: callers past attempt 2 fetch without dedup"
    );
}
