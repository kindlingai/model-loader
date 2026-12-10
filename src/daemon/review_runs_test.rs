//! Port of `review_runs_test.go`.

use std::sync::atomic::Ordering;

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::testutil::*;
use crate::catalog::{FileRanges, Pieces, SegmentSizeRule, Selection};
use crate::store;

/// Regression (review of #30): sources.order rotated the holders of
/// segment i by i, so with two or more nodes holding the same segments
/// consecutive segments got different orders and transfer's run grouping
/// made runs of one segment. With two holders, runs must still go as one
/// request each.
#[tokio::test(flavor = "multi_thread")]
async fn review_runs_break_with_two_holders() {
    let _c = with_chunk(1 << 20);
    const SEG_SIZE: i64 = 16 << 10;
    let (content, mine) = interleaved(64, 50_000, 4);
    let f = PullFleet::with(
        &[("w.k4.safetensors", &content)],
        None,
        |m| {
            m.segment_sizes = vec![SegmentSizeRule {
                path: "*.k?.safetensors".into(),
                size: SEG_SIZE,
            }]
        },
        |_| {},
    )
    .await;
    let sel = Selection {
        partial: vec![Pieces {
            model: "glm".into(),
            ranges: vec![FileRanges {
                path: "w.k4.safetensors".into(),
                ranges: mine,
            }],
            ..Pieces::default()
        }],
        ..Selection::default()
    };
    let (first, first_st) = f.peer(sel.clone());
    first
        .reconcile(&CancellationToken::new())
        .await
        .expect("first peer");

    // Two LAN nodes hold exactly the same segments (here: the same store
    // behind two addresses).
    let srv = daemon_server(&first_st, &first, false, false);
    let (ts_a, blobs_a) = counting_server(srv.clone()).await;
    let (ts_b, blobs_b) = counting_server(srv).await;
    let st2 = f.store();
    let second = Daemon::new(config(
        "spark-2",
        &["peer"],
        &st2,
        vec![f.model.clone()],
        sel,
        static_peers(&[&ts_a.addr, &ts_b.addr]),
    ));
    second
        .reconcile(&CancellationToken::new())
        .await
        .expect("second peer");
    let mf = st2.load_manifest("glm", "r1").expect("manifest");
    let fm = mf.find("w.k4.safetensors").expect("file").clone();
    let rs = st2.load_state(&mf).expect("state");
    let fs = rs.file_state(&fm);
    let runs = store::runs(&fs.segments_done).len();
    let held = fs.segments_done.iter().filter(|d| **d).count();
    let blobs = (blobs_a.load(Ordering::SeqCst) + blobs_b.load(Ordering::SeqCst)) as usize;
    eprintln!(
        "{held} held segments in {runs} runs; {blobs} blob requests from two holders (small_segments_peer_to_peer, one holder: fewer than held)"
    );
    assert!(
        blobs < held,
        "{blobs} blob requests for {held} segments: one request per segment; runs break because order(i) rotates the holders by i"
    );
}
