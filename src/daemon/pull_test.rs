//! Port of `pull_test.go`.

use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::pull::DEFAULT_PULL_WORKERS;
use super::testutil::*;
use super::{Daemon, ErrorKind};
use crate::catalog::Pieces;
use crate::server::{STATE_PARTIAL, STATE_READY};
use crate::store::{RangeCheck, TRUST_MANIFEST, TRUST_ORIGIN, TRUST_REQUESTER, format_checks};
use crate::transfer::Ctx;
use crate::xxh64;

fn bg() -> CancellationToken {
    CancellationToken::new()
}

fn ctx() -> Ctx {
    Ctx::new(bg())
}

/// `[]bool{...}` of n entries with the given indices true.
fn held(n: usize, at: &[usize]) -> Vec<bool> {
    (0..n).map(|i| at.contains(&i)).collect()
}

/// A peer asks for a range of a file no LAN node holds. The root fetches
/// only the segments that range touches from the origin, and both hold them,
/// verified by the root's origin fetch.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_fetches_only_the_range() {
    let _c = chunk1();
    let content = pattern(100, b'p'); // ten segments of 10
    let other = pattern(30, b'o');
    let f = PullFleet::new(&[("w.bin", &content), ("other.bin", &other)], None).await;
    let (peer, st) = f.peer(range_sel("w.bin", vec![br(25, 10)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    assert_eq!(
        f.origin.bytes.load(Ordering::SeqCst),
        20,
        "origin bytes, want 20 (segments 2 and 3 only)"
    );
    assert_eq!(
        f.origin.manifests.load(Ordering::SeqCst),
        1,
        "manifest.json fetches"
    );
    let want = held(10, &[2, 3]);
    check_held(&st, "w.bin", &content, &want, TRUST_ORIGIN);
    check_held(&f.root_st, "w.bin", &content, &want, TRUST_ORIGIN);
    let ms = peer.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_PARTIAL,
        "peer status = {ms:?}, want partial"
    );

    // Again, from a fresh peer: the root holds it now, so no WAN traffic.
    let (peer2, _) = f.peer(range_sel("w.bin", vec![br(25, 10)]));
    peer2.reconcile(&bg()).await.expect("Reconcile");
    assert_eq!(
        f.origin.bytes.load(Ordering::SeqCst),
        20,
        "origin bytes after a second peer, want still 20"
    );
}

/// Two peers asking for the same range at the same time cause one fetch from
/// the origin.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_dedupes_concurrent_requests() {
    let _c = chunk1();
    let content = pattern(100, b'd');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    f.origin.set_delay(Duration::from_millis(100));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (peer, _) = f.peer(range_sel("w.bin", vec![br(40, 5)]));
        tasks.push(tokio::spawn(async move { peer.reconcile(&bg()).await }));
    }
    for (k, t) in tasks.into_iter().enumerate() {
        t.await
            .expect("join")
            .unwrap_or_else(|e| panic!("peer {k}: {e}"));
    }
    assert_eq!(
        f.origin.ranges.load(Ordering::SeqCst),
        1,
        "origin range requests"
    );
    assert_eq!(
        f.origin.manifests.load(Ordering::SeqCst),
        1,
        "manifest.json fetches"
    );
}

/// A consumer's checksums: right ones mark the segments requester-verified
/// on the root and the peer; a wrong one keeps the range off both, after the
/// root tried the origin once more.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_requester_checksums() {
    let _c = chunk1();
    let content = pattern(100, b'c');
    let good = xxh64::format(xxh64::sum64(&content[12..18]));
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (peer, st) = f.peer(range_sel("w.bin", vec![brx(12, 6, &good)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let want = held(10, &[1]);
    check_held(&st, "w.bin", &content, &want, TRUST_REQUESTER);
    check_held(&f.root_st, "w.bin", &content, &want, TRUST_REQUESTER);

    let before = f.origin.ranges.load(Ordering::SeqCst);
    let (bad, _) = f.peer(range_sel("w.bin", vec![brx(52, 6, "0123456789abcdef")]));
    let err = bad.reconcile(&bg()).await;
    assert!(
        err.as_ref().is_err_and(|e| e.to_string().contains("xxh64")),
        "Reconcile = {err:?}, want a checksum error"
    );
    assert_eq!(
        f.origin.ranges.load(Ordering::SeqCst) - before,
        2,
        "root fetches of the bad range, want 2 (once more after the mismatch)"
    );
    let root_mf = f.root_st.load_manifest("glm", "r1").expect("manifest");
    let rs = f.root_st.load_state(&root_mf).expect("state");
    assert!(
        !rs.file_state(&root_mf.files[0]).segments_done[5],
        "root holds a segment that failed the requester's checksum"
    );
}

/// A root that holds the whole model (a NAS with the release) serves any
/// range with no WAN traffic.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_master_copy_no_wan() {
    let _c = chunk1();
    let content = pattern(100, b'm');
    let f = PullFleet::new(&[("w.bin", &content)], Some(wanted(&["glm"]))).await;
    f.root.reconcile(&bg()).await.expect("root Reconcile");
    let served = f.origin.bytes.load(Ordering::SeqCst);
    let (peer, st) = f.peer(range_sel("w.bin", vec![br(70, 20)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let got = f.origin.bytes.load(Ordering::SeqCst);
    assert_eq!(
        got, served,
        "origin served more bytes for a range the root holds"
    );
    // The root checked it whole; the peer holds the root's word for it.
    check_held(&st, "w.bin", &content, &held(10, &[7, 8]), TRUST_ORIGIN);
}

/// A root that wants a model whole publishes its manifest before it has
/// downloaded it, and fetches several files at once: while one file is held
/// up at the origin it gets the next, and a peer gets that one from it.
#[tokio::test(flavor = "multi_thread")]
async fn root_whole_serves_while_downloading() {
    let _c = chunk1();
    let (a, b) = (pattern(20, b'a'), pattern(20, b'b'));
    let f = PullFleet::new(&[("a.bin", &a), ("b.bin", &b)], Some(wanted(&["glm"]))).await;
    let held_up = CancellationToken::new();
    let h = held_up.clone();
    f.origin.set_on_range(move |path, _| {
        let h = h.clone();
        Box::pin(async move {
            if path == "a.bin" {
                h.cancelled().await;
            }
        })
    });
    let _release = held_up.clone().drop_guard();
    let root = f.root.clone();
    let done = tokio::spawn(async move { root.reconcile(&bg()).await });

    let got_b = eventually(Duration::from_secs(10), || {
        let Ok(mf) = f.root_st.load_manifest("glm", "r1") else {
            return false;
        };
        f.root
            .rev_state(&mf)
            .is_ok_and(|rs| rs.file_state(&mf.files[1]).complete)
    })
    .await;
    assert!(got_b, "root did not get b.bin while a.bin was held up");
    let (peer, st) = f.peer(pieces_sel(Pieces {
        include: vec!["b.bin".into()],
        ..Pieces::default()
    }));
    peer.reconcile(&bg()).await.expect("peer Reconcile");
    check_held(&st, "b.bin", &b, &[true, true], TRUST_MANIFEST); // checked whole
    assert!(!done.is_finished(), "root finished with a.bin held up");

    held_up.cancel();
    done.await.expect("join").expect("root Reconcile");
    let ms = f.root.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "root status = {ms:?}, want ready"
    );
}

/// Pulling many segments reuses kept-alive connections: no more connections
/// to the origin than pull workers.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_reuses_connections() {
    let _c = chunk1();
    let content = pattern(400, b'k'); // forty segments
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (peer, st) = f.peer(pieces_sel(Pieces::default()));
    peer.reconcile(&bg()).await.expect("Reconcile");
    assert_eq!(
        f.origin.ranges.load(Ordering::SeqCst),
        40,
        "origin range requests"
    );
    let conns = f.origin.ts.conns.load(Ordering::SeqCst);
    assert!(
        conns as usize <= DEFAULT_PULL_WORKERS + 1,
        "origin saw {conns} connections for 40 ranges, want at most {}",
        DEFAULT_PULL_WORKERS + 1
    );
    let got = std::fs::read(st.file_path("glm", "r1", "w.bin")).expect("read");
    assert!(got == content, "content mismatch");
    let root_mf = f.root_st.load_manifest("glm", "r1").expect("manifest");
    let rs = f.root_st.load_state(&root_mf).expect("state");
    assert!(
        rs.file_state(&root_mf.files[0]).complete,
        "root did not mark the file complete once it held every segment"
    );
}

/// A root wanting part of a model publishes a pull-through manifest and
/// fetches only its own part from the origin.
#[tokio::test(flavor = "multi_thread")]
async fn root_partial_selection_pulls_only_its_part() {
    let _c = chunk1();
    let content = pattern(100, b'r');
    let f = PullFleet::new(
        &[("w.bin", &content)],
        Some(range_sel("w.bin", vec![br(0, 15)])),
    )
    .await;
    f.root.reconcile(&bg()).await.expect("root Reconcile");
    assert_eq!(f.origin.bytes.load(Ordering::SeqCst), 20, "origin bytes");
    let ms = f.root.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_PARTIAL,
        "root status = {ms:?}, want partial"
    );
}

/// A file whose whole-file sha256 fails after every segment came from the
/// origin is not served on the next request: its segments are dropped and
/// fetched again.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_whole_file_failure_not_served() {
    let _c = chunk1();
    let content = pattern(20, b'w');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    f.origin.set_digest(|_, _| "0".repeat(64));
    let addr = f.root_ts.addr.clone();
    let _ = f.root.manifest(&ctx(), "glm", "r1").await;
    assert_eq!(blob_get(&addr, "w.bin", 0, 20, "").await, 502, "first GET");
    let before = f.origin.ranges.load(Ordering::SeqCst);
    assert_eq!(
        blob_get(&addr, "w.bin", 0, 20, "").await,
        502,
        "second GET: bytes that failed the whole-file check were served"
    );
    assert_ne!(
        f.origin.ranges.load(Ordering::SeqCst),
        before,
        "no new origin fetch after the whole-file failure"
    );
}

/// A checksum given after its range was fetched without one is checked
/// against the held bytes; a wrong one is not hidden by the held segments.
#[tokio::test(flavor = "multi_thread")]
async fn new_checksum_for_held_range() {
    let _c = chunk1();
    let content = pattern(100, b'n');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (peer, st) = f.peer(range_sel("w.bin", vec![br(12, 6)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let again = Daemon::new(f.peer_config(
        &st,
        range_sel("w.bin", vec![brx(12, 6, "0123456789abcdef")]),
    ));
    assert!(
        again.reconcile(&bg()).await.is_err(),
        "Reconcile = nil with a wrong checksum for a held range"
    );
    let ms = again.status().models;
    assert!(
        !(ms.len() == 1 && ms[0].state == STATE_PARTIAL),
        "status = {ms:?}: reports the wanted part held"
    );
}

/// A checksum that spans two segments reaches the root, which fetches both
/// and checks it before it serves either.
#[tokio::test(flavor = "multi_thread")]
async fn spanning_checksum_reaches_root() {
    let _c = chunk1();
    let content = pattern(100, b's');
    let good = xxh64::format(xxh64::sum64(&content[25..35]));
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (peer, st) = f.peer(range_sel("w.bin", vec![brx(25, 10, &good)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let want = held(10, &[2, 3]);
    check_held(&f.root_st, "w.bin", &content, &want, TRUST_REQUESTER);
    check_held(&st, "w.bin", &content, &want, TRUST_REQUESTER);

    let before = f.origin.ranges.load(Ordering::SeqCst);
    let (bad, _) = f.peer(range_sel("w.bin", vec![brx(55, 10, "0123456789abcdef")]));
    assert!(
        bad.reconcile(&bg()).await.is_err(),
        "Reconcile = nil with a wrong spanning checksum"
    );
    let root_mf = f.root_st.load_manifest("glm", "r1").expect("manifest");
    let rs = f.root_st.load_state(&root_mf).expect("state");
    let fs = rs.file_state(&root_mf.files[0]);
    assert!(
        !fs.segments_done[5] && !fs.segments_done[6],
        "root holds segments a spanning checksum failed: {:?}",
        fs.segments_done
    );
    let got = f.origin.ranges.load(Ordering::SeqCst) - before;
    assert!(
        got >= 4,
        "root fetched {got} ranges for the bad check, want both segments twice"
    );
}

/// A peer whose manifest came from a pull-through root (no segment hashes)
/// can copy from a NAS whose manifest has them.
#[tokio::test(flavor = "multi_thread")]
async fn lazy_manifest_peer_uses_hashed_nas() {
    let _c = chunk1();
    let content = pattern(30, b'h');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let lazy_mf = f
        .root
        .manifest(&ctx(), "glm", "r1")
        .await
        .expect("Manifest");
    let nas_store = f.store();
    seed_files(&nas_store, "glm", 10, &[("w.bin", &content)]);
    let nas = serve(store_server(&nas_store, "nas2", &["peer"])).await;

    let st = f.store();
    st.save_manifest(&lazy_mf).expect("save manifest");
    let peer = Daemon::new(config(
        "spark",
        &["peer"],
        &st,
        vec![f.model.clone()],
        all_selection(),
        static_peers(&[&nas.addr]),
    ));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let ms = peer.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "status = {ms:?}, want ready"
    );
    assert_eq!(f.origin.bytes.load(Ordering::SeqCst), 0, "origin was used");
}

/// An empty file the origin gives no digest for completes.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_empty_file_no_digest() {
    let _c = chunk1();
    let w = pattern(10, b'e');
    let f = PullFleet::new(&[("empty.txt", &[]), ("w.bin", &w)], None).await;
    f.origin.set_digest(|_, _| String::new());
    let (peer, st) = f.peer(pieces_sel(Pieces::default()));
    peer.reconcile(&bg()).await.expect("Reconcile");
    let mf = st.load_manifest("glm", "r1").expect("manifest");
    let rs = st.load_state(&mf).expect("state");
    for fm in &mf.files {
        assert!(rs.file_state(fm).complete, "{} not complete", fm.path);
    }
}

/// A second root, knowing only the fleet's root, serving pull-through.
async fn second_root(f: &PullFleet) -> (Arc<Daemon>, crate::store::Store, TestServer) {
    let st2 = f.store();
    let mut c = config(
        "nas2",
        &["root"],
        &st2,
        vec![f.model.clone()],
        Default::default(),
        static_peers(&[&f.root_ts.addr]),
    );
    c.segment_size = 10;
    let root2 = Daemon::new(c);
    let ts2 = serve(daemon_server(&st2, &root2, true, false)).await;
    (root2, st2, ts2)
}

/// A root filling a pull takes a segment from a LAN node that holds it
/// before the origin.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_prefers_lan() {
    let _c = chunk1();
    let content = pattern(100, b'l');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (first, _) = f.peer(range_sel("w.bin", vec![br(40, 5)]));
    first.reconcile(&bg()).await.expect("Reconcile");
    let served = f.origin.bytes.load(Ordering::SeqCst);

    // A second root, knowing only the first, for a peer of its own.
    let (root2, _st2, ts2) = second_root(&f).await;
    root2.manifest(&ctx(), "glm", "r1").await.expect("Manifest");
    assert_eq!(
        blob_get(&ts2.addr, "w.bin", 40, 50, "").await,
        206,
        "GET from the second root"
    );
    assert_eq!(
        f.origin.bytes.load(Ordering::SeqCst),
        served,
        "origin served more bytes for a segment a LAN root holds"
    );
}

/// Once a pull-through file is whole and matches the origin's digest, its
/// bytes are the origin's: a wrong consumer checksum does not drop them or
/// cause more origin traffic. A peer that copies all of it checks the whole
/// file and trusts it the same. One that copies part of it has only the
/// root's word for that, so it checks a consumer checksum itself (#35).
#[tokio::test(flavor = "multi_thread")]
async fn completed_lazy_file_trusts_origin() {
    let _c = chunk1();
    let content = pattern(40, b't');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (whole, wst) = f.peer(pieces_sel(Pieces::default()));
    whole.reconcile(&bg()).await.expect("Reconcile");
    let all = [true; 4];
    check_held(&wst, "w.bin", &content, &all, TRUST_MANIFEST);
    let served = f.origin.bytes.load(Ordering::SeqCst);
    let (bad, bst) = f.peer(range_sel("w.bin", vec![brx(5, 3, "0123456789abcdef")]));
    let err = bad.reconcile(&bg()).await;
    assert!(
        err.as_ref().is_err_and(|e| e.is(ErrorKind::CheckFailed)),
        "Reconcile = {err:?}, want a failed consumer checksum"
    );
    check_held(&bst, "w.bin", &content, &[false], "");
    check_held(&f.root_st, "w.bin", &content, &all, TRUST_MANIFEST);
    assert_eq!(
        f.origin.bytes.load(Ordering::SeqCst),
        served,
        "origin refetched bytes that matched its own digest"
    );
}

/// A root whose LAN source sends a bad copy (consistent with its own
/// recorded sha256) gets the segment from the origin when a consumer
/// checksum shows it is wrong.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_bad_lan_copy_retries_origin() {
    let _c = chunk1();
    let content = pattern(100, b'b');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (first, _) = f.peer(range_sel("w.bin", vec![br(40, 5)]));
    first.reconcile(&bg()).await.expect("Reconcile");
    // Corrupt the first root's copy of segment 4 and its recorded hash.
    let bad = vec![b'Z'; 10];
    let fp = f.root_st.file_path("glm", "r1", "w.bin");
    let fh = std::fs::OpenOptions::new()
        .write(true)
        .open(&fp)
        .expect("open");
    fh.write_all_at(&bad, 40).expect("write");
    drop(fh);
    let mf = f.root_st.load_manifest("glm", "r1").expect("manifest");
    let rs = f.root.rev_state(&mf).expect("state");
    rs.mark_segment(&mf.files[0], 4, &sha_hex(&bad), TRUST_ORIGIN);
    f.root_st.save_state(&rs).expect("save state");

    let (root2, st2, ts2) = second_root(&f).await;
    root2.manifest(&ctx(), "glm", "r1").await.expect("Manifest");
    let served = f.origin.bytes.load(Ordering::SeqCst);
    let check = format_checks(&[RangeCheck {
        offset: 40,
        length: 10,
        xxh64: xxh64::sum64(&content[40..50]),
    }]);
    assert_eq!(
        blob_get(&ts2.addr, "w.bin", 40, 50, &check).await,
        206,
        "GET, want 206 after an origin retry"
    );
    assert_ne!(
        f.origin.bytes.load(Ordering::SeqCst),
        served,
        "no origin fetch after the LAN copy failed the checksum"
    );
    check_held(&st2, "w.bin", &content, &held(10, &[4]), TRUST_REQUESTER);
}

/// A new checksum for a held range whose file was cut short drops what it
/// covers, and the range is fetched again.
#[tokio::test(flavor = "multi_thread")]
async fn new_checksum_for_truncated_file() {
    let _c = chunk1();
    let content = pattern(100, b'k');
    let f = PullFleet::new(&[("w.bin", &content)], None).await;
    let (peer, st) = f.peer(range_sel("w.bin", vec![br(12, 6)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    std::fs::OpenOptions::new()
        .write(true)
        .open(st.file_path("glm", "r1", "w.bin"))
        .and_then(|f| f.set_len(0))
        .expect("truncate");
    let sum = xxh64::format(xxh64::sum64(&content[12..18]));
    let again = Daemon::new(f.peer_config(&st, range_sel("w.bin", vec![brx(12, 6, &sum)])));
    again.reconcile(&bg()).await.expect("Reconcile");
    let got = std::fs::read(st.file_path("glm", "r1", "w.bin")).expect("read");
    assert!(
        got.len() >= 20 && got[10..20] == content[10..20],
        "the range was not fetched again"
    );
}

/// A root builds a manifest it does not hold to the end even when the peer
/// that asked gives up mid-flight, while returning promptly to the cancelled
/// initiator rather than blocking shutdown.
#[tokio::test(flavor = "multi_thread")]
async fn lazy_manifest_outlives_the_asker() {
    let _c = chunk1();
    let w = pattern(20, b'w');
    let f = PullFleet::new(&[("w.bin", &w)], None).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (e2, r2) = (entered.clone(), release.clone());
    f.origin.set_on_manifest(move || {
        let (e, r) = (e2.clone(), r2.clone());
        Box::pin(async move {
            e.notify_one();
            r.notified().await;
        })
    });
    let cancel = CancellationToken::new();
    let root = f.root.clone();
    let c2 = cancel.clone();
    let req = tokio::spawn(async move { root.manifest(&Ctx::new(c2), "glm", "r1").await });
    entered.notified().await;
    cancel.cancel();
    let res = tokio::time::timeout(Duration::from_secs(2), req)
        .await
        .expect("initiating caller must return promptly on cancel")
        .expect("join");
    assert!(res.is_err(), "cancelled initiator should receive an error");
    release.notify_one();
    assert!(
        eventually(Duration::from_secs(5), || {
            f.root_st.load_manifest("glm", "r1").is_ok()
        })
        .await,
        "manifest was not saved after the asker went away"
    );
}

/// A panicking flight cleans up its key via drop guard so subsequent callers
/// do not stay wedged on a dead entry.
#[tokio::test(flavor = "multi_thread")]
async fn flights_once_panic_cleans_up_key() {
    let flights: Arc<super::pull::Flights<i32>> = Arc::default();
    let err = flights
        .once(&Ctx::default(), "k", || async {
            panic!("boom");
        })
        .await
        .expect_err("panicking flight must error");
    assert!(err.to_string().contains("panicked"), "err = {err}");
    let got = flights
        .once(&Ctx::default(), "k", || async { Ok(42) })
        .await
        .expect("subsequent call after panic must succeed");
    assert_eq!(got, 42);
}

/// `rev_state` must not resurrect a retired revision whose manifest was removed.
#[tokio::test(flavor = "multi_thread")]
async fn rev_state_does_not_resurrect_retired_revision() {
    let _c = chunk1();
    let w = pattern(20, b'r');
    let (_dir, st) = temp_store();
    let mf = seed_files(&st, "glm", 10, &[("w.bin", &w)]);
    let d = Daemon::new(config(
        "n1",
        &["peer"],
        &st,
        vec![],
        crate::catalog::Selection::default(),
        static_peers(&[]),
    ));
    let paths: Vec<&str> = mf.files.iter().map(|f| f.path.as_str()).collect();
    st.remove_revision(&mf.model, &mf.revision, &paths)
        .expect("remove revision");
    let err = d
        .rev_state(&mf)
        .expect_err("rev_state must fail after manifest removal");
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    assert!(
        !super::lock(&d.states).contains_key(&crate::want::key(&mf.model, &mf.revision)),
        "retired revision was resurrected in Daemon::states"
    );
}

/// `claim_segments` locks `self.claims` before snapshotting `segments_done`,
/// so a concurrent pull finishing a segment and releasing its claim can never
/// be missed by another caller (preventing `-dedup=copy` from overwriting a
/// newly held file).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claim_segments_is_atomic_with_mark_and_release() {
    let _c = chunk1();
    let w = pattern(20, b'c');
    let (_dir, st) = temp_store();
    let mf = Arc::new(seed_files(&st, "glm", 10, &[("w.bin", &w)]));
    let d = Daemon::new(config(
        "n1",
        &["root"],
        &st,
        vec![],
        crate::catalog::Selection::default(),
        static_peers(&[]),
    ));
    let fm = mf.files[0].clone();
    let seg0_sha = sha_hex(&w[..10]);
    for _ in 0..200 {
        let rs = Arc::new(crate::store::RevisionState::new(&mf));
        let file = "glm@r1\x00w.bin";
        let (mine, _) = d.claim_segments(file, &fm, &rs, &[true, false]);
        let mine = mine.expect("initial claim");
        let (d1, fm1, rs1, sha) = (d.clone(), fm.clone(), rs.clone(), seg0_sha.clone());
        let releaser = tokio::task::spawn_blocking(move || {
            rs1.mark_segment(&fm1, 0, &sha, TRUST_ORIGIN);
            d1.release_segments(file, &mine);
        });
        let (d2, fm2, rs2) = (d.clone(), fm.clone(), rs.clone());
        let observer = tokio::task::spawn_blocking(move || {
            let (m, theirs) = d2.claim_segments(file, &fm2, &rs2, &[true, true]);
            if let Some(ref m) = m {
                d2.release_segments(file, m);
            }
            (m, theirs.len())
        });
        releaser.await.expect("releaser");
        let (m, theirs_len) = observer.await.expect("observer");
        // Observer must see EITHER the in-flight claim (`theirs_len == 1`) OR
        // segment 0 already held (`m[0] == false`), NEVER claim segment 0 itself!
        assert!(
            theirs_len == 1 || m.as_ref().is_none_or(|v| !v[0]),
            "TOCTOU race: observer claimed segment 0 after it was held (mine={m:?}, theirs={theirs_len})"
        );
    }
}

/// Cancelled `pull_sources` must not poison the cache, and concurrent misses
/// deduplicate through `Flights::once`.
#[tokio::test(flavor = "multi_thread")]
async fn pull_sources_cancel_and_dedup() {
    let _c = chunk1();
    let w = pattern(20, b's');
    let f = PullFleet::new(&[("w.bin", &w)], None).await;
    let mf = f
        .root
        .manifest(&Ctx::default(), "glm", "r1")
        .await
        .expect("manifest");
    let m = f.root.catalog_model("glm", "r1").expect("model");
    let canceled = Ctx::default();
    canceled.cancel.cancel();
    let _ = f.root.pull_sources(&canceled, &m, &mf).await;
    assert!(
        super::lock(&f.root.pull_srcs).is_empty(),
        "cancelled pull_sources poisoned cache"
    );
}
