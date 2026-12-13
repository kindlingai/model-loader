//! Port of `disk_test.go`.

use crate::store::FileAt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use futures_util::future::BoxFuture;
use tokio_util::sync::CancellationToken;

use super::disk::SpaceNeed;
use super::testutil::*;
use super::{Config, Daemon, lock};
use crate::catalog::{FileRanges, Model, Pieces, Selection};
use crate::discovery::{self, Discoverer, Peer};
use crate::request::{self, Request};
use crate::server::{self, Cataloger, STATE_ERROR, STATE_READY, StatusProvider, StatusResponse};
use crate::store::{FileManifest, Store, TRUST_MANIFEST};
use crate::transfer::Ctx;

/// Each eviction must free a whole allocation unit. NTFS punches 64 KiB runs.
const SEG: i64 = if cfg!(windows) { 64 << 10 } else { 16 << 10 };
const SEGU: usize = SEG as usize;

const ALL10: &str = "1111111111";
const NONE10: &str = "0000000000";

fn bg() -> CancellationToken {
    CancellationToken::new()
}

fn ctx() -> Ctx {
    Ctx::new(bg())
}

/// Go's `diskFleet`: a node under test with a disk budget, a peer, and a
/// NAS. The node holds all of model "old" (a1.bin, a2.bin: 10 segments
/// each); the peer holds a1.bin of it; the NAS holds model "new" (b.bin,
/// 10 segments) and none of "old".
struct DiskFleet {
    st: Store,
    peer: FleetNode,
    nas: FleetNode,
    models: Vec<Model>,
    dirs: std::sync::Mutex<Vec<tempfile::TempDir>>,
}

impl DiskFleet {
    async fn new(peer_id: &str) -> DiskFleet {
        let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
        let mut dirs = Vec::new();
        let mut open = || {
            let (d, st) = temp_store();
            dirs.push(d);
            st
        };
        let (a1, a2) = (pattern(10 * SEGU, b'a'), pattern(10 * SEGU, b'A'));
        let old: [(&str, &[u8]); 2] = [("a1.bin", &a1), ("a2.bin", &a2)];
        let st = open();
        seed_files(&st, "old", SEG, &old);
        let peer_st = open();
        let m = seed_files(&peer_st, "old", SEG, &old);
        let rs = peer_st.load_state(&m).expect("state");
        let fm = m.find("a2.bin").expect("file").clone();
        for i in 0..fm.num_segments() {
            rs.evict_segment(&fm, i);
        }
        peer_st.save_state(&rs).expect("save state");
        let peer = FleetNode::new(&peer_st, peer_id, &inflight, &peak).await;
        let nas_st = open();
        seed_files(&nas_st, "new", SEG, &[("b.bin", &pattern(10 * SEGU, b'b'))]);
        let nas = FleetNode::new(&nas_st, "nas", &inflight, &peak).await;
        DiskFleet {
            st,
            peer,
            nas,
            models: vec![unused_model("old"), unused_model("new")],
            dirs: std::sync::Mutex::new(dirs),
        }
    }

    /// Go's `f.node`.
    fn node(&self, budget: i64, sel: Selection) -> Arc<Daemon> {
        self.node_with(sel, |c| c.disk_budget = budget)
    }

    fn node_with(&self, sel: Selection, set: impl FnOnce(&mut Config)) -> Arc<Daemon> {
        let dir = temp_dir();
        let (reqs, _) = request::Registry::open(dir.path()).expect("open requests");
        lock(&self.dirs).push(dir);
        let mut c = config(
            "spark-m",
            &["peer"],
            &self.st,
            self.models.clone(),
            sel,
            static_peers(&[self.peer.addr(), self.nas.addr()]),
        );
        c.requests = Some(reqs);
        set(&mut c);
        Daemon::new(c)
    }

    /// A node with a free-space floor on a filesystem of `total` bytes that
    /// holds only this store: free space is `total` less what the store has
    /// allocated.
    fn node_free(&self, min_free: i64, total: i64, sel: Selection) -> Arc<Daemon> {
        let d = self.node_with(sel, |c| c.min_free = min_free);
        let st = self.st.clone();
        *lock(&d.avail) = Some(Arc::new(move || total - st.allocated().expect("allocated")));
        d
    }

    /// Go's `f.held`: which segments of path in model this node holds, as
    /// a string of 1s and 0s.
    fn held(&self, model: &str, path: &str) -> String {
        let mf = self.st.load_manifest(model, "r1").expect("manifest");
        let rs = self.st.load_state(&mf).expect("state");
        let fm = mf.find(path).expect("file").clone();
        rs.file_state(&fm)
            .segments_done
            .iter()
            .map(|&d| if d { '1' } else { '0' })
            .collect()
    }

    /// The manifest of old@r1 and its file path.
    fn old_file(&self, path: &str) -> (Arc<crate::store::Manifest>, FileManifest) {
        let mf = self.st.load_manifest("old", "r1").expect("manifest");
        let fm = mf.find(path).expect("file").clone();
        (Arc::new(mf), fm)
    }
}

fn need(key: &str, n: i64) -> SpaceNeed {
    SpaceNeed {
        key: key.to_string(),
        remaining: Arc::new(move || n),
        chunk: None,
    }
}

/// The done-when test of #15: a node with a small budget fetches a second
/// model, evicts the unpinned parts of the first that another node keeps,
/// and keeps every segment that has only one copy in the fleet.
#[tokio::test(flavor = "multi_thread")]
async fn budget_evicts_only_what_the_fleet_keeps() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await; // the peer's ID is lower: it keeps a1.bin.
    let d = f.node(20 * SEG, wanted(&["new"]));
    d.reconcile(&bg()).await.expect("Reconcile");
    let got = f.held("new", "b.bin");
    assert_eq!(got, ALL10, "new model: held {got}, want all");
    let got = f.held("old", "a1.bin");
    assert_eq!(
        got, NONE10,
        "a1.bin (the peer has a copy): held {got}, want evicted"
    );
    let got = f.held("old", "a2.bin");
    assert_eq!(got, ALL10, "a2.bin (the only copy): held {got}, want kept");
    let r = std::fs::metadata(f.st.file_path("old", "r1", "a1.bin"));
    assert!(
        matches!(&r, Err(e) if e.kind() == std::io::ErrorKind::NotFound),
        "a1.bin with nothing held is still on disk: {r:?}"
    );
    d.disk_pass(&ctx()).await;
    let ds = d.status().disk;
    assert!(
        ds.as_ref().is_some_and(|ds| ds.budget_bytes == 20 * SEG
            && ds.used_bytes == 20 * SEG
            && ds.evictable_bytes == 0),
        "status disk = {ds:?}, want budget 200, used 200, evictable 0"
    );
}

/// A peer with the lowest ID among the holders keeps a segment no root
/// holds, so the fetch that needs its space fails rather than drop it.
#[tokio::test(flavor = "multi_thread")]
async fn budget_lowest_id_keeps() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await; // the peer's ID is higher: this node keeps a1.bin.
    let d = f.node(20 * SEG, wanted(&["new"]));
    let err = d.reconcile(&bg()).await;
    assert!(
        err.as_ref()
            .is_err_and(|e| e.to_string().contains("disk budget")),
        "Reconcile = {err:?}, want a disk budget error"
    );
    let got = f.held("old", "a1.bin") + &f.held("old", "a2.bin");
    assert_eq!(
        got,
        format!("{ALL10}{ALL10}"),
        "old model: held {got}, want all of it kept"
    );
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_ERROR && ms[0].error.contains("disk budget"),
        "status = {ms:?}, want an error naming the budget"
    );
}

/// What a root holds may be evicted whatever the peers' IDs.
#[tokio::test(flavor = "multi_thread")]
async fn budget_root_copy_counts() {
    let _c = chunk1();
    let mut f = DiskFleet::new("spark-z").await;
    let (_nd, nas_st) = temp_store();
    let (a1, a2) = (pattern(10 * SEGU, b'a'), pattern(10 * SEGU, b'A'));
    seed_files(&nas_st, "old", SEG, &[("a1.bin", &a1), ("a2.bin", &a2)]);
    seed_files(&nas_st, "new", SEG, &[("b.bin", &pattern(10 * SEGU, b'b'))]);
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
    f.nas = FleetNode::new(&nas_st, "nas", &inflight, &peak).await;
    let d = f.node(10 * SEG, wanted(&["new"]));
    d.reconcile(&bg()).await.expect("Reconcile");
    let got = f.held("old", "a1.bin") + &f.held("old", "a2.bin");
    assert_eq!(
        got,
        format!("{NONE10}{NONE10}"),
        "old model: held {got}, want all evicted (the NAS has it)"
    );
}

/// Pieces a request names are pinned: eviction leaves them.
#[tokio::test(flavor = "multi_thread")]
async fn budget_keeps_pinned() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let d = f.node(23 * SEG, wanted(&["new"]));
    d.put_request(Request {
        name: "keep".into(),
        pieces: Pieces {
            model: "old".into(),
            ranges: vec![FileRanges {
                path: "a1.bin".into(),
                ranges: vec![br(0, 3 * SEG)],
            }],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("PutRequest");
    d.reconcile(&bg()).await.expect("Reconcile");
    let got = f.held("old", "a1.bin");
    assert_eq!(
        got, "1110000000",
        "a1.bin: held {got}, want the pinned 0-2 kept and the rest evicted"
    );
    let st = d.request_status("keep").expect("request status");
    assert_eq!(
        st.state, STATE_READY,
        "pinned request: {}, want ready",
        st.state
    );
}

/// Eviction removes only as much as the fetch needs, least recently used
/// first, and never a segment being served.
#[tokio::test(flavor = "multi_thread")]
async fn budget_oldest_first_not_serving() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let d = f.node(25 * SEG, wanted(&["new"]));
    let (mf, fm) = f.old_file("a1.bin");
    let rs = d.rev_state(&mf).expect("state");
    let mut fs = rs.file_state(&fm);
    // Segment 9 oldest, 0 newest.
    fs.used = (0..10).map(|i| 1000 - i).collect();
    rs.set_file_state(fs);
    let _done = d.begin_use("old", "r1", &fm, 9 * SEG, 10 * SEG); // segment 9 is being served
    d.reconcile(&bg()).await.expect("Reconcile");
    let got = f.held("old", "a1.bin");
    assert_eq!(
        got, "1111000001",
        "a1.bin: held {got}, want 8, 7, 6, 5 and 4 evicted (oldest, not the one served)"
    );
}

/// Go's `statusSays`: a peer's status that also says whether its catalog
/// names a revision.
struct StatusSays {
    status: StatusResponse,
    cataloged: bool,
}

impl StatusProvider for StatusSays {
    fn status(&self) -> StatusResponse {
        self.status.clone()
    }

    fn as_cataloger(&self) -> Option<&dyn Cataloger> {
        Some(self)
    }
}

impl Cataloger for StatusSays {
    fn cataloged(&self, _model: &str, _revision: &str) -> bool {
        self.cataloged
    }
}

/// Go's `peerSays`: serves st as node id, its catalog naming every
/// revision or none.
async fn peer_says(st: &Store, id: &str, cataloged: bool) -> TestServer {
    let roles = if id.contains("nas") { "root" } else { "peer" };
    let srv = server::Server::new(
        st.clone(),
        Arc::new(StatusSays {
            status: StatusResponse {
                node_id: id.into(),
                roles: vec![roles.into()],
                ..StatusResponse::default()
            },
            cataloged,
        }),
    );
    serve(Arc::new(srv)).await
}

/// A retired revision, one nothing names, is evicted where a node with a
/// lower ID holds it, and removed once nothing of it is held; the
/// lowest-ID holder keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn budget_retires_old_revisions() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let g = pattern(2 * SEGU, b'g');
    seed_files(&f.st, "gone", SEG, &[("g.bin", &g)]);
    let (_hd, holder) = temp_store();
    seed_files(&holder, "gone", SEG, &[("g.bin", &g)]);
    let gone = || {
        let r = std::fs::metadata(f.st.file_path("gone", "r1", "g.bin"));
        matches!(r, Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            && !f.st.has_manifest("gone", "r1")
    };
    let lower_ts = peer_says(&holder, "spark-a", false).await;
    let lower = lower_ts.addr.as_str();
    let node = |budget: i64, sel: Selection, peers: &[&str]| -> Arc<Daemon> {
        let d = f.node(budget, sel);
        d.set_discoverer(static_peers(peers));
        d
    };

    node(0, Selection::default(), &[lower])
        .disk_pass(&ctx())
        .await;
    assert!(!gone(), "removed with no budget");
    // This node is the lowest-ID holder: it keeps the copy, whatever any
    // catalog says.
    let higher = peer_says(&holder, "spark-z", false).await;
    node(100 * SEG, Selection::default(), &[&higher.addr])
        .disk_pass(&ctx())
        .await;
    node(100 * SEG, Selection::default(), &["127.0.0.1:1"])
        .disk_pass(&ctx())
        .await;
    assert!(!gone(), "removed by the lowest-ID holder");
    // A saved request, or the selection (a glob in it too), names it.
    let d = node(100 * SEG, Selection::default(), &[lower]);
    d.requests
        .as_ref()
        .expect("requests")
        .put(Request {
            name: "old".into(),
            pieces: Pieces {
                model: "gone".into(),
                revision: "r1".into(),
                ..Pieces::default()
            },
            ..Request::default()
        })
        .expect("Put");
    d.disk_pass(&ctx()).await;
    node(100 * SEG, wanted(&["go*"]), &[lower])
        .disk_pass(&ctx())
        .await;
    assert!(!gone(), "removed while a request or the selection names it");

    let d = node(100 * SEG, Selection::default(), &[lower]);
    d.disk_pass(&ctx()).await;
    assert!(
        gone(),
        "retired revision still here, with a lower-ID node holding it"
    );
    let r = std::fs::metadata(f.st.model_dir("gone", "r1"));
    assert!(
        matches!(&r, Err(e) if e.kind() == std::io::ErrorKind::NotFound),
        "empty directory left: {r:?}"
    );
    let ds = d.status().disk;
    assert!(
        ds.as_ref().is_some_and(|ds| ds.used_bytes == 20 * SEG),
        "status disk = {ds:?}, want used {} (old model)",
        20 * SEG
    );
}

/// A root's copy lets a peer evict only while the root's catalog names the
/// revision: one that dropped it cannot fetch it again.
#[tokio::test(flavor = "multi_thread")]
async fn budget_retired_root_copy_does_not_count() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await;
    let (_rd, root) = temp_store();
    let (a1, a2) = (pattern(10 * SEGU, b'a'), pattern(10 * SEGU, b'A'));
    seed_files(&root, "old", SEG, &[("a1.bin", &a1), ("a2.bin", &a2)]);
    for cataloged in [false, true] {
        let d = f.node(20 * SEG, Selection::default());
        let ts = peer_says(&root, "z-nas", cataloged).await;
        d.set_discoverer(static_peers(&[&ts.addr]));
        d.disk_pass(&ctx()).await;
        let want = if cataloged { 20 * SEG } else { 0 };
        let ds = d.status().disk;
        assert!(
            ds.as_ref().is_some_and(|ds| ds.evictable_bytes == want),
            "root cataloged {cataloged}: status disk = {ds:?}, want evictable {want}"
        );
    }
}

/// Go's `gatedPeers`: a Discoverer that, once armed, holds the first Peers
/// call until released. It counts the calls: one for each time the fleet
/// is asked.
struct GatedPeers {
    inner: Arc<dyn Discoverer>,
    armed: AtomicBool,
    calls: AtomicI32,
    entered: CancellationToken,
    release: CancellationToken,
}

impl Discoverer for GatedPeers {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, discovery::Error>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self
                .armed
                .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.entered.cancel();
                self.release.cancelled().await;
            }
            self.inner.peers(cancel).await
        })
    }
}

fn gate(f: &DiskFleet) -> Arc<GatedPeers> {
    Arc::new(GatedPeers {
        inner: static_peers(&[f.peer.addr(), f.nas.addr()]),
        armed: AtomicBool::new(true),
        calls: AtomicI32::new(0),
        entered: CancellationToken::new(),
        release: CancellationToken::new(),
    })
}

/// A request acknowledged while eviction waits on the fleet pins what it
/// names before eviction acts.
#[tokio::test(flavor = "multi_thread")]
async fn budget_pin_during_eviction() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let d = f.node(20 * SEG, Selection::default());
    let g = gate(&f);
    d.set_discoverer(g.clone());
    let dd = d.clone();
    let task = tokio::spawn(async move {
        dd.make_room(&ctx(), vec![need("x", 10 * SEG)])
            .await
            .map(drop)
    });
    g.entered.cancelled().await;
    d.put_request(Request {
        name: "pin".into(),
        pieces: Pieces {
            model: "old".into(),
            include: vec!["a1.bin".into()],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("PutRequest");
    g.release.cancel();
    let r = task.await.expect("join");
    assert!(r.is_err(), "makeRoom fit by evicting what a request pins");
    let got = f.held("old", "a1.bin");
    assert_eq!(
        got, ALL10,
        "a1.bin, pinned during eviction: held {got}, want all"
    );
}

/// A disk pass over the budget asks the fleet once, and counts as
/// evictable what may go after eviction, with the pins of a request made
/// while the fleet was asked.
#[tokio::test(flavor = "multi_thread")]
async fn budget_evictable_after_pin_during_pass() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await; // the peer keeps a1.bin: all of it may go.
    let d = f.node(19 * SEG, Selection::default());
    let g = gate(&f);
    d.set_discoverer(g.clone());
    let dd = d.clone();
    let task = tokio::spawn(async move { dd.disk_pass(&ctx()).await });
    g.entered.cancelled().await;
    d.put_request(Request {
        name: "pin".into(),
        pieces: Pieces {
            model: "old".into(),
            ranges: vec![FileRanges {
                path: "a1.bin".into(),
                ranges: vec![br(5 * SEG, 5 * SEG)],
            }],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("PutRequest");
    g.release.cancel();
    task.await.expect("join");
    let got = f.held("old", "a1.bin");
    assert_eq!(
        got, "0111111111",
        "a1.bin: held {got}, want segment 0 evicted to fit"
    );
    let ds = d.status().disk;
    assert!(
        ds.as_ref().is_some_and(|ds| ds.evictable_bytes == 4 * SEG),
        "status disk = {ds:?}, want segments 1-4 of a1.bin evictable (5-9 are pinned)"
    );
    let n = g.calls.load(Ordering::SeqCst);
    assert_eq!(n, 1, "the pass asked the fleet {n} times, want once");
}

/// A file being written is not evicted, nor removed under the writer; a
/// segment being served is not counted as evictable.
#[tokio::test(flavor = "multi_thread")]
async fn budget_leaves_files_in_use() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let d = f.node(20 * SEG, Selection::default());
    let (_mf, fm) = f.old_file("a1.bin");
    let done = d.writing_async("old", "r1", &fm).await;
    let r = d.make_room(&ctx(), vec![need("x", 10 * SEG)]).await;
    assert!(r.is_err(), "makeRoom fit by evicting a file being written");
    let got = f.held("old", "a1.bin");
    assert_eq!(got, ALL10, "a1.bin, being written: held {got}, want all");
    drop(done);
    let _u = d.begin_use("old", "r1", &fm, 0, 3 * SEG);
    d.disk_pass(&ctx()).await;
    let ds = d.status().disk;
    assert!(
        ds.as_ref().is_some_and(|ds| ds.evictable_bytes == 7 * SEG),
        "status disk = {ds:?}, want {} evictable (3 of a1.bin's segments served)",
        7 * SEG
    );
}

/// Bytes a failed transfer left, under segments not held, are freed before
/// anything held is evicted, and count against the budget until they are.
#[tokio::test(flavor = "multi_thread")]
async fn budget_reclaims_failed_writes() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await; // nothing of "old" may be evicted.
    let (mf, fm) = f.old_file("a1.bin");
    let rs = f.st.load_state(&mf).expect("state");
    for i in 5..10 {
        // written, then dropped as a transfer failed
        rs.drop_segment(&fm, i);
    }
    f.st.save_state(&rs).expect("save state");
    let d = f.node(27 * SEG, Selection::default());
    // Dropped in memory only, its drop unsaved: it would be held again
    // after a restart, so its bytes stay.
    let mem = d.rev_state(&mf).expect("state");
    mem.drop_segment(&fm, 0);
    // Being served: the reader may still have its bytes to send.
    let _u = d.begin_use("old", "r1", &fm, 9 * SEG, 10 * SEG);
    let _room = d
        .make_room(&ctx(), vec![need("x", 10 * SEG)])
        .await
        .expect("makeRoom");
    let n = f.st.allocated().expect("allocated");
    assert_eq!(
        n,
        16 * SEG,
        "store allocates {n} bytes, want {}: segments 5-8 freed, 0 and 9 kept",
        16 * SEG
    );
    mem.mark_segment(&fm, 0, "", TRUST_MANIFEST);
    let got = f.held("old", "a1.bin");
    assert_eq!(got, "1111100000", "a1.bin: held {got}"); // as saved
}

/// Fetches of the same segment share one reservation.
#[tokio::test(flavor = "multi_thread")]
async fn budget_shared_reservation() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await;
    let d = f.node(30 * SEG, Selection::default());
    let r1 = d
        .make_room(&ctx(), vec![need("same", 10 * SEG)])
        .await
        .expect("makeRoom");
    // The first fetch has written half of it.
    let half = FileManifest {
        path: "h".into(),
        size: 5 * SEG,
        segment_size: SEG,
        ..FileManifest::default()
    };
    let hf = f.st.ensure_file("x", "r1", &half).expect("ensure file");
    hf.write_all_at(&pattern(5 * SEGU, b'h'), 0).expect("write");
    #[cfg(windows)]
    hf.sync_all().expect("sync partial file");
    drop(hf);
    let r2 = d
        .make_room(&ctx(), vec![need("same", 10 * SEG)])
        .await
        .unwrap_or_else(|e| panic!("second fetch of the same segment: {e}"));
    let r3 = d.make_room(&ctx(), vec![need("other", 10 * SEG)]).await;
    assert!(
        r3.is_err(),
        "a fetch of another segment fit over the budget"
    );
    drop(r1);
    drop(r2);
    let left = lock(&d.reserved).len();
    assert_eq!(left, 0, "reservations left after release: {left}");
}

/// Go's `TestBudgetBeforeWAN` root: a root of glm@r1 from a fake origin
/// of files, with a disk budget.
async fn wan_root(
    files: &[(&str, &[u8])],
    budget: i64,
) -> (Arc<Daemon>, FakeOrigin, tempfile::TempDir) {
    let origin = FakeOrigin::new(files).await;
    let dir = temp_dir();
    let st = Store::open(dir.path()).expect("open store");
    let mut c = config(
        "nas",
        &["root"],
        &st,
        vec![http_model("glm", "r1", &origin.ts.url)],
        wanted(&["glm"]),
        static_peers(&[]),
    );
    c.disk_budget = budget;
    (Daemon::new(c), origin, dir)
}

async fn budget_err(d: &Daemon) {
    let _ = d.reconcile(&bg()).await; // a manifest error goes to the status
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].error.contains("disk budget"),
        "status = {ms:?}, want a disk budget error"
    );
}

/// A root makes room before it downloads a revision from its origin: too
/// big.
#[tokio::test(flavor = "multi_thread")]
async fn budget_before_wan_too_big() {
    let _c = chunk1();
    let w = pattern(20 * SEGU, b'w');
    let (d, origin, _dir) = wan_root(&[("w.bin", &w)], 10 * SEG).await;
    budget_err(&d).await;
    let n = origin.bytes.load(Ordering::SeqCst);
    assert_eq!(n, 0, "origin served {n} bytes over the budget");
}

/// A root makes room in whole filesystem blocks.
#[tokio::test(flavor = "multi_thread")]
async fn budget_before_wan_blocks() {
    let _c = chunk1();
    let w = pattern(100, b'w');
    let (d, _origin, _dir) = wan_root(&[("w.bin", &w)], 100).await;
    budget_err(&d).await;
}

/// A download a root resumes needs room only for what it has still to
/// fetch.
#[tokio::test(flavor = "multi_thread")]
async fn budget_before_wan_resume() {
    let _c = chunk1();
    let (w1, w2) = (pattern(2 * SEGU, b'w'), pattern(2 * SEGU, b'W'));
    let (d, origin, dir) = wan_root(&[("w1.bin", &w1), ("w2.bin", &w2)], 4 * SEG).await;
    d.reconcile(&bg()).await.expect("Reconcile");
    // As if the node stopped before it saved the manifest.
    std::fs::remove_file(dir.path().join("manifests/glm/r1.json")).expect("remove manifest");
    let (served, manifests) = (
        origin.bytes.load(Ordering::SeqCst),
        origin.manifests.load(Ordering::SeqCst),
    );
    d.reconcile(&bg())
        .await
        .unwrap_or_else(|e| panic!("resumed download with all of it on disk: {e}"));
    assert_ne!(
        origin.manifests.load(Ordering::SeqCst),
        manifests,
        "did not download again"
    );
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "resumed download: status {ms:?}, want ready"
    );
    let n = origin.bytes.load(Ordering::SeqCst) - served;
    assert_eq!(n, 0, "resumed download fetched {n} bytes again");
}

/// When a second `make_room` joins an existing chunk reservation adding extra
/// segments and then fails over budget, dropping its `Room` must decrement
/// those per-segment refcounts so phantom disk charges do not leak.
#[tokio::test(flavor = "multi_thread")]
async fn make_room_rejected_merge_does_not_leak_segment_refcount() {
    let _c = with_chunk(10 * SEG); // put all segments in one chunk
    let w = pattern(4 * SEGU, b'm');
    let (_dir, st) = temp_store();
    let mf = Arc::new(seed_files(&st, "glm", SEG, &[("w.bin", &w)]));
    // Remove the materialized file and clear all held segments so there are no
    // unheld blocks on disk for reclaim_locked to free.
    std::fs::remove_file(st.file_path("glm", "r1", "w.bin")).expect("remove w.bin");
    let rs = Arc::new(crate::store::RevisionState::new(&mf));
    for i in 0..4 {
        rs.drop_segment(&mf.files[0], i);
    }
    st.save_state(&rs).expect("save state");
    let bs = st.block_size();
    let seg_bytes = super::reserve::round_up(SEG, bs);
    // Budget fits 1 segment, not 2.
    let mut c = config(
        "n1",
        &["peer"],
        &st,
        vec![],
        Selection::default(),
        static_peers(&[]),
    );
    c.disk_budget = seg_bytes;
    let d = Daemon::new(c);
    let rs = d.rev_state(&mf).expect("rev_state");
    let ctx = Ctx::default();

    // First reservation reserves segment 0 only -> fits.
    let needs1 = super::disk::segment_needs(&mf, &rs, 0, &[true, false, false, false], bs);
    let room1 = d.make_room(&ctx, needs1).await.expect("first room fits");
    let (_, need_after_1) = d.measure_locked().expect("measure");
    assert_eq!(need_after_1, seg_bytes);

    // Second reservation merges into the same chunk adding segment 1 -> exceeds budget.
    let needs2 = super::disk::segment_needs(&mf, &rs, 0, &[false, true, false, false], bs);
    assert!(
        d.make_room(&ctx, needs2).await.is_err(),
        "second room must be rejected over budget"
    );
    let (_, need_after_reject) = d.measure_locked().expect("measure");
    assert_eq!(
        need_after_reject, seg_bytes,
        "rejected merge leaked segment 1 into ChunkNeed: got {need_after_reject}, want {seg_bytes}"
    );

    drop(room1);
    let (_, need_after_drop) = d.measure_locked().expect("measure");
    assert_eq!(need_after_drop, 0);
}

/// With a free-space floor, a fetch evicts what the fleet keeps until the
/// filesystem's free space less the fetch stays at the floor, and keeps the
/// only copies. `/status` reports the floor and the bytes evicted so far.
#[tokio::test(flavor = "multi_thread")]
async fn min_free_evicts_only_what_the_fleet_keeps() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    // 2 segments free to begin with; fetching 10 must leave 2.
    let d = f.node_free(2 * SEG, 22 * SEG, wanted(&["new"]));
    d.reconcile(&bg()).await.expect("Reconcile");
    assert_eq!(f.held("new", "b.bin"), ALL10, "new model not fetched");
    assert_eq!(f.held("old", "a1.bin"), NONE10, "a1.bin: want evicted");
    assert_eq!(
        f.held("old", "a2.bin"),
        ALL10,
        "a2.bin: the only copy, want kept"
    );
    for _ in 0..2 {
        d.disk_pass(&ctx()).await;
        let ds = d.status().disk;
        assert!(
            ds.as_ref().is_some_and(|ds| ds.min_free_bytes == 2 * SEG
                && ds.evicted_bytes == 10 * SEG
                && ds.budget_bytes == 0),
            "status disk = {ds:?}, want floor {} and {} evicted, kept across ticks",
            2 * SEG,
            10 * SEG
        );
    }
}

/// A floor that only the sole copy of a segment could meet is not met: the
/// fetch fails and nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn min_free_never_evicts_sole_copy() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-a").await;
    let d = f.node_free(12 * SEG, 22 * SEG, wanted(&["new"]));
    let _ = d.reconcile(&bg()).await;
    let ms = d.status().models;
    assert!(
        ms.iter().any(|m| m.error.contains("min free")),
        "status = {ms:?}, want a min free error"
    );
    assert_eq!(
        f.held("old", "a2.bin"),
        ALL10,
        "a2.bin, the only copy, evicted"
    );
    assert_eq!(
        f.held("new", "b.bin").matches('1').count(),
        0,
        "fetched over the floor"
    );
}

/// Admission is exact at the floor, counts reservations of fetches in
/// flight, and frees them when they end. The node's ID is lowest, so nothing
/// of it may be evicted.
#[tokio::test(flavor = "multi_thread")]
async fn min_free_admission_edges() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await;
    // 5 segments free; the floor is 2.
    let d = f.node_free(2 * SEG, 25 * SEG, Selection::default());
    let first = d
        .make_room(&ctx(), vec![need("a", 3 * SEG)])
        .await
        .expect("3 of 5 free leaves exactly the floor");
    assert!(
        d.make_room(&ctx(), vec![need("b", SEG)]).await.is_err(),
        "a second fetch went under the floor with the first in flight"
    );
    drop(first);
    let r = d.make_room(&ctx(), vec![need("c", 3 * SEG + 1)]).await;
    assert!(r.is_err(), "one byte under the floor was admitted");
    let r = d.make_room(&ctx(), vec![need("d", 3 * SEG)]).await;
    assert!(r.is_ok(), "released room was not available again");
    assert_eq!(f.held("old", "a1.bin"), ALL10, "a1.bin evicted");
    assert_eq!(f.held("old", "a2.bin"), ALL10, "a2.bin evicted");
}

/// A fetch that joins a reservation already let in is not checked again, so
/// concurrent fetches of one chunk cannot fail each other against the floor.
#[tokio::test(flavor = "multi_thread")]
async fn min_free_joined_reservation_not_double_counted() {
    let _c = chunk1();
    let f = DiskFleet::new("spark-z").await;
    let d = f.node_free(2 * SEG, 25 * SEG, Selection::default());
    let _a = d
        .make_room(&ctx(), vec![need("a", 3 * SEG)])
        .await
        .expect("fits");
    let b = d.make_room(&ctx(), vec![need("a", 3 * SEG)]).await;
    assert!(b.is_ok(), "a fetch of the same chunk was refused");
}
