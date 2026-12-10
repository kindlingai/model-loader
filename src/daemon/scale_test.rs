//! Port of `scale_test.go`. Scale tests from the review of #30: the
//! release's shape in memory (230 width files of ~3.57 GB in 64 KiB
//! segments, ~12.5M segments) with one rank's halves held, timing daemon
//! operations that run often.
//!
//! Go reads the heap from `runtime.MemStats`; here a counting global
//! allocator (test builds only) keeps the same two numbers: bytes live
//! (`HeapAlloc`) and bytes ever allocated (`TotalAlloc`). Nextest runs each
//! test in a process of its own, so they count this test only.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::disk::{SpaceNeed, held_chunks, segment_needs};
use super::testutil::*;
use super::{Daemon, lock};
use crate::catalog::{ByteRange, Catalog, FileRanges, Pieces, SegmentSizeRule};
use crate::request::{self, Request};
use crate::server::STATE_READY;
use crate::store::{DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, RevisionState, Store};
use crate::transfer::{Ctx, PeerClient};
use crate::want;

/// Counts what the process allocates (Go's `runtime.MemStats`).
struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);
static TOTAL: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call is passed on to System unchanged; only counters are
// added.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Ordering::Relaxed);
        TOTAL.fetch_add(l.size() as u64, Ordering::Relaxed);
        // SAFETY: as System.alloc.
        unsafe { System.alloc(l) }
    }

    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Ordering::Relaxed);
        TOTAL.fetch_add(l.size() as u64, Ordering::Relaxed);
        // SAFETY: as System.alloc_zeroed.
        unsafe { System.alloc_zeroed(l) }
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as i64, Ordering::Relaxed);
        // SAFETY: as System.dealloc.
        unsafe { System.dealloc(p, l) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_add(new as i64 - l.size() as i64, Ordering::Relaxed);
        TOTAL.fetch_add(new as u64, Ordering::Relaxed);
        // SAFETY: as System.realloc.
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Whether took is over bound. Debug builds are many times slower,
/// so, as Go does under the race detector, only release builds (`cargo
/// nextest run --cargo-profile release`) check time; memory is checked in
/// both.
fn over(took: Duration, bound: Duration) -> bool {
    !cfg!(debug_assertions) && took > bound
}

/// Go's `rbHeap`: bytes live.
fn rb_heap() -> i64 {
    LIVE.load(Ordering::Relaxed)
}

/// How long fn takes and how many MB it allocates (Go's `allocs`).
fn allocs<R>(f: impl FnOnce() -> R) -> (R, Duration, f64) {
    let before = TOTAL.load(Ordering::Relaxed);
    let t0 = Instant::now();
    let r = f();
    let took = t0.elapsed();
    let mb = (TOTAL.load(Ordering::Relaxed) - before) as f64 / 1e6;
    (r, took, mb)
}

const RB_FILES: usize = 230;
const RB_FILE_SIZE: i64 = 3_570_000_000;
const RB_SEG_SIZE: i64 = 64 << 10;

/// Go's `rbManifest`: the release, 230 width files of 64 KiB segments, no
/// segment hashes (a root's pull-through manifest).
fn rb_manifest() -> Arc<Manifest> {
    Arc::new(Manifest {
        model: "glm".into(),
        revision: "r1".into(),
        files: (0..RB_FILES)
            .map(|i| FileManifest {
                path: format!("experts/layer-{:03}.k{}.safetensors", i / 3, 2 + i % 3),
                size: RB_FILE_SIZE,
                segment_size: RB_SEG_SIZE,
                sha256: "0".repeat(64),
                ..FileManifest::default()
            })
            .collect(),
        ..Manifest::default()
    })
}

/// Go's `rbState`: one rank's halves at TP=4 (every fourth run of three
/// segments) of every file, with file 0 held whole.
fn rb_state(m: &Manifest) -> Arc<RevisionState> {
    let rs = RevisionState::new(m);
    for (fi, fm) in m.files.iter().enumerate() {
        let mut fs = rs.file_state(fm);
        for (i, d) in fs.segments_done.iter_mut().enumerate() {
            *d = fi == 0 || (i / 3) % 4 == 0;
        }
        fs.complete = fi == 0;
        fs.used = vec![0; fm.num_chunks()];
        rs.set_file_state(fs);
    }
    Arc::new(rs)
}

/// Go's `rbDaemon`, as node id with roles, finding peers.
fn rb_daemon(
    st: &Store,
    m: &Manifest,
    rs: &Arc<RevisionState>,
    id: &str,
    roles: &[&str],
    peers: &[&str],
) -> (Arc<Daemon>, tempfile::TempDir) {
    let mut model = unused_model("glm");
    model.segment_sizes = vec![SegmentSizeRule {
        path: "experts/*".into(),
        size: RB_SEG_SIZE,
    }];
    let dir = temp_dir();
    let (reqs, _) = request::Registry::open(dir.path()).expect("open requests");
    let mut c = config(
        id,
        roles,
        st,
        vec![model],
        Default::default(),
        static_peers(peers),
    );
    c.requests = Some(reqs);
    c.disk_budget = 1 << 50;
    let d = Daemon::new(c);
    lock(&d.states).insert(want::key(&m.model, &m.revision), rs.clone());
    (d, dir)
}

/// Go's `useMuProbe`: how long fn takes, and the longest d.use_keys (what
/// every blob request's begin_use takes) is blocked while it runs.
fn use_mu_probe<R>(d: &Arc<Daemon>, f: impl FnOnce() -> R) -> (R, Duration, Duration) {
    let stop = Arc::new(AtomicBool::new(false));
    let (dd, s) = (d.clone(), stop.clone());
    let probe = std::thread::spawn(move || {
        let mut max = Duration::ZERO;
        while !s.load(Ordering::SeqCst) {
            let t0 = Instant::now();
            drop(dd.use_keys(vec!["probe".into()]));
            max = max.max(t0.elapsed());
            std::thread::sleep(Duration::from_millis(1));
        }
        max
    });
    let t0 = Instant::now();
    let r = f();
    let took = t0.elapsed();
    stop.store(true, Ordering::SeqCst);
    let blocked = probe.join().expect("probe");
    (r, took, blocked)
}

#[tokio::test(flavor = "multi_thread")]
async fn scale_reservations() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let (_sd, st) = temp_store();
    let m = rb_manifest();
    let rs = Arc::new(RevisionState::new(&m)); // nothing held: a node about to fetch a whole rank's worth
    st.save_manifest(&m).expect("save manifest");
    let (d, _rd) = rb_daemon(&st, &m, &rs, "nas", &["root"], &[]);
    // A request for one rank's halves of every width file: every fourth
    // run of three segments.
    let before = rb_heap();
    let t0 = Instant::now();
    let mut needs: Vec<SpaceNeed> = Vec::new();
    let mut total = 0;
    for (fi, fm) in m.files.iter().enumerate() {
        let segs: Vec<bool> = (0..fm.num_segments()).map(|i| (i / 3) % 4 == 0).collect();
        total += segs.iter().filter(|s| **s).count();
        needs.extend(segment_needs(&m, &rs, fi, &segs, 4096));
    }
    let built = t0.elapsed();
    let heap_mb = (rb_heap() - before) / 1_000_000;
    let n_needs = needs.len();
    let _disk = d.disk_mu.lock().await;
    d.reserve(needs);
    let t0 = Instant::now();
    const K: u32 = 5;
    for _ in 0..K {
        d.fits_locked();
    }
    let fits = t0.elapsed() / K;
    eprintln!(
        "{total} reserved segments in {n_needs} chunkNeeds: built in {built:?}, {heap_mb} MB of heap; fitsLocked takes {fits:?} (once per batch of victims)"
    );
    let mut errs = Vec::new();
    if over(fits, Duration::from_millis(20)) {
        errs.push(format!(
            "fitsLocked takes {fits:?} with one rank's reservations held: too slow"
        ));
    }
    if heap_mb > 64 {
        errs.push(format!(
            "reservations take {heap_mb} MB of heap for {total} segments"
        ));
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
}

/// Evicting every chunk of a file saves the state once, and blob requests
/// (d.use_keys) are not held up while it does.
#[tokio::test(flavor = "multi_thread")]
async fn scale_evict_batch() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let (_sd, st) = temp_store();
    let m = rb_manifest();
    let rs = rb_state(&m);
    st.save_manifest(&m).expect("save manifest");
    let (d, _rd) = rb_daemon(&st, &m, &rs, "nas", &["root"], &[]);
    drop(
        st.ensure_file(&m.model, &m.revision, &m.files[0])
            .expect("ensure file"),
    );
    let vs = held_chunks(&m, &rs, 0, None);
    let ((n, errs), took, blocked) = use_mu_probe(&d, || d.evict_batch_n(&vs));
    assert!(
        n == vs.len() && errs.is_empty(),
        "evicted {n} of {}: {errs:?}",
        vs.len()
    );
    eprintln!(
        "evicting {} chunks in one batch took {took:?}; d.use blocked up to {blocked:?}",
        vs.len()
    );
    assert!(
        !over(took, Duration::from_secs(2)) && !over(blocked, Duration::from_millis(50)),
        "evicting {} chunks took {took:?}, d.use blocked {blocked:?}",
        vs.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn scale_request_status() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let (_sd, st) = temp_store();
    let m = rb_manifest();
    let rs = rb_state(&m);
    st.save_manifest(&m).expect("save manifest");
    let (d, _rd) = rb_daemon(&st, &m, &rs, "nas", &["root"], &[]);
    // One rank's halves of every width file, as gr8 asks: a few hundred
    // ranges per file.
    let fr: Vec<FileRanges> = m
        .files
        .iter()
        .map(|fm| {
            let mut ranges = Vec::new();
            let mut off = 0;
            while off + 3 * RB_SEG_SIZE <= fm.size && ranges.len() < 200 {
                ranges.push(ByteRange {
                    offset: off,
                    length: 3 * RB_SEG_SIZE,
                    ..ByteRange::default()
                });
                off += 12 * RB_SEG_SIZE;
            }
            FileRanges {
                path: fm.path.clone(),
                ranges,
            }
        })
        .collect();
    let mut r = Request {
        name: "rank0".into(),
        pieces: Pieces {
            model: "glm".into(),
            revision: "r1".into(),
            ranges: fr,
            ..Pieces::default()
        },
        ..Request::default()
    };
    let cat: Arc<Catalog> = d.catalog();
    request::resolve(&cat, &mut r).expect("Resolve");
    d.requests
        .as_ref()
        .expect("requests")
        .put(r.clone())
        .expect("Put");
    d.request_status_of(r.clone()); // warm
    const K: u32 = 5;
    let (_, took, alloc_mb) = allocs(|| {
        for _ in 0..K {
            let st = d.request_status_of(r.clone());
            assert_eq!(
                st.state, STATE_READY,
                "state {} ({}), want ready",
                st.state, st.error
            );
        }
    });
    let per = took / K;
    let alloc_mb = alloc_mb / K as f64;
    eprintln!(
        "requestStatus: {per:?} and {alloc_mb:.0} MB allocated per call; 8 ranks waiting poll it 32x/s: {:?} of CPU and {:.1} GB/s of garbage",
        per * 32,
        alloc_mb * 32.0 / 1e3
    );
    assert!(
        !over(per, Duration::from_millis(20)) && alloc_mb <= 20.0,
        "requestStatus costs {per:?} / {alloc_mb:.0} MB per call at release scale"
    );
}

/// Go's `rbPeer`: serves rs as a plain peer with node ID id, and counts
/// the bytes and number of its /segments answers.
async fn rb_peer(
    st: &Store,
    m: &Manifest,
    rs: &Arc<RevisionState>,
    id: &str,
) -> (
    TestServer,
    Arc<AtomicI64>,
    Arc<AtomicI64>,
    tempfile::TempDir,
) {
    let (p, dir) = rb_daemon(st, m, rs, id, &["peer"], &[]);
    let srv = daemon_server(st, &p, false, false);
    let (body, asks) = (Arc::new(AtomicI64::new(0)), Arc::new(AtomicI64::new(0)));
    let (b, a) = (body.clone(), asks.clone());
    let ts = serve(handler(move |req| {
        let (srv, b, a) = (srv.clone(), b.clone(), a.clone());
        Box::pin(async move {
            let segments = req.uri.path().starts_with("/segments/");
            let r = srv.serve_http(req).await;
            if segments {
                a.fetch_add(1, Ordering::SeqCst);
                let n = r.body_bytes().expect("a /segments answer is whole").len();
                b.fetch_add(n as i64, Ordering::SeqCst);
            }
            r
        })
    }))
    .await;
    (ts, body, asks, dir)
}

/// A peer holding one rank's halves of the release answers /segments in a
/// few MB, and reading it is cheap.
#[tokio::test(flavor = "multi_thread")]
async fn scale_segments() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let (_sd, st) = temp_store();
    let m = rb_manifest();
    let rs = rb_state(&m);
    st.save_manifest(&m).expect("save manifest");
    let (ts, body, _, _pd) = rb_peer(&st, &m, &rs, "spark-01").await;
    let ctx = Ctx::new(CancellationToken::new());
    // Built first: loading the system roots is not the request's cost.
    let pc = PeerClient::new(None);
    let before = TOTAL.load(Ordering::Relaxed);
    let t0 = Instant::now();
    let resp = pc.segments(&ctx, &ts.addr, &m.model, &m.revision).await;
    let took = t0.elapsed();
    let alloc_mb = (TOTAL.load(Ordering::Relaxed) - before) as f64 / 1e6;
    let resp = match resp {
        Ok(r) if r.valid(&m) => r,
        r => panic!("segments: {:?} (valid false)", r.err()),
    };
    for (fi, fm) in m.files[..2].iter().enumerate() {
        for i in 0..2 * fm.chunk_segments() {
            let got = resp.files[&fm.path].has(i as i64);
            assert_eq!(
                got,
                fi == 0 || (i / 3) % 4 == 0,
                "file {fi} segment {i}: held {got}"
            );
        }
    }
    let mb = body.load(Ordering::SeqCst) as f64 / 1e6;
    eprintln!("/segments for one rank's halves: {mb:.1} MB, {took:?}, {alloc_mb:.0} MB allocated");
    assert!(
        mb <= 4.0 && !over(took, Duration::from_secs(1)) && alloc_mb <= 32.0,
        "/segments is {mb:.1} MB, takes {took:?} and allocates {alloc_mb:.0} MB at release scale"
    );
}

/// A plain peer lists what it may evict of one rank's halves, nothing
/// pinned and a peer with a lower ID holding the same, without a list of
/// every segment; a disk pass asks each peer once.
#[tokio::test(flavor = "multi_thread")]
async fn scale_victims() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let (_sd, st) = temp_store();
    let m = rb_manifest();
    let rs = rb_state(&m);
    st.save_manifest(&m).expect("save manifest");
    let (ts, _, asks, _pd) = rb_peer(&st, &m, &rs, "spark-01").await;
    let (d, _dd) = rb_daemon(&st, &m, &rs, "spark-02", &["peer"], &[&ts.addr]);
    let ctx = Ctx::new(CancellationToken::new());
    let before = TOTAL.load(Ordering::Relaxed);
    let t0 = Instant::now();
    let vs = d.victims(&ctx, None).await.expect("victims");
    let took = t0.elapsed();
    let alloc_mb = (TOTAL.load(Ordering::Relaxed) - before) as f64 / 1e6;
    let bytes: i64 = vs.iter().map(|v| v.bytes).sum();
    assert_eq!(
        bytes,
        rs.bytes_done(&m),
        "victims: {bytes} bytes, want all held"
    );
    eprintln!(
        "victims: {} chunks, {took:?}, {alloc_mb:.0} MB allocated (with the peer's answer)",
        vs.len()
    );
    let mut errs = Vec::new();
    if over(took, Duration::from_secs(2)) || alloc_mb > 64.0 {
        errs.push(format!(
            "victims takes {took:?} and allocates {alloc_mb:.0} MB at release scale"
        ));
    }
    // A disk pass counts what could be evicted, after evicting if it is
    // over the budget. Either asks the peer once.
    for over in [false, true] {
        let mut want = bytes;
        let d = if over {
            // The peer's ID is higher: nothing may go. (Go renames the
            // node; here a node of that name takes over its state.)
            let (d, dd) = rb_daemon(&st, &m, &rs, "spark-00", &["peer"], &[&ts.addr]);
            let budget = d.disk_budget;
            d.reserve(vec![SpaceNeed {
                key: "fetch".into(),
                remaining: Arc::new(move || 2 * budget),
                chunk: None,
            }]);
            want = 0;
            (d, Some(dd))
        } else {
            (d.clone(), None)
        };
        asks.store(0, Ordering::SeqCst);
        d.0.disk_pass(&ctx).await;
        let n = asks.load(Ordering::SeqCst);
        if n != 1 {
            errs.push(format!(
                "over budget {over}: a disk pass asked the peer {n} times, want once"
            ));
        }
        let ds = d.0.status().disk;
        if !ds.as_ref().is_some_and(|ds| ds.evictable_bytes == want) {
            errs.push(format!(
                "over budget {over}: status disk {ds:?}, want {want} evictable"
            ));
        }
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
}
