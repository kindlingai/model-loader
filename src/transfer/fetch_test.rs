//! Port of `fetch_test.go`.

use crate::store::FileAt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use super::testutil::{
    FakeFetcher, body, build_manifest_file, fetch, fetcher_func, manifest, open_fds, setup,
    sha_hex, temp_store,
};
use super::*;
use crate::source::BoxFuture;
use crate::store::{DEFAULT_SEGMENT_SIZE, FileManifest, RangeCheck, RevisionState, TRUST_ORIGIN};

fn rs_of(m: &crate::store::Manifest) -> Arc<RevisionState> {
    Arc::new(RevisionState::new(m))
}

#[tokio::test]
async fn fetch_file_single_fetcher() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"hello world".to_vec();
    let fm = build_manifest_file("a.bin", &content, content.len() as i64);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);

    let fetcher = FakeFetcher::new(&content, content.len() as i64);
    fetch(&st, &fm, &rs, vec![fetcher], Options::default())
        .await
        .expect("FetchFile");

    let got = std::fs::read(st.file_path("m", "r1", "a.bin")).expect("read");
    assert_eq!(got, content, "file content");
    assert!(
        rs.file_state(&fm).complete,
        "expected file state to be marked complete"
    );
}

#[tokio::test]
async fn fetch_file_falls_back_on_range_unavailable() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef".to_vec();
    let fm = build_manifest_file("a.bin", &content, 4);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);

    let empty = FakeFetcher::new(&content, 0);
    let full = FakeFetcher::new(&content, content.len() as i64);
    fetch(
        &st,
        &fm,
        &rs,
        vec![empty.clone(), full.clone()],
        Options::default(),
    )
    .await
    .expect("FetchFile");
    assert!(
        empty.calls() > 0,
        "expected the first fetcher to be tried at least once"
    );
    assert_eq!(full.calls(), fm.num_segments(), "full.calls");
    assert!(rs.file_state(&fm).complete, "expected complete");
}

#[tokio::test]
async fn fetch_file_resumes_without_refetching_done_segments() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef".to_vec();
    let fm = build_manifest_file("a.bin", &content, 4);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");

    // Pre-populate segment 0 on disk and mark it done, as if a previous
    // run had already fetched and verified it.
    let f = st.ensure_file("m", "r1", &fm).expect("ensure");
    f.write_all_at(&content[0..4], 0).expect("write");
    drop(f);
    let rs = rs_of(&m);
    let mut fs = rs.file_state(&fm);
    fs.segments_done[0] = true;
    rs.set_file_state(fs);

    let fetcher = FakeFetcher::new(&content, content.len() as i64);
    fetch(&st, &fm, &rs, vec![fetcher.clone()], Options::default())
        .await
        .expect("FetchFile");
    assert_eq!(
        fetcher.calls(),
        fm.num_segments() - 1,
        "segment 0 should be skipped"
    );
}

#[tokio::test]
async fn fetch_file_fails_when_no_fetcher_has_range() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"hello world".to_vec();
    let fm = build_manifest_file("a.bin", &content, content.len() as i64);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);
    let empty = FakeFetcher::new(&content, 0);
    assert!(
        fetch(&st, &fm, &rs, vec![empty], Options::default())
            .await
            .is_err(),
        "expected an error when no fetcher has the range"
    );
}

/// A peer whose pod went away: every open fails outright, the way dialing
/// a deleted pod's IP does.
struct DeadFetcher {
    calls: AtomicUsize,
}

impl Fetcher for DeadFetcher {
    fn open<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _path: &'a str,
        _offset: i64,
        _length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(Error::other(
                "dial tcp 10.244.10.68:7762: connect: no route to host",
            ))
        })
    }
}

// A source that fails outright must not fail the file while another
// source has the segment, and must not be dialed again for every later
// segment. See issue #5.
#[tokio::test]
async fn fetch_file_fails_over_from_dead_source() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef".to_vec();
    let fm = build_manifest_file("a.bin", &content, 4);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);

    let dead = Arc::new(DeadFetcher {
        calls: AtomicUsize::new(0),
    });
    let root = FakeFetcher::new(&content, content.len() as i64);
    fetch(
        &st,
        &fm,
        &rs,
        vec![dead.clone(), root.clone()],
        Options::default(),
    )
    .await
    .expect("FetchFile");
    assert_eq!(dead.calls.load(Ordering::SeqCst), 1, "dead.calls");
    assert_eq!(root.calls(), fm.num_segments(), "root.calls");
    assert!(rs.file_state(&fm).complete, "expected complete");
}

// A zero-length file has no segments, so a peer must create it empty
// without asking any source for a segment. See issue #1.
#[tokio::test]
async fn fetch_file_zero_length() {
    let _s = setup();
    let (_d, st) = temp_store();
    let fm = build_manifest_file("pkg/__init__.py", &[], DEFAULT_SEGMENT_SIZE);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);

    let fetcher = FakeFetcher::new(&[], 0);
    fetch(&st, &fm, &rs, vec![fetcher.clone()], Options::default())
        .await
        .expect("FetchFile");
    assert_eq!(fetcher.calls(), 0, "want 0 for a zero-length file");
    let md = std::fs::metadata(st.file_path("m", "r1", "pkg/__init__.py")).expect("stat");
    assert_eq!(md.len(), 0, "file size");
    assert!(rs.file_state(&fm).complete, "expected complete");
}

#[tokio::test]
async fn fetch_file_detects_corruption() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"hello world".to_vec();
    let fm = build_manifest_file("a.bin", &content, content.len() as i64);
    let m = manifest(vec![fm.clone()]);
    st.save_manifest(&m).expect("save manifest");
    let rs = rs_of(&m);
    let corrupt = FakeFetcher::new(b"goodbye worl", content.len() as i64);
    assert!(
        fetch(&st, &fm, &rs, vec![corrupt], Options::default())
            .await
            .is_err(),
        "expected an error when the fetched bytes fail hash verification"
    );
}

#[tokio::test]
async fn fetch_file_already_complete() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"hello world".to_vec();
    let fm = build_manifest_file("a.bin", &content, content.len() as i64);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let mut fs = rs.file_state(&fm);
    fs.complete = true;
    rs.set_file_state(fs);
    // No fetchers at all: it must return at once.
    fetch(&st, &fm, &rs, vec![], Options::default())
        .await
        .expect("FetchFile on already-complete file");
}

// A partial fetch of non-adjacent segments leaves a sparse file at full
// size with each fetched segment at its own offset, and the rest
// unwritten. Fetching more segments later resumes without refetching what
// is held, and the file is checked whole and marked complete only once
// every segment is held.
#[tokio::test]
async fn fetch_file_partial_non_adjacent_segments() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content: Vec<u8> = (0..50).map(|i| b'a' + (i % 26) as u8).collect();
    let fm = build_manifest_file("w.bin", &content, 10); // five segments
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let fetcher = FakeFetcher::new(&content, content.len() as i64);

    let need = vec![true, false, false, true, false];
    let opts = Options {
        need: Some(need.clone()),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![fetcher.clone()], opts)
        .await
        .expect("FetchFile");
    assert_eq!(fetcher.calls(), 2, "one per needed segment");
    let got = std::fs::read(st.file_path("m", "r1", "w.bin")).expect("read");
    assert_eq!(got.len(), content.len(), "file is not the full size");
    for i in 0..got.len() {
        let in_held = i < 10 || (30..40).contains(&i);
        if in_held {
            assert_eq!(got[i], content[i], "byte {i}");
        } else {
            assert_eq!(got[i], 0, "byte {i}: want a hole");
        }
    }
    let fs = rs.file_state(&fm);
    assert!(
        !fs.complete && fs.segments_done == need,
        "state = {fs:?}, want segments 0 and 3 done, not complete"
    );

    // A restart: state comes back from disk, and the rest is needed now.
    let rs = Arc::new(st.load_state(&m).expect("load state"));
    fetcher.calls.store(0, Ordering::SeqCst);
    fetch(&st, &fm, &rs, vec![fetcher.clone()], Options::default())
        .await
        .expect("FetchFile (rest)");
    assert_eq!(fetcher.calls(), 3, "only the missing segments on resume");
    assert!(
        rs.file_state(&fm).complete,
        "file not complete once every segment is held"
    );
    let got = std::fs::read(st.file_path("m", "r1", "w.bin")).expect("read");
    assert_eq!(got, content, "file content mismatch after resume");
}

// A need that is already held fetches nothing, even with no sources.
#[tokio::test]
async fn fetch_file_partial_already_held() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'z'; 30];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let mut fs = rs.file_state(&fm);
    fs.segments_done[1] = true;
    rs.set_file_state(fs);
    let opts = Options {
        need: Some(vec![false, true, false]),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![], opts).await.expect("FetchFile");
}

// Every segment held but the file not yet marked complete (a crash before
// the whole-file check was saved): the check runs with no sources at all.
#[tokio::test]
async fn fetch_file_all_held_checks_whole_without_sources() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'k'; 25];
    let fm = build_manifest_file("w.bin", &content, 10);
    let f = st.ensure_file("m", "r1", &fm).expect("ensure");
    f.write_all_at(&content, 0).expect("write");
    drop(f);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let mut fs = rs.file_state(&fm);
    fs.segments_done = vec![true, true, true];
    rs.set_file_state(fs);
    let opts = Options {
        need: Some(vec![false, true, false]),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![], opts).await.expect("FetchFile");
    assert!(rs.file_state(&fm).complete, "file not marked complete");
}

// A source that sends more than the segment must not write past it into a
// neighbouring segment, and is dropped for the next source.
#[tokio::test]
async fn fetch_file_source_sends_too_much() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdefghij".to_vec();
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let good = FakeFetcher::new(&content, content.len() as i64);
    let c = content.clone();
    let over = fetcher_func(move |_ctx, _path, offset, length| {
        let mut b = c[offset as usize..(offset + length) as usize].to_vec();
        b.push(b'X');
        Box::pin(async move { Ok(Fetched::new(body(b))) })
    });
    let opts = Options {
        need: Some(vec![true, false]),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![over, good.clone()], opts)
        .await
        .expect("FetchFile");
    let got = std::fs::read(st.file_path("m", "r1", "w.bin")).expect("read");
    assert_eq!(
        got[10], 0,
        "byte 10 = {}: the extra byte landed in the next segment",
        got[10]
    );
    assert_eq!(
        good.calls(),
        1,
        "good source calls, want 1 after the bad one was dropped"
    );
}

// Order picks the sources per segment, and a source it leaves out is not
// tried for that segment.
#[tokio::test]
async fn fetch_file_order_per_segment() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'o'; 40];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let a = FakeFetcher::new(&content, 40);
    let b = FakeFetcher::new(&content, 40);
    let opts = Options {
        order: Some(Arc::new(|i| if i % 2 == 0 { vec![0] } else { vec![1] })),
        limit: Some(Arc::new(Limiter::new(2))),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![a.clone(), b.clone()], opts)
        .await
        .expect("FetchFile");
    assert!(
        a.calls() == 2 && b.calls() == 2,
        "calls = {}, {}; want 2 each",
        a.calls(),
        b.calls()
    );
    assert!(rs.file_state(&fm).complete, "file not complete");
}

// A file queued behind a full transfer limit has no descriptor open.
#[tokio::test]
async fn fetch_file_opens_only_with_a_slot() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b's'; 20];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let slots = Arc::new(Limiter::new(1));
    slots.acquire(&Ctx::default(), 0).await.expect("acquire"); // taken by another transfer
    let (ctx, _g) = Ctx::default().with_timeout(Duration::from_millis(100));
    let opts = Options {
        limit: Some(slots),
        ..Options::default()
    };
    let fetchers: Vec<Arc<dyn Fetcher>> = vec![FakeFetcher::new(&content, 20)];
    let err = fetch_file(&ctx, &st, "m", "r1", &fm, &rs_of(&m), &fetchers, &opts).await;
    let err = err.expect_err("FetchFile = ok, want the context error");
    assert!(err.is_context(), "err = {err}, want the context's");
    assert!(
        !st.file_path("m", "r1", "w.bin").exists(),
        "destination exists while waiting for a slot"
    );
}

// Between segments, while waiting for a slot again, a file holds no open
// descriptor: segment transfers close it as they finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fetch_file_closes_between_segments() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'c'; 20];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let dest = st.file_path("m", "r1", "w.bin");
    let before = open_fds(&dest);
    let slots = Arc::new(Limiter::new(1));
    let stolen = Arc::new(tokio::sync::Notify::new());
    let once = Arc::new(Once::new());
    let steal = {
        let (slots, stolen, once, c) = (
            Arc::clone(&slots),
            Arc::clone(&stolen),
            Arc::clone(&once),
            content.clone(),
        );
        fetcher_func(move |_ctx, _path, offset, length| {
            // After the first segment, take the slot as soon as the worker
            // gives it back, so the worker waits for it.
            once.call_once(|| {
                let (slots, stolen) = (Arc::clone(&slots), Arc::clone(&stolen));
                tokio::spawn(async move {
                    let _ = slots.acquire(&Ctx::default(), 0).await;
                    stolen.notify_one();
                });
            });
            let b = c[offset as usize..(offset + length) as usize].to_vec();
            Box::pin(async move { Ok(Fetched::new(body(b))) })
        })
    };
    let done = tokio::spawn({
        let (st, fm, slots) = (st.clone(), fm.clone(), Arc::clone(&slots));
        async move {
            let opts = Options {
                limit: Some(slots),
                ..Options::default()
            };
            fetch(&st, &fm, &rs_of(&m), vec![steal], opts).await
        }
    });
    stolen.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await; // let the worker reach the slot wait
    let got = open_fds(&dest);
    slots.release();
    done.await.expect("task").expect("FetchFile");
    assert!(
        got <= before,
        "{got} descriptors of the file open while waiting for a slot, want at most {before}"
    );
}

// A file whose segments match the manifest's segment hashes but whose
// whole sha256 does not is not served, and is not hashed again each pass.
#[tokio::test]
async fn finish_file_whole_failed_not_served() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'f'; 20];
    let mut fm = build_manifest_file("w.bin", &content, 10);
    fm.sha256 = "0".repeat(64);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let src = FakeFetcher::new(&content, 20);
    assert!(
        fetch(&st, &fm, &rs, vec![src.clone()], Options::default())
            .await
            .is_err(),
        "FetchFile = ok with a contradictory whole-file sha256"
    );
    let fs = rs.file_state(&fm);
    assert!(
        fs.whole_failed && fs.ready_ranges(&fm).is_empty(),
        "state {fs:?}: ready ranges {:?}, want none",
        fs.ready_ranges(&fm)
    );
    src.calls.store(0, Ordering::SeqCst);
    let r = fetch(&st, &fm, &rs, vec![src.clone()], Options::default()).await;
    assert!(
        r.is_err() && src.calls() == 0,
        "second FetchFile = {r:?} after {} calls, want the same failure and no fetch",
        src.calls()
    );
}

// A check that drops a segment is seen by the next check of the same
// segment: the second cannot pass on the bytes the first threw away.
#[tokio::test]
async fn apply_checks_sees_earlier_drop() {
    let _s = setup();
    let (_d, st) = temp_store();
    let held = b"xxbb";
    let fm = FileManifest {
        path: "w.bin".into(),
        size: 4,
        segment_size: 4,
        ..FileManifest::default()
    };
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let f = st.ensure_file("m", "r1", &fm).expect("ensure");
    f.write_all_at(held, 0).expect("write");
    rs.mark_segment(&fm, 0, &sha_hex(held), TRUST_ORIGIN);
    let checks = [
        RangeCheck {
            offset: 0,
            length: 2,
            xxh64: crate::xxh64::sum64(b"aa"),
        },
        RangeCheck {
            offset: 2,
            length: 2,
            xxh64: crate::xxh64::sum64(b"bb"),
        },
    ];
    let err = apply_checks(&f, &fm, &rs, &checks).expect_err("ApplyChecks = ok with a bad range");
    assert!(err.is(ErrorKind::CheckFailed), "err = {err}");
    assert!(
        !rs.file_state(&fm).has_checked(&checks[1]),
        "the second check was recorded against dropped bytes"
    );
}

// The fetch_file future can be spawned (it is Send).
#[test]
fn fetch_file_is_send() {
    fn assert_send<T: Send>(_: &T) {}
    let (_d, st) = temp_store();
    let fm = FileManifest::default();
    let rs = Arc::new(RevisionState::new(&manifest(vec![])));
    let (ctx, opts) = (Ctx::default(), Options::default());
    let fetchers: Vec<Arc<dyn Fetcher>> = Vec::new();
    let f = fetch_file(&ctx, &st, "m", "r1", &fm, &rs, &fetchers, &opts);
    assert_send(&f);
}

// When opts.wait is cancelled while self.ctx is uncancelled (pull-through),
// workers exit on acquire error without launching new transfers even if slots
// are free.
#[tokio::test]
async fn worker_stops_on_canceled_wait_without_fetching() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef";
    let fm = build_manifest_file("a.bin", content, 4);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let src = FakeFetcher::new(content, content.len() as i64);
    let lim = Arc::new(Limiter::new(2));
    let wait = Ctx::default();
    wait.cancel.cancel();
    let opts = Options {
        limit: Some(lim),
        wait: Some(wait),
        ..Options::default()
    };
    let err = fetch(&st, &fm, &rs, vec![src.clone()], opts)
        .await
        .expect_err("cancelled wait must fail");
    assert!(err.is_context(), "err = {err}");
    assert_eq!(
        src.calls(),
        0,
        "worker started {} fetches after wait was cancelled",
        src.calls()
    );
}

#[tokio::test]
async fn fetch_invokes_on_progress_as_segments_land() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef";
    let fm = build_manifest_file("a.bin", content, 4);
    let m = manifest(vec![fm.clone()]);
    let rs = rs_of(&m);
    let src_a = FakeFetcher::new(content, content.len() as i64);
    let src_b = FakeFetcher::new(content, content.len() as i64);
    let seen = Arc::new(Mutex::new(Vec::<i64>::new()));
    let seen_cb = seen.clone();
    let rs_cb = rs.clone();
    let m_cb = m.clone();
    // Alternate fetchers per segment so each segment flushes separately.
    let opts = Options {
        order: Some(Arc::new(|seg| vec![seg % 2])),
        on_progress: Some(Arc::new(move || {
            seen_cb.lock().unwrap().push(rs_cb.bytes_done(&m_cb));
        })),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![src_a, src_b], opts)
        .await
        .expect("fetch");
    let snapshots = seen.lock().unwrap().clone();
    assert!(
        snapshots.len() >= 2,
        "expected multiple progress callbacks as segments landed, got {snapshots:?}"
    );
    assert_eq!(snapshots.last().copied(), Some(content.len() as i64));
}
