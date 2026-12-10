//! Port of `pipeline_test.go` and `pipeline_linux_test.go`.

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::stats::SegmentHasher;
use super::testutil::{
    FakeFetcher, Gate, body, build_manifest_file, fetch, fetcher_func, hook_sync, manifest, setup,
    temp_store,
};
use super::*;
use crate::store::RevisionState;

// A transfer gives its slot back before it syncs what it wrote, so a slow
// store sync does not hold the source idle: the next segment is fetched
// while the first one syncs (#49).
#[tokio::test]
async fn fetch_file_syncs_outside_the_slot() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'y'; 20];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let rs = Arc::new(RevisionState::new(&m));
    let release = Arc::new(Gate::default());
    let syncing = Arc::new(AtomicI32::new(0));
    hook_sync({
        let (release, syncing) = (Arc::clone(&release), Arc::clone(&syncing));
        move |f| {
            if syncing.fetch_add(1, Ordering::SeqCst) == 0 {
                release.wait(); // the first sync takes until the second segment is fetched
            }
            f.sync_all()
        }
    });
    let opened = Arc::new(AtomicI32::new(0));
    let src = {
        let (release, opened, c) = (Arc::clone(&release), Arc::clone(&opened), content.clone());
        fetcher_func(move |_ctx, _path, offset, length| {
            if opened.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                release.open();
            }
            let b = c[offset as usize..(offset + length) as usize].to_vec();
            Box::pin(async move { Ok(Fetched::new(body(b))) })
        })
    };
    let opts = Options {
        limit: Some(Arc::new(Limiter::new(1))),
        flush: Some(Arc::new(Limiter::new(1))),
        ..Options::default()
    };
    let r = tokio::time::timeout(
        Duration::from_secs(5),
        fetch(&st, &fm, &rs, vec![src], opts),
    )
    .await;
    match r {
        Ok(r) => r.expect("FetchFile"),
        Err(_) => {
            release.open();
            panic!(
                "the second segment was not fetched while the first one synced: the slot is held across the sync"
            );
        }
    }
    assert!(rs.file_state(&fm).complete, "file not complete");
}

// A store slower than the sources holds them back: no more transfers sync
// at once than Flush has slots.
#[tokio::test]
async fn fetch_file_flush_bound() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'z'; 80];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let counts = Arc::new(Mutex::new((0, 0))); // in, most
    hook_sync({
        let counts = Arc::clone(&counts);
        move |f| {
            {
                let mut c = counts.lock().expect("lock");
                c.0 += 1;
                c.1 = c.1.max(c.0);
            }
            std::thread::sleep(Duration::from_millis(10));
            counts.lock().expect("lock").0 -= 1;
            f.sync_all()
        }
    });
    let opts = Options {
        limit: Some(Arc::new(Limiter::new(4))),
        flush: Some(Arc::new(Limiter::new(1))),
        ..Options::default()
    };
    let rs = Arc::new(RevisionState::new(&m));
    fetch(&st, &fm, &rs, vec![FakeFetcher::new(&content, 80)], opts)
        .await
        .expect("FetchFile");
    let most = counts.lock().expect("lock").1;
    assert_eq!(most, 1, "{most} syncs at once, want at most 1");
}

// Stats adds up each transfer's bytes and stages, and take starts it over.
#[tokio::test]
async fn fetch_file_stats() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'q'; 30];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let stats = Arc::new(Stats::default());
    let opts = Options {
        limit: Some(Arc::new(Limiter::new(2))),
        stats: Some(Arc::clone(&stats)),
        ..Options::default()
    };
    let rs = Arc::new(RevisionState::new(&m));
    fetch(&st, &fm, &rs, vec![FakeFetcher::new(&content, 30)], opts)
        .await
        .expect("FetchFile");
    let s = stats.take();
    assert!(
        s.transfers == 3 && s.bytes == 30,
        "stats {s:?}, want 3 transfers of 30 bytes"
    );
    assert!(!s.sync.is_zero(), "stats {s:?}: no sync time");
    let s = stats.take();
    assert!(
        s.transfers == 0 && s.bytes == 0,
        "after take: {s:?}, want zero"
    );
}

// A run's segments are hashed one by one as they stream in, however the
// writes fall across their boundaries.
#[test]
fn segment_hasher() {
    let content = b"0123456789abcdefghijKLMNO";
    let fm = build_manifest_file("w.bin", content, 10);
    let stats = Arc::new(Stats::default());
    for step in [1, 3, 7, 10, 25] {
        let mut h = SegmentHasher::new(&fm, 1, 2, &stats);
        for p in content[10..].chunks(step) {
            h.write(p);
        }
        let sums = h.done().expect("done");
        assert_eq!(sums.len(), 2, "step {step}: sums");
        for (j, sum) in sums.iter().enumerate() {
            assert_eq!(
                hex::encode(sum),
                fm.segment_sha256[1 + j],
                "step {step}: segment {}",
                1 + j
            );
        }
    }
    let mut h = SegmentHasher::new(&fm, 0, 2, &stats);
    h.write(&content[..15]);
    assert!(h.done().is_none(), "done() of a run cut short is not None");
}

/// Fetches a file of `n` segments of `size` bytes through `slots` pull
/// slots from a source whose transfer takes `took`, onto a store whose
/// sync takes `took`, and returns `(got, ideal)` in bytes a second.
///
/// `ideal` is derived from the actual transfer and sync sleep durations
/// delivered by the OS rather than nominal `took`, so host timer coalescing
/// does not skew the pipelining ratio.
async fn throughput(n: usize, size: i64, slots: usize, took: Duration) -> (f64, f64) {
    let (_d, st) = temp_store();
    let content = vec![b't'; n * size as usize];
    let fm = build_manifest_file("w.bin", &content, size);
    let m = manifest(vec![fm.clone()]);
    let sync_ns = Arc::new(AtomicU64::new(0));
    hook_sync({
        let sync_ns = Arc::clone(&sync_ns);
        move |_| {
            let t = Instant::now();
            std::thread::sleep(took);
            sync_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
            Ok(())
        }
    });
    let transfer_ns = Arc::new(AtomicU64::new(0));
    let c = content.clone();
    let src = fetcher_func({
        let transfer_ns = Arc::clone(&transfer_ns);
        move |_ctx, _path, offset, length| {
            let b = c[offset as usize..(offset + length) as usize].to_vec();
            let transfer_ns = Arc::clone(&transfer_ns);
            Box::pin(async move {
                let t = Instant::now();
                tokio::time::sleep(took).await; // the transfer itself takes as long as a sync
                transfer_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
                Ok(Fetched::new(body(b)))
            })
        }
    });
    let rs = Arc::new(RevisionState::new(&m));
    // Seed initial state before timing so save_soon coalesces mid-pipeline
    // saves instead of stalling flush slots on the first segment's fsync.
    st.save_state(&rs).expect("save state");
    let start = Instant::now();
    let opts = Options {
        limit: Some(Arc::new(Limiter::new(slots))),
        flush: Some(Arc::new(Limiter::new(slots))),
        // Coalesce per-segment state saves so this measures data-sync
        // pipelining rather than back-to-back metadata fsync latency.
        save_soon: true,
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![src], opts)
        .await
        .expect("FetchFile");
    let elapsed = start.elapsed().as_secs_f64();
    let transfer = Duration::from_nanos(transfer_ns.load(Ordering::Relaxed)).as_secs_f64();
    let sync = Duration::from_nanos(sync_ns.load(Ordering::Relaxed)).as_secs_f64();
    let bottleneck = transfer.max(sync) / slots as f64;
    let bytes = content.len() as f64;
    (bytes / elapsed, bytes / bottleneck)
}

// With a sync as slow as the transfer, holding a slot across it halves
// what the slots carry; outside it, they carry nearly what they would with
// a store that takes no time (#49).
#[tokio::test]
async fn fetch_file_slow_sync_throughput() {
    let _s = setup();
    let took = Duration::from_millis(100);
    let (got, ideal) = throughput(16, 10, 2, took).await;
    assert!(
        got >= 0.75 * ideal,
        "{got:.0} B/s with a sync as slow as the transfer, want at least 75% of {ideal:.0} B/s"
    );
}

// Timeout counts from when a transfer has its slot, not while it waits for
// one: a root's long queue of pulls must not eat their time.
#[tokio::test]
async fn fetch_file_timeout_after_slot() {
    let _s = setup();
    let (_d, st) = temp_store();
    let content = vec![b'w'; 10];
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let slots = Arc::new(Limiter::new(1));
    slots.acquire(&Ctx::default(), 0).await.expect("acquire"); // busy for longer than Timeout
    tokio::spawn({
        let slots = Arc::clone(&slots);
        async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            slots.release();
        }
    });
    let c = content.clone();
    let src = fetcher_func(move |ctx, _path, offset, length| {
        let b = c[offset as usize..(offset + length) as usize].to_vec();
        Box::pin(async move {
            tokio::select! {
                e = ctx.done() => Err(e),
                _ = tokio::time::sleep(Duration::from_millis(20)) => Ok(Fetched::new(body(b))),
            }
        })
    });
    let rs = Arc::new(RevisionState::new(&m));
    let opts = Options {
        limit: Some(slots),
        timeout: Duration::from_millis(100),
        ..Options::default()
    };
    if let Err(e) = fetch(&st, &fm, &rs, vec![src], opts).await {
        panic!("FetchFile: {e} (the timeout ran while waiting for the slot)");
    }
    assert!(rs.file_state(&fm).complete, "file not complete");
}

// A transfer writes through a write-only descriptor and hashes what it
// writes as it streams in: on NFS a descriptor open for reading makes the
// client read back pages a write covers only part of (#37), and reading a
// segment back to hash it costs as much as writing it (#49).
#[cfg(target_os = "linux")]
#[tokio::test]
async fn fetch_file_writes_write_only() {
    use std::os::fd::AsRawFd;
    let _s = setup();
    let (_d, st) = temp_store();
    let content = b"0123456789abcdefghij".to_vec();
    let fm = build_manifest_file("w.bin", &content, 10);
    let m = manifest(vec![fm.clone()]);
    let modes = Arc::new(Mutex::new(Vec::new()));
    hook_sync({
        let modes = Arc::clone(&modes);
        move |f| {
            // SAFETY: F_GETFL reads the descriptor's flags only.
            let fl = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_GETFL) };
            if fl < 0 {
                return Err(std::io::Error::last_os_error());
            }
            modes.lock().expect("lock").push(fl & libc::O_ACCMODE);
            f.sync_all()
        }
    });
    let rs = Arc::new(RevisionState::new(&m));
    fetch(
        &st,
        &fm,
        &rs,
        vec![FakeFetcher::new(&content, 20)],
        Options::default(),
    )
    .await
    .expect("FetchFile");
    let modes = modes.lock().expect("lock").clone();
    assert!(!modes.is_empty(), "no transfer synced");
    for mode in modes {
        assert_eq!(
            mode,
            libc::O_WRONLY,
            "transfer synced a descriptor opened with access mode {mode}, want O_WRONLY"
        );
    }
    assert!(rs.file_state(&fm).complete, "file not complete");
}
