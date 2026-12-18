//! Port of `rate_test.go`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio_util::sync::CancellationToken;

use super::rate::RATE_BURST;
use super::testutil::body;
use super::*;
use crate::source::Body;

/// Reads zeros forever.
struct Zeros;

impl AsyncRead for Zeros {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let n = buf.remaining();
        buf.put_slice(&vec![0u8; n]);
        Poll::Ready(Ok(()))
    }
}

fn zeros() -> Body {
    Box::pin(Zeros)
}

#[tokio::test]
async fn rate_paces_a_reader() {
    const RATE: i64 = 10 << 20;
    let (r, now) = Rate::fake(RATE);
    let start = *now.lock().expect("lock");
    let mut rd = r.reader(&CancellationToken::new(), zeros());
    let mut buf = vec![0u8; 1 << 20];
    let mut total = 0usize;
    while total < 100 << 20 {
        total += rd.read(&mut buf).await.expect("read");
    }
    // The first mebibyte is the burst; the rest is paced.
    let want = Duration::from_secs_f64((total - RATE_BURST) as f64 / RATE as f64);
    let got = now.lock().expect("lock").duration_since(start);
    assert!(
        got >= want * 99 / 100 && got <= want * 101 / 100,
        "{total} bytes took {got:?} at {RATE} B/s, want about {want:?}"
    );
}

#[test]
fn rate_idle_credit_is_one_burst() {
    let (r, now) = Rate::fake(1 << 20);
    *now.lock().expect("lock") += Duration::from_secs(3600); // a long idle spell saves up no more than a burst
    let d = r.reserve(RATE_BURST);
    assert!(d.is_zero(), "a burst after idling waits {d:?}, want none");
    let d = r.reserve(RATE_BURST);
    assert_eq!(d, Duration::from_secs(1), "the next burst waits {d:?}");
}

#[test]
fn rate_off_is_no_limit() {
    assert!(Rate::new(0).is_none(), "Rate::new(0) is a limit");
    let src = body(vec![0u8; 100]);
    let before: *const _ = &*src;
    let got = limit_reader(None, &CancellationToken::new(), src);
    let after: *const _ = &*got;
    assert!(
        std::ptr::addr_eq(before, after),
        "no Rate wrapped the reader"
    );
}

// Several readers at once share the pace, and each gets about its share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rate_shared_across_readers() {
    const RATE: i64 = 20 << 20;
    const READERS: usize = 8;
    let window = Duration::from_millis(600);
    let r = Rate::new(RATE).expect("rate");
    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move {
            tokio::time::sleep(window).await;
            cancel.cancel();
        }
    });
    let total = Arc::new(AtomicI64::new(0));
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..READERS {
        let (r, cancel, total) = (Arc::clone(&r), cancel.clone(), Arc::clone(&total));
        tasks.push(tokio::spawn(async move {
            let mut rd = r.reader(&cancel, zeros());
            let mut buf = vec![0u8; 256 << 10];
            let mut got = 0i64;
            // The read the window cut off is not counted.
            while let Ok(n) = rd.read(&mut buf).await {
                total.fetch_add(n as i64, Ordering::SeqCst);
                got += n as i64;
            }
            got
        }));
    }
    let mut got = Vec::new();
    for t in tasks {
        got.push(t.await.expect("task"));
    }
    let el = start.elapsed().as_secs_f64();
    let total = total.load(Ordering::SeqCst) as f64;
    let want = RATE as f64 * el + RATE_BURST as f64;
    assert!(
        total <= want * 1.1 && total >= RATE as f64 * el * 0.85,
        "{READERS} readers read {:.1} MiB in {el:.2}s, want about {:.1} MiB (cap {} MiB/s)",
        total / (1 << 20) as f64,
        want / (1 << 20) as f64,
        RATE >> 20
    );
    for (i, g) in got.iter().enumerate() {
        let f = *g as f64 / total;
        assert!(
            f >= 0.5 / READERS as f64 && f <= 2.0 / READERS as f64,
            "reader {i} got {:.0}% of the bytes, want about {}%",
            f * 100.0,
            100 / READERS
        );
    }
}

// A reader waiting for the pace goes when its context ends, and gives back
// what it had taken.
#[tokio::test]
async fn rate_cancel_unblocks_a_waiting_reader() {
    let r = Rate::new(1 << 10).expect("rate"); // a mebibyte read at 1 KiB/s waits ~17 minutes
    let cancel = CancellationToken::new();
    let mut rd = r.reader(&cancel, zeros());
    let mut buf = vec![0u8; 2 * RATE_BURST];
    let n = rd.read(&mut buf).await.expect("the burst");
    assert_eq!(n, RATE_BURST, "the burst");
    let done = tokio::spawn(async move { rd.read(&mut buf).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel.cancel();
    match tokio::time::timeout(Duration::from_secs(5), done).await {
        Ok(res) => {
            let err = res.expect("task").expect_err("read = ok after the cancel");
            assert_eq!(
                err.to_string(),
                "context canceled",
                "read = {err}, want context canceled"
            );
        }
        Err(_) => panic!("a canceled reader is still waiting for the pace"),
    }
    let tokens = r.bucket().tokens;
    assert!(
        tokens >= -1.0,
        "bucket at {tokens:.0} bytes after the cancel, want the canceled read's debt returned"
    );
}

// A limited reader keeps the claims of the reader under it, which
// fetch_file reads to decide how far to trust the bytes.
#[test]
fn rate_reader_keeps_claims() {
    let f = Fetched {
        body: body(Vec::new()),
        claims: Claims {
            sums: vec!["s".into()],
            trusts: vec!["t".into()],
            origin: true,
            p2p: false,
        },
    };
    let rate = Rate::new(1 << 20);
    let c = f.limited(rate.as_ref(), &Ctx::default()).claims;
    assert!(
        c.sums.len() == 1 && c.trusts.len() == 1 && c.origin,
        "claims {c:?}"
    );
}
