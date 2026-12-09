//! Byte-rate caps on reads from a kind of source. Port of `rate.go`.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::CancellationToken;

use crate::source::Body;

/// The most bytes a Rate lets through ahead of its pace, and the most one
/// read of a limited reader returns: one copy buffer.
pub(crate) const RATE_BURST: usize = 1 << 20;

/// Caps the bytes per second a node reads from a kind of source, across
/// every transfer that shares it: a token bucket that holds up to
/// `RATE_BURST` bytes of unused allowance. A reader takes what it read
/// from the bucket and, when that overdraws it, waits until the debt is
/// paid before it hands the bytes on; readers overdraw in turn, so each
/// waits for the bytes ahead of its own and the shares come out about
/// equal. No Rate (`None`) is no limit.
#[derive(Debug)]
pub struct Rate {
    /// Bytes per second.
    rate: f64,
    inner: Mutex<Bucket>,
    clock: Clock,
}

#[derive(Debug)]
pub(crate) struct Bucket {
    /// May go negative: bytes read ahead of the pace.
    pub(crate) tokens: f64,
    last: Option<Instant>,
}

/// Where a Rate reads the time and how it sleeps; tests use a clock that
/// sleeping advances.
#[derive(Debug)]
enum Clock {
    Real,
    #[cfg(test)]
    Fake(Arc<Mutex<Instant>>),
}

impl Rate {
    /// A Rate of `bytes_per_second`, or `None`, no limit, if that is not
    /// above zero. Share it behind the `Arc`.
    pub fn new(bytes_per_second: i64) -> Option<Arc<Rate>> {
        if bytes_per_second <= 0 {
            return None;
        }
        Some(Arc::new(Rate {
            rate: bytes_per_second as f64,
            inner: Mutex::new(Bucket {
                tokens: RATE_BURST as f64,
                last: None,
            }),
            clock: Clock::Real,
        }))
    }

    /// The cap in bytes per second.
    pub fn bytes_per_second(&self) -> i64 {
        self.rate as i64
    }

    pub(crate) fn bucket(&self) -> std::sync::MutexGuard<'_, Bucket> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now(&self) -> Instant {
        match &self.clock {
            Clock::Real => Instant::now(),
            #[cfg(test)]
            Clock::Fake(t) => *t.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// Takes `n` bytes from the bucket and returns how long to wait before
    /// they are paid for.
    pub(crate) fn reserve(&self, n: usize) -> Duration {
        let now = self.now();
        let mut b = self.bucket();
        if let Some(last) = b.last {
            let idle = now.saturating_duration_since(last).as_secs_f64();
            b.tokens = (b.tokens + idle * self.rate).min(RATE_BURST as f64);
        }
        b.last = Some(now);
        b.tokens -= n as f64;
        if b.tokens >= 0.0 {
            return Duration::ZERO;
        }
        // Go's time.Duration(float) truncates to the nanosecond.
        Duration::from_nanos((-b.tokens / self.rate * 1e9) as u64)
    }

    /// Gives back `n` bytes a reader did not wait for.
    fn refund(&self, n: usize) {
        let mut b = self.bucket();
        b.tokens = (b.tokens + n as f64).min(RATE_BURST as f64);
    }

    /// Sleeps for `d`, or until `cancel` ends.
    async fn sleep(&self, cancel: &CancellationToken, d: Duration) -> Result<(), ()> {
        match &self.clock {
            Clock::Real => tokio::select! {
                _ = tokio::time::sleep(d) => Ok(()),
                _ = cancel.cancelled() => Err(()),
            },
            #[cfg(test)]
            Clock::Fake(t) => {
                *t.lock().unwrap_or_else(PoisonError::into_inner) += d;
                if cancel.is_cancelled() {
                    Err(())
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Sleeps `d` for `n` bytes reserved, or until `cancel` ends, in which
    /// case it gives them back.
    async fn wait(
        self: Arc<Self>,
        cancel: CancellationToken,
        n: usize,
        d: Duration,
    ) -> io::Result<()> {
        if self.sleep(&cancel, d).await.is_err() {
            self.refund(n);
            return Err(canceled());
        }
        Ok(())
    }

    /// `body` with its reads held to this pace until `cancel` ends.
    pub fn reader(self: &Arc<Self>, cancel: &CancellationToken, body: Body) -> Body {
        Box::pin(Limited {
            inner: body,
            r: Arc::clone(self),
            cancel: cancel.clone(),
            held: Vec::new(),
            pos: 0,
            len: 0,
            wait: None,
        })
    }

    /// A Rate whose clock tests move: sleeping advances it.
    #[cfg(test)]
    pub(crate) fn fake(bytes_per_second: i64) -> (Arc<Rate>, Arc<Mutex<Instant>>) {
        let t = Arc::new(Mutex::new(Instant::now()));
        let r = Rate {
            rate: bytes_per_second as f64,
            inner: Mutex::new(Bucket {
                tokens: RATE_BURST as f64,
                last: None,
            }),
            clock: Clock::Fake(Arc::clone(&t)),
        };
        (Arc::new(r), t)
    }
}

/// Go's `(*Rate).Reader` on a nil-able Rate: `body` held to `r`'s pace, or
/// `body` itself when there is no Rate.
pub fn limit_reader(r: Option<&Arc<Rate>>, cancel: &CancellationToken, body: Body) -> Body {
    match r {
        Some(r) => r.reader(cancel, body),
        None => body,
    }
}

fn canceled() -> io::Error {
    io::Error::other("context canceled")
}

type WaitFuture = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// A reader that reads, then waits for what it read before handing it
/// on. Reading first and waiting after leaves the rest of the source's
/// bytes in the network's buffers, so the sender slows to the pace too.
/// The bytes wait in a buffer of its own, at most `RATE_BURST`.
struct Limited {
    inner: Body,
    r: Arc<Rate>,
    cancel: CancellationToken,
    /// Bytes read and paid for (or being paid for), from `pos` to `len`.
    held: Vec<u8>,
    pos: usize,
    len: usize,
    wait: Option<WaitFuture>,
}

impl AsyncRead for Limited {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        loop {
            if let Some(w) = me.wait.as_mut() {
                let r = ready!(w.as_mut().poll(cx));
                me.wait = None;
                if let Err(e) = r {
                    me.pos = me.len; // what it read is not handed on
                    return Poll::Ready(Err(e));
                }
            }
            if me.pos < me.len {
                let k = buf.remaining().min(me.len - me.pos);
                buf.put_slice(&me.held[me.pos..me.pos + k]);
                me.pos += k;
                return Poll::Ready(Ok(()));
            }
            if me.cancel.is_cancelled() {
                return Poll::Ready(Err(canceled()));
            }
            let want = buf.remaining().min(RATE_BURST);
            if want == 0 {
                return Poll::Ready(Ok(()));
            }
            if me.held.len() < want {
                me.held.resize(want, 0);
            }
            let mut sub = ReadBuf::new(&mut me.held[..want]);
            ready!(me.inner.as_mut().poll_read(cx, &mut sub))?;
            let n = sub.filled().len();
            if n == 0 {
                return Poll::Ready(Ok(())); // EOF
            }
            me.pos = 0;
            me.len = n;
            let d = me.r.reserve(n);
            if !d.is_zero() {
                me.wait = Some(Box::pin(Arc::clone(&me.r).wait(me.cancel.clone(), n, d)));
            }
        }
    }
}
