//! Drives resumable, segment-verified downloads from whichever source (a
//! LAN peer or a WAN [`crate::source::Source`]) currently has a given byte
//! range, falling back to the next candidate source when one doesn't have
//! it yet rather than failing the whole file.
//!
//! Submodules: `fetch` (the per-segment download engine), `finish` (run I/O,
//! whole-file verification, and consumer checksums), `whole` (in-order
//! whole-file hash and its reorder buffer), `peerclient` (client of another
//! node's LAN API), `limit` (priority-ordered transfer slots), `rate`
//! (byte-rate caps), `stats`, and `usertimeout` (`TCP_USER_TIMEOUT` on Linux).

mod fetch;
mod finish;
mod limit;
mod peerclient;
mod rate;
mod seed;
mod stats;
mod usertimeout;
mod whole;

#[cfg(test)]
mod fetch_test;
#[cfg(test)]
mod peerclient_test;
#[cfg(test)]
mod pipeline_test;
#[cfg(test)]
mod rate_test;
#[cfg(test)]
mod small_test;
#[cfg(test)]
mod testutil;
#[cfg(all(test, target_os = "linux"))]
mod usertimeout_linux_test;
#[cfg(test)]
mod whole_test;

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use fetch::{
    Claims, Fetched, Fetcher, Options, OrderFn, PeerFetcher, ProgressFn, WanFetcher, fetch_file,
};
pub use finish::{apply_checks, finish_file, pending_checks};
pub use limit::Limiter;
pub use peerclient::{PeerClient, escape_path};
pub use rate::{Rate, limit_reader};
pub(crate) use seed::SeedFetcher;
pub use stats::{Stats, StatsSnapshot};
pub use whole::Reorder;

/// Locks `m`, recovering the inner value if a thread panicked while holding it.
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Error message when a source doesn't have the requested byte range ready
/// yet (an HTTP 416, or the model/revision not found at all, a 404).
pub const ERR_RANGE_UNAVAILABLE: &str = "transfer: range unavailable at source";

/// Error message when a peer does not support `GET /segments`.
pub const ERR_NO_SEGMENTS: &str = "peer does not report segments";

/// Classifies a transfer [`Error`]. An error joined from several carries the
/// union of their kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Source does not have the requested range yet; try the next source.
    RangeUnavailable,
    /// Peer does not support `GET /segments`.
    NoSegments,
    /// A consumer checksum did not match.
    CheckFailed,
    /// Context was cancelled.
    Canceled,
    /// Context deadline expired.
    DeadlineExceeded,
}

impl ErrorKind {
    fn bit(self) -> u8 {
        match self {
            ErrorKind::RangeUnavailable => 1,
            ErrorKind::NoSegments => 2,
            ErrorKind::CheckFailed => 4,
            ErrorKind::Canceled => 8,
            ErrorKind::DeadlineExceeded => 16,
        }
    }
}

/// An error from this module; [`Error::is`] tests whether it carries a given [`ErrorKind`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    msg: String,
    kinds: u8,
}

impl Error {
    /// An error of `kind` with text `msg`.
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            msg: msg.into(),
            kinds: kind.bit(),
        }
    }

    /// An error of no particular kind.
    pub fn other(msg: impl Into<String>) -> Error {
        Error {
            msg: msg.into(),
            kinds: 0,
        }
    }

    /// Constructs a [`ErrorKind::RangeUnavailable`] error.
    pub fn range_unavailable() -> Error {
        Error::new(ErrorKind::RangeUnavailable, ERR_RANGE_UNAVAILABLE)
    }

    /// Constructs a [`ErrorKind::NoSegments`] error.
    pub fn no_segments() -> Error {
        Error::new(ErrorKind::NoSegments, ERR_NO_SEGMENTS)
    }

    /// Returns whether this error carries `kind`.
    pub fn is(&self, kind: ErrorKind) -> bool {
        self.kinds & kind.bit() != 0
    }

    /// Whether this error is a cancellation or deadline expiration.
    pub fn is_context(&self) -> bool {
        self.is(ErrorKind::Canceled) || self.is(ErrorKind::DeadlineExceeded)
    }

    /// Prefixes the error message while preserving its kinds.
    pub fn wrap(self, prefix: impl fmt::Display) -> Error {
        Error {
            msg: format!("{prefix}: {}", self.msg),
            kinds: self.kinds,
        }
    }

    /// Joins errors into one, placing each message on its own line and unioning their kinds.
    pub fn join(errs: impl IntoIterator<Item = Error>) -> Option<Error> {
        let mut out: Option<Error> = None;
        for e in errs {
            out = Some(match out {
                None => e,
                Some(o) => o.and(e),
            });
        }
        out
    }

    /// Joins `self` and `other`.
    pub(crate) fn and(self, other: Error) -> Error {
        Error {
            msg: format!("{}\n{}", self.msg, other.msg),
            kinds: self.kinds | other.kinds,
        }
    }

    /// Joins two optional errors.
    pub(crate) fn join2(a: Option<Error>, b: Option<Error>) -> Option<Error> {
        Error::join(a.into_iter().chain(b))
    }

    /// From a source's error: its text, a cancellation kept as one.
    pub(crate) fn from_source(ctx: &Ctx, e: crate::source::Error) -> Error {
        match e.kind() {
            crate::source::ErrorKind::Canceled => {
                let kind = ctx.err().map_or(ErrorKind::Canceled, |c| c.context_kind());
                Error::new(kind, e.to_string())
            }
            _ => Error::other(e.to_string()),
        }
    }

    /// From an I/O error on a read of `ctx`'s: a cancellation if `ctx`
    /// ended.
    pub(crate) fn from_read(ctx: &Ctx, e: &std::io::Error) -> Error {
        let msg = crate::catalog::gofmt::os_error(e);
        match ctx.err() {
            Some(c) => Error::new(c.context_kind(), msg),
            None => Error::other(msg),
        }
    }

    fn context_kind(&self) -> ErrorKind {
        if self.is(ErrorKind::DeadlineExceeded) {
            ErrorKind::DeadlineExceeded
        } else {
            ErrorKind::Canceled
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

/// Request context carrying a cancellation token, an optional deadline, and
/// per-request flags that [`PeerClient`] forwards as HTTP headers. Clones
/// share the cancellation token.
#[derive(Clone, Debug, Default)]
pub struct Ctx {
    /// Cancelled when the work is to stop.
    pub cancel: CancellationToken,
    deadline: Option<Instant>,
    relayed: bool,
    no_pull: bool,
    priority: i64,
}

impl Ctx {
    /// A context ended by `cancel`, with no marks.
    pub fn new(cancel: CancellationToken) -> Ctx {
        Ctx {
            cancel,
            ..Ctx::default()
        }
    }

    /// Marks requests made with this context as coming from a relay
    /// (`X-Relayed`), so the peer answers only from what it holds itself.
    pub fn with_relayed(mut self) -> Ctx {
        self.relayed = true;
        self
    }

    /// Marks blob requests made with this context to ask the peer to serve
    /// only what it holds (`X-No-Pull`).
    pub fn with_no_pull(mut self) -> Ctx {
        self.no_pull = true;
        self
    }

    /// Sets the scheduling priority for this context.
    pub fn with_priority(mut self, p: i64) -> Ctx {
        self.priority = p;
        self
    }

    /// Returns the scheduling priority, or 0 if unset.
    pub fn priority(&self) -> i64 {
        self.priority
    }

    /// Whether this was marked by [`Ctx::with_relayed`].
    pub fn relayed(&self) -> bool {
        self.relayed
    }

    /// Whether this was marked by [`Ctx::with_no_pull`].
    pub fn no_pull(&self) -> bool {
        self.no_pull
    }

    /// Returns a copy with the same flags that is detached from cancellation and deadline.
    pub fn without_cancel(&self) -> Ctx {
        Ctx {
            cancel: CancellationToken::new(),
            deadline: None,
            ..self.clone()
        }
    }

    /// Returns a child context cancelled whenever `self` or the child is cancelled.
    pub fn child(&self) -> Ctx {
        Ctx {
            cancel: self.cancel.child_token(),
            ..self.clone()
        }
    }

    /// Returns a child context that also cancels after `d`. Dropping the guard
    /// cancels the child and aborts its timer.
    pub fn with_timeout(&self, d: std::time::Duration) -> (Ctx, CancelOnDrop) {
        let at = Instant::now() + d;
        let deadline = Some(self.deadline.map_or(at, |p| p.min(at)));
        let child = Ctx {
            cancel: self.cancel.child_token(),
            deadline,
            ..self.clone()
        };
        let token = child.cancel.clone();
        let timer = tokio::spawn({
            let token = token.clone();
            async move {
                tokio::time::sleep_until(at).await;
                token.cancel();
            }
        });
        (child, CancelOnDrop { token, timer })
    }

    /// Returns `None` while the context is active, or the reason it ended.
    pub fn err(&self) -> Option<Error> {
        if !self.cancel.is_cancelled() {
            return None;
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Some(Error::new(
                ErrorKind::DeadlineExceeded,
                "context deadline exceeded",
            ));
        }
        Some(Error::new(ErrorKind::Canceled, "context canceled"))
    }

    /// Waits until the context ends and returns why.
    pub async fn done(&self) -> Error {
        self.cancel.cancelled().await;
        self.err()
            .unwrap_or_else(|| Error::new(ErrorKind::Canceled, "context canceled"))
    }
}

/// Ends a context made by [`Ctx::with_timeout`] when dropped.
#[derive(Debug)]
pub struct CancelOnDrop {
    token: CancellationToken,
    timer: tokio::task::JoinHandle<()>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.timer.abort();
        self.token.cancel();
    }
}

/// Runs blocking file work off the async threads. A panic in it is passed
/// on; a runtime shutting down is an error.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Error> {
    match tokio::task::spawn_blocking(f).await {
        Ok(v) => Ok(v),
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(Error::other(format!("blocking task: {e}"))),
    }
}

/// A shared, type-erased fetcher list, as the daemon builds one per model.
pub type Fetchers = Vec<Arc<dyn Fetcher>>;
