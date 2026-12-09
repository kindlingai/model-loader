//! Port of the Go package `internal/transfer`.
//!
//! Drives resumable, segment-verified downloads from whichever source (a
//! LAN peer or a WAN [`crate::source::Source`]) currently has a given byte
//! range, falling back to the next candidate source when one doesn't have
//! it yet rather than failing the whole file.
//!
//! One submodule per Go file: `fetch` (`FetchFile` and the per-segment
//! engine), `whole` (the in-order whole-file hash and its reorder buffer),
//! `peerclient` (the client of another node's LAN API), `limit` (transfer
//! slots by priority), `rate` (byte-rate caps), `stats`, and `usertimeout`
//! (`TCP_USER_TIMEOUT` on peer connections). Go's `context.Context` is
//! [`Ctx`] here: a cancellation token, a deadline, and the request marks
//! Go keeps as context values.

mod fetch;
mod limit;
mod peerclient;
mod rate;
mod server_types;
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
use std::sync::Arc;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use fetch::{
    Claims, Fetched, Fetcher, Options, OrderFn, PeerFetcher, WanFetcher, apply_checks, fetch_file,
    finish_file, pending_checks,
};
pub use limit::Limiter;
pub use peerclient::{PeerClient, escape_path};
pub use rate::{Rate, limit_reader};
// Stand-ins for `crate::server` types until the server port lands (see
// server_types.rs).
pub use server_types::{
    DiskStatus, FileSegments, ModelStatus, RelayedHolder, SegmentsResponse, StatusResponse,
};
pub use stats::{Stats, StatsSnapshot};
pub use whole::Reorder;

/// Go's `ErrRangeUnavailable` text: the source doesn't have the requested
/// byte range ready yet (an HTTP 416, or the model/revision not found at
/// all, a 404).
pub const ERR_RANGE_UNAVAILABLE: &str = "transfer: range unavailable at source";

/// Go's `ErrNoSegments` text: a peer predates GET /segments, so what it
/// holds is unknown.
pub const ERR_NO_SEGMENTS: &str = "peer does not report segments";

/// What an [`Error`] is, for Go's `errors.Is`. An error joined from several
/// is each kind any of them is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Go's `ErrRangeUnavailable`: try the next source, it is not fatal.
    RangeUnavailable,
    /// Go's `ErrNoSegments`.
    NoSegments,
    /// Go's `store.ErrCheckFailed`: a consumer checksum did not match.
    CheckFailed,
    /// Go's `context.Canceled`.
    Canceled,
    /// Go's `context.DeadlineExceeded`.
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

/// An error from this package. Its text follows the Go implementation's;
/// [`Error::is`] stands in for `errors.Is` on the sentinels it wraps.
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

    /// Go's `ErrRangeUnavailable` itself.
    pub fn range_unavailable() -> Error {
        Error::new(ErrorKind::RangeUnavailable, ERR_RANGE_UNAVAILABLE)
    }

    /// Go's `ErrNoSegments` itself.
    pub fn no_segments() -> Error {
        Error::new(ErrorKind::NoSegments, ERR_NO_SEGMENTS)
    }

    /// Go's `errors.Is(err, <the sentinel of kind>)`.
    pub fn is(&self, kind: ErrorKind) -> bool {
        self.kinds & kind.bit() != 0
    }

    /// Whether this is a cancellation or a deadline (Go's
    /// `context.Canceled` or `context.DeadlineExceeded`).
    pub fn is_context(&self) -> bool {
        self.is(ErrorKind::Canceled) || self.is(ErrorKind::DeadlineExceeded)
    }

    /// Go's `fmt.Errorf("<prefix>: %w", err)`: the same kinds, the text
    /// prefixed.
    pub fn wrap(self, prefix: impl fmt::Display) -> Error {
        Error {
            msg: format!("{prefix}: {}", self.msg),
            kinds: self.kinds,
        }
    }

    /// Go's `errors.Join`: `None` for no errors, else one error with each
    /// text on its own line and every kind of each.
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

    /// Go's `errors.Join(self, other)`.
    pub(crate) fn and(self, other: Error) -> Error {
        Error {
            msg: format!("{}\n{}", self.msg, other.msg),
            kinds: self.kinds | other.kinds,
        }
    }

    /// Joins two optional errors (Go's `errors.Join(a, b)`).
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

/// What Go passes as a `context.Context` here: a cancellation token, an
/// optional deadline, and the marks Go keeps as context values, which a
/// [`PeerClient`] turns into request headers. Clones share the token.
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

    /// Go's `WithRelayed`: requests made with it say they come from a relay
    /// (see `server.HeaderRelayed`), so the node asked answers from what it
    /// holds itself.
    pub fn with_relayed(mut self) -> Ctx {
        self.relayed = true;
        self
    }

    /// Go's `WithNoPull`: blob requests made with it ask the node to serve
    /// only what it holds (see `server.HeaderNoPull`).
    pub fn with_no_pull(mut self) -> Ctx {
        self.no_pull = true;
        self
    }

    /// Go's `server.WithPriority`: the priority of the work it is for.
    pub fn with_priority(mut self, p: i64) -> Ctx {
        self.priority = p;
        self
    }

    /// Go's `server.Priority`: the priority this was marked with, or 0.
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

    /// Go's `context.WithoutCancel`: the same marks, never cancelled.
    pub fn without_cancel(&self) -> Ctx {
        Ctx {
            cancel: CancellationToken::new(),
            deadline: None,
            ..self.clone()
        }
    }

    /// Go's `context.WithCancel`: a child cancelled with this one, or on
    /// its own.
    pub fn child(&self) -> Ctx {
        Ctx {
            cancel: self.cancel.child_token(),
            ..self.clone()
        }
    }

    /// Go's `context.WithTimeout`: a child that also ends `d` from now.
    /// Dropping the guard ends the child, as Go's `cancel()` does.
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

    /// Go's `ctx.Err()`: `None` while the context runs, else why it ended.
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
