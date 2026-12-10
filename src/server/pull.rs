//! Pull-through headers, the [`Puller`] trait, and task-local request priority.

use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio_util::sync::CancellationToken;

use super::{Error, RelayResponse, Request, Server};
use crate::store::{Manifest, RangeCheck};

/// On a blob request, carries a consumer's checksums for ranges inside
/// the requested one (see `store::format_checks`). A node that fetches the
/// range from its origin checks them before it serves it.
pub const HEADER_RANGE_XXH64: &str = "X-Range-XXH64";
/// On a blob response for whole segments (at most [`MAX_CLAIM_SEGMENTS`])
/// of a file, the sha256 the node holds for each, comma-separated, in
/// order. It is left out if the node has none for one of them.
pub const HEADER_SEGMENT_SHA256: &str = "X-Segment-SHA256";
/// Goes with [`HEADER_SEGMENT_SHA256`]: how the node verified each
/// segment, one of the `store::TRUST_*` constants, in order.
pub const HEADER_SEGMENT_TRUST: &str = "X-Segment-Trust";
/// On a blob request, asks a root to serve only what it holds and not to
/// fetch from its origin. A root filling its own pull-through from LAN
/// nodes sends it, so two roots never wait on each other's pulls.
pub const HEADER_NO_PULL: &str = "X-No-Pull";

/// The most segments a blob response vouches for in
/// [`HEADER_SEGMENT_SHA256`]: about 17 KiB of header.
pub const MAX_CLAIM_SEGMENTS: usize = 256;

/// Fetches what a node does not hold yet from the model's origin, on
/// demand. Only a root has one.
pub trait Puller: Send + Sync + 'static {
    /// The manifest for model@revision, publishing one from the origin's
    /// file list if there is none yet. [`Error::not_pullable`] if this
    /// root will not.
    fn manifest<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<Manifest, Error>>;

    /// Returns once every segment of the file at `path` that
    /// `[start, end)` touches is held, fetching the missing ones from the
    /// origin, and every check is verified against the held bytes. The
    /// request's priority is [`priority`] within the call.
    #[allow(clippy::too_many_arguments)]
    fn pull<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
        path: &'a str,
        start: i64,
        end: i64,
        checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<(), Error>>;

    /// Streams a file of a Hugging Face repo the catalog does not name from
    /// the Hub, with the asker's Authorization and Range. Stores nothing.
    fn passthrough<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _repo: &'a str,
        _rev: &'a str,
        _path: &'a str,
        _req: &'a Request,
    ) -> BoxFuture<'a, Result<RelayResponse, Error>> {
        Box::pin(async { Err(Error::not_pullable()) })
    }
}

/// On a blob request, the priority of the request it serves on the asking
/// node (see the local request API). A root asks for a pull-through slot
/// at it, so a higher one fetched through the root is not stuck behind
/// lower ones there either.
pub const HEADER_PRIORITY: &str = "X-Priority";

tokio::task_local! {
    static PRIORITY: i64;
}

/// Runs `f` with task-local request priority `p`; [`priority`] returns `p`
/// within `f`.
pub async fn with_priority<F: Future>(p: i64, f: F) -> F::Output {
    PRIORITY.scope(p, f).await
}

/// Returns the priority set by [`with_priority`] for the current task, or 0.
pub fn priority() -> i64 {
    PRIORITY.try_with(|p| *p).unwrap_or(0)
}

impl Server {
    /// Makes the server fetch from the origin, through `p`, a manifest or
    /// range it does not hold yet, instead of answering 404 or 416.
    pub fn set_puller(&mut self, p: Arc<dyn Puller>) {
        self.puller = Some(p);
    }
}
