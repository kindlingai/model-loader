//! Multi-backend discovery union with address deduplication.

use std::collections::HashSet;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Peer};

/// Queries several Discoverers and unions their results, deduplicated by address. This lets a
/// deployment combine a static seed list (e.g. a known root's address) with a dynamic backend,
/// rather than having to pick exactly one source of truth for membership.
#[derive(Clone, Default)]
pub struct Multi {
    backends: Vec<Arc<dyn Discoverer>>,
}

impl Multi {
    /// Combines several discovery backends into one; they are asked in this order.
    pub fn new(backends: Vec<Arc<dyn Discoverer>>) -> Multi {
        Multi { backends }
    }
}

impl Discoverer for Multi {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>> {
        Box::pin(async move {
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            let mut first_err = None;
            for b in &self.backends {
                match b.peers(cancel).await {
                    // A single backend being unreachable (e.g. k8s DNS not resolvable from a
                    // dev box) shouldn't blind the node to peers a different backend already
                    // knows about.
                    Err(e) => {
                        first_err.get_or_insert(e);
                    }
                    Ok(peers) => {
                        for p in peers {
                            if seen.insert(p.addr.clone()) {
                                out.push(p);
                            }
                        }
                    }
                }
            }
            match first_err {
                Some(e) if out.is_empty() => Err(e),
                _ => Ok(out),
            }
        })
    }
}
