//! Port of `static.go`: a fixed, operator-supplied peer list.

use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Peer};

/// A fixed, operator-supplied peer list. It works on every deployment target with zero
/// dependencies, which makes it the default for docker compose and a useful fallback seed list
/// alongside a dynamic backend elsewhere.
#[derive(Debug, Clone, Default)]
pub struct Static {
    peers: Vec<Peer>,
}

impl Static {
    /// A Static discoverer from a list of "host:port" addresses.
    pub fn new<I, S>(addrs: I) -> Static
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Static {
            peers: addrs.into_iter().map(Peer::new).collect(),
        }
    }
}

impl Discoverer for Static {
    fn peers<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>> {
        let out = self.peers.clone();
        Box::pin(async move { Ok(out) })
    }
}
