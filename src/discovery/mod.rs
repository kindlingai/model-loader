//! Peer discovery backends: static list, Kubernetes headless Service DNS,
//! Mentat peer table, and multi-backend union.

mod k8s;
mod mentat;
mod multi;
mod r#static;

#[cfg(test)]
mod discovery_test;

use std::fmt;
use std::future::Future;
use std::pin::Pin;

use tokio_util::sync::CancellationToken;

pub use k8s::K8sDns;
pub use mentat::{DEFAULT_MENTAT_URL, MENTAT_RECORD_NAME, Mentat, MentatHolding, MentatRecord};
pub use multi::Multi;
pub use r#static::Static;

/// Boxed `Send` future returned by [`Discoverer::peers`].
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Link classification for reaching a peer.
///
/// Relays rank after holders reached over [`Link::Preferred`] or
/// [`Link::Unknown`], and before holders reached over [`Link::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Link {
    /// Link class not known.
    #[default]
    Unknown,
    /// Address carrying a preferred tag (such as `connectx`) with a direct probe.
    Preferred,
    /// Non-preferred address at a peer that publishes tagged addresses.
    Other,
}

impl Link {
    /// Wire/status string for the link class: `""`, `"preferred"`, or `"other"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Link::Unknown => "",
            Link::Preferred => "preferred",
            Link::Other => "other",
        }
    }
}

/// Another node's `host:port` address and link class.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Peer {
    /// `"host:port"` (IPv6 hosts bracketed).
    pub addr: String,
    /// How this node reaches the peer at `addr`.
    pub link: Link,
}

impl Peer {
    /// Creates a peer at `addr` with [`Link::Unknown`].
    pub fn new(addr: impl Into<String>) -> Peer {
        Peer {
            addr: addr.into(),
            link: Link::Unknown,
        }
    }
}

/// A discovery error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    msg: String,
    canceled: bool,
}

impl Error {
    fn new(msg: String) -> Error {
        Error {
            msg,
            canceled: false,
        }
    }

    fn canceled(msg: String) -> Error {
        Error {
            msg,
            canceled: true,
        }
    }

    /// Creates an error with message `msg` for external [`Discoverer`] implementations.
    pub fn other(msg: impl Into<String>) -> Error {
        Error::new(msg.into())
    }

    /// Whether the discovery call stopped because its cancellation token fired.
    pub fn is_canceled(&self) -> bool {
        self.canceled
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

/// Lists currently known peers.
pub trait Discoverer: Send + Sync {
    /// Returns a snapshot of known peers, stopping early if `cancel` fires.
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>>;
}

/// Joins `host` and `port`, bracketing IPv6 literals containing `:`.
fn join_host_port(host: &str, port: impl fmt::Display) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}
