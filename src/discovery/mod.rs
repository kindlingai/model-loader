//! Port of the Go package `internal/discovery`: finds other model-loader nodes on the LAN.
//!
//! Each deployment target has its own natural answer (a fixed list for compose, a headless
//! Service's DNS for Kubernetes, mentat's peer table for kindling-spark-os), so discovery is a
//! small trait with one implementation per backend rather than a single mechanism every
//! deployment has to bend to fit.

mod gourl;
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

/// A boxed, sendable future, as [`Discoverer::peers`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How this node reaches a peer, as far as the backend knows (Go: `Peer.Link`).
///
/// A node ranks a relay (see docs/design.md, "Relay") after the holders it reaches at a
/// preferred address or does not know how it reaches, and before those it reaches at
/// [`Link::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Link {
    /// Unknown (Go `""`).
    #[default]
    Unknown,
    /// An address with a preferred tag (such as connectx), probed direct (Go `LinkPreferred`).
    Preferred,
    /// An address with no preferred tag, at a box whose addresses are tagged: the LAN, when
    /// the box has a fabric address this node cannot reach (Go `LinkOther`).
    Other,
}

impl Link {
    /// The Go string for the class: `""`, `"preferred"` or `"other"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Link::Unknown => "",
            Link::Preferred => "preferred",
            Link::Other => "other",
        }
    }
}

/// One other node's address, as "host:port", and how this node reaches it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Peer {
    /// "host:port".
    pub addr: String,
    /// How this node reaches the peer at `addr`.
    pub link: Link,
}

impl Peer {
    /// A peer at `addr` with an unknown link.
    pub fn new(addr: impl Into<String>) -> Peer {
        Peer {
            addr: addr.into(),
            link: Link::Unknown,
        }
    }
}

/// A discovery error. Its text is what the Go implementation would print.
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

    /// An error with text `msg`, for a [`Discoverer`] implemented outside
    /// this module (Go's interface takes any `error`).
    pub fn other(msg: impl Into<String>) -> Error {
        Error::new(msg.into())
    }

    /// Whether the call ended because its cancellation token fired (Go `context.Canceled`).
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

/// Lists the currently known peers.
///
/// Implementations may cache or re-resolve on every call; callers should treat the result as a
/// snapshot that can change between calls, not a stable membership list.
pub trait Discoverer: Send + Sync {
    /// The peers known now. `cancel` ends the caller's wait (Go `ctx`).
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>>;
}

/// Go `net.JoinHostPort`: brackets a host with a colon in it.
fn join_host_port(host: &str, port: impl fmt::Display) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}
