//! Relay mode: serving ranges this node does not hold from nodes it relays
//! for. Port of `relay.go`.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use http::{HeaderMap, Method, StatusCode};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::gohttp::{ByteStream, DoneFn, OnDrop, Reply, Request};
use super::{Error, FileSegments, HEADER_SEGMENT_SHA256, HEADER_SEGMENT_TRUST, Server};
use crate::catalog::nullable;

/// On a request to another node, says a relay sent it on behalf of the
/// node that asked the relay. A node answers it only from what it holds
/// itself: it relays nothing on, so relays never chain or loop, and its
/// /segments has no relayed part.
pub const HEADER_RELAYED: &str = "X-Relayed";

/// What one node a relay relays for holds of a revision, as that node
/// answered its /segments.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RelayedHolder {
    /// The node's ID.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub node_id: String,
    /// What it holds, by file path.
    #[serde(deserialize_with = "nullable")]
    pub files: BTreeMap<String, FileSegments>,
}

/// A relayed node's answer to a blob request: Go's `*http.Response` as the
/// relay uses it.
pub struct RelayResponse {
    /// 200 or 206.
    pub status: StatusCode,
    /// Its headers.
    pub headers: HeaderMap,
    /// Its body.
    pub body: ByteStream,
}

/// Serves, on a node in relay mode, ranges the node does not hold from
/// nodes it relays for, without storing them (see docs/design.md,
/// "Relay").
pub trait Relayer: Send + Sync + 'static {
    /// What the nodes this one relays for hold of model@revision, one
    /// entry for each that answered.
    fn relayed_segments<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Vec<RelayedHolder>>;

    /// Asks the nodes this one relays for that hold some of `path`, in
    /// turn, for the range `req` asks for, holding one of this node's
    /// transfer slots. Returns the first answer of 200 or 206 and a
    /// function to call once its body is copied, which gives the slot
    /// back. [`Error::not_relayed`] means none had the range.
    fn relay<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
        path: &'a str,
        req: &'a Request,
    ) -> BoxFuture<'a, Result<(RelayResponse, DoneFn), Error>>;
}

/// The response headers a relay passes on from the node that holds the
/// range. The sha256 and trust go with the bytes, so the asker checks them
/// as it would a direct copy: the relay adds no trust.
const RELAY_HEADERS: &[&str] = &[
    "Content-Length",
    "Content-Range",
    "Accept-Ranges",
    "Content-Type",
    HEADER_SEGMENT_SHA256,
    HEADER_SEGMENT_TRUST,
];

/// How many bytes of one relayed transfer a relay holds at once.
pub const RELAY_BUFFER: usize = 256 << 10;

impl Server {
    /// Makes the server serve, through `rl`, a blob range it does not
    /// hold, and list in /segments what `rl` relays.
    pub fn set_relayer(&mut self, rl: Arc<dyn Relayer>) {
        self.relay = Some(rl);
    }

    /// Whether the server may relay `r`: it has a Relayer and `r` is not
    /// itself from a relay.
    pub(crate) fn relayable(&self, r: &Request) -> bool {
        self.relay.is_some() && r.header(HEADER_RELAYED).is_empty()
    }

    /// Serves `r` through the relayer. `None`, having written nothing,
    /// when no node relayed for has the range.
    pub(crate) async fn relay_blob(
        &self,
        r: &Request,
        model: &str,
        revision: &str,
        path: &str,
    ) -> Option<Reply> {
        let rl = self.relay.as_ref()?;
        let (resp, done) = match rl.relay(&r.cancel, model, revision, path, r).await {
            Err(e) if e.is_not_relayed() => return None,
            Err(e) => {
                // A consumer checksum the holder's bytes do not match: the
                // checksum is wrong, not this relay (see handle_blob).
                let status = if e.is_check_failed() {
                    StatusCode::UNPROCESSABLE_ENTITY
                } else {
                    StatusCode::BAD_GATEWAY
                };
                return Some(Reply::error(&format!("relay: {e}"), status));
            }
            Ok(v) => v,
        };
        let done = Some(OnDrop::new(done));
        let mut headers = HeaderMap::new();
        for h in RELAY_HEADERS {
            if let Some(v) = resp.headers.get(*h)
                && !v.is_empty()
            {
                headers.insert(*h, v.clone());
            }
        }
        if r.method == Method::HEAD {
            let mut rep = Reply::new(resp.status).keep(done);
            rep.headers = headers;
            return Some(rep);
        }
        let mut rep = Reply::stream(resp.status, resp.body);
        rep.headers = headers;
        Some(rep.keep(done))
    }
}
