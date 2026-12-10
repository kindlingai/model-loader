//! A private stand-in for `model_loader::daemon` (Go `internal/daemon`),
//! which is being ported in parallel. It has exactly the surface
//! `cmd/model-loader` uses, with Go's names in snake_case, so the swap is
//! one line in main.rs: `use cmd::daemon_standin as daemon;` becomes
//! `use model_loader::daemon;`. Nothing here reconciles or fetches: the
//! daemon serves an empty status, no requests, and pulls or relays nothing.

// The stand-in keeps every Config field main.go sets, read or not.
#![allow(dead_code)]

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use model_loader::catalog::{Catalog, Selection};
use model_loader::discovery::Discoverer;
use model_loader::request::{self, Request as NamedRequest};
use model_loader::server::{
    self, CatalogModel, Puller, RelayResponse, RelayedHolder, Relayer, Request, RequestStatus,
    Requests, StatusProvider, StatusResponse,
};
use model_loader::source;
use model_loader::store::{Manifest, RangeCheck, Store};
use model_loader::transfer::PeerClient;
use tokio_util::sync::CancellationToken;

/// Go's `daemon.Config`: what [`new`] builds a daemon from.
pub struct Config {
    /// This node's identifier.
    pub node_id: String,
    /// "root", "peer", or both.
    pub roles: Vec<String>,
    /// The local store.
    pub store: Store,
    /// The fleet-wide catalog.
    pub catalog: Catalog,
    /// This node's selection at start.
    pub selection: Selection,
    /// Origin sources (Go `*source.Registry`).
    pub sources: source::Registry,
    /// Finds peers.
    pub discoverer: Arc<dyn Discoverer>,
    /// The selection file re-read every reconcile; empty: none.
    pub selection_path: String,
    /// The client for peers; None: a default one (Go nil).
    pub peers: Option<PeerClient>,
    /// Most segment transfers at once; <= 0: the default.
    pub max_concurrent_transfers: i64,
    /// Re-hash held segments once at start.
    pub verify_on_start: bool,
    /// Most origin fetches at once (root); <= 0: the default.
    pub pull_workers: i64,
    /// Bytes per second from origins; 0: no cap.
    pub origin_rate: i64,
    /// Bytes per second from peers; 0: no cap.
    pub peer_rate: i64,
    /// The segment size for new manifests; 0: the catalog's or the default.
    pub segment_size: i64,
    /// Named local requests (Go `*request.Registry`; None is nil).
    pub requests: Option<request::Registry>,
    /// Most bytes the store may hold; 0: no budget.
    pub disk_budget: i64,
    /// Copy whole files the store already holds with the same sha256.
    pub dedup: bool,
    /// Nodes to relay for, host:port.
    pub relay_for: Vec<String>,
}

/// Go's `*daemon.Daemon`.
pub struct Daemon {
    cfg: Config,
}

/// An error the reconcile loop reports to `run`'s callback.
#[derive(Debug, Clone)]
pub struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Go's `daemon.New`: builds a Daemon from cfg.
pub fn new(cfg: Config) -> Arc<Daemon> {
    Arc::new(Daemon { cfg })
}

/// Go's `daemon.ParseRelayFor`: the items of a comma-separated list,
/// trimmed, without empty ones.
pub fn parse_relay_for(list: &str) -> Vec<String> {
    list.split(',')
        .map(str::trim)
        .filter(|a| !a.is_empty())
        .map(str::to_string)
        .collect()
}

impl Daemon {
    /// Go's `IsWANEligible`: whether this node is a root.
    pub fn is_wan_eligible(&self) -> bool {
        self.cfg.roles.iter().any(|r| r == "root")
    }

    /// Go's `Status`.
    pub fn status(&self) -> StatusResponse {
        StatusResponse {
            node_id: self.cfg.node_id.clone(),
            roles: self.cfg.roles.clone(),
            models: Vec::new(),
            disk: None,
        }
    }

    /// Go's `Run(ctx, interval, onErr)`: reconciles every interval until
    /// `cancel` fires. The stand-in only waits.
    pub async fn run<F>(&self, cancel: CancellationToken, interval: Duration, on_err: F)
    where
        F: Fn(Error) + Send + Sync + 'static,
    {
        let _ = (interval, on_err);
        cancel.cancelled().await;
    }
}

impl StatusProvider for Daemon {
    fn status(&self) -> StatusResponse {
        Daemon::status(self)
    }
}

impl Puller for Daemon {
    fn manifest<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        _revision: &'a str,
    ) -> BoxFuture<'a, Result<Manifest, server::Error>> {
        async { Err(server::Error::not_pullable()) }.boxed()
    }

    fn pull<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        _revision: &'a str,
        _path: &'a str,
        _start: i64,
        _end: i64,
        _checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<(), server::Error>> {
        async { Err(server::Error::not_pullable()) }.boxed()
    }
}

impl Relayer for Daemon {
    fn relayed_segments<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        _revision: &'a str,
    ) -> BoxFuture<'a, Vec<RelayedHolder>> {
        async { Vec::new() }.boxed()
    }

    fn relay<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        _revision: &'a str,
        _path: &'a str,
        _req: &'a Request,
    ) -> BoxFuture<'a, Result<(RelayResponse, server::DoneFn), server::Error>> {
        async { Err(server::Error::not_relayed()) }.boxed()
    }
}

impl Requests for Daemon {
    fn put_request(&self, _r: NamedRequest) -> Result<RequestStatus, request::Error> {
        Err(request::Error::Other(
            "daemon stand-in: requests are not supported".to_string(),
        ))
    }

    fn request_status(&self, _name: &str) -> Option<RequestStatus> {
        None
    }

    fn wait_request<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _name: &'a str,
    ) -> BoxFuture<'a, Option<RequestStatus>> {
        async { None }.boxed()
    }

    fn delete_request(&self, _name: &str) -> Result<bool, request::Error> {
        Ok(false)
    }

    fn list_requests(&self) -> Vec<RequestStatus> {
        Vec::new()
    }

    fn catalog_models(&self) -> Vec<CatalogModel> {
        Vec::new()
    }
}
