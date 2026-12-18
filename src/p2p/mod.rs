//! Peer-to-peer WAN distribution: metadata resolution, verified piece
//! downloading, optional seeding, and streaming metadata publishing.

pub mod manifest;
#[cfg(feature = "p2p")]
pub mod natpmp;
#[cfg(all(test, feature = "p2p"))]
mod p2p_test;
pub mod publish;
#[cfg(feature = "p2p")]
mod session;
#[cfg(feature = "p2p")]
mod storage;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::catalog::{Model, parse_magnet_hashes};
use crate::store::{Manifest, RevisionState, Store};
use crate::transfer::Fetcher;
#[cfg(feature = "p2p")]
use crate::want;

#[cfg(feature = "p2p")]
pub use session::P2pFetcher;
#[cfg(feature = "p2p")]
use session::P2pSession;

/// Error fragment identifying a peer-to-peer-only model blocked by `--no-p2p`.
pub const ERR_P2P_DISABLED: &str = "peer-to-peer downloads are disabled";

/// Graceful error message for a peer-to-peer-only model when peer-to-peer is disabled.
pub fn p2p_disabled_error(model: &str, revision: &str) -> String {
    format!(
        "model {model:?}@{revision:?} is only available via peer-to-peer, but {ERR_P2P_DISABLED} (remove --no-p2p to enable)"
    )
}

/// Configuration for the daemon's peer-to-peer subsystem.
#[derive(Clone, Debug)]
pub struct P2pConfig {
    /// Whether peer-to-peer downloads are enabled (defaults to `true`).
    pub enabled: bool,
    /// Whether to seed verified holdings back to the public peer-to-peer network (defaults to `false`).
    pub seed: bool,
    /// Download rate cap in bytes/sec (0 = unlimited).
    pub download_rate: i64,
    /// Upload/seeding rate cap in bytes/sec (0 = unlimited).
    pub seed_rate: i64,
    /// Enable NAT-PMP port mapping on home networks (defaults to `false`).
    pub port_map: bool,
    /// Peer-to-peer TCP listen port (0 = OS-assigned).
    pub listen_port: u16,
    /// Directory containing `catalog.toml`, searched for sidecar `.p2p` metadata files.
    pub catalog_dir: Option<PathBuf>,
    /// Enable public DHT discovery (defaults to `true`; tests set `false`).
    pub dht_enabled: bool,
    /// Bind peer-to-peer listener to `127.0.0.1` only (tests).
    pub loopback_only: bool,
    /// Optional explicit peer addresses to connect on session start (tests).
    pub bootstrap_peers: Vec<SocketAddr>,
    /// Optional stall timeout before falling back to a configured Hub repo.
    pub fallback_timeout: Option<Duration>,
}

impl Default for P2pConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            seed: false,
            download_rate: 0,
            seed_rate: 0,
            port_map: false,
            listen_port: 0,
            catalog_dir: None,
            dht_enabled: true,
            loopback_only: false,
            bootstrap_peers: Vec::new(),
            fallback_timeout: None,
        }
    }
}

/// Manages per-model peer-to-peer sessions for a [`crate::daemon::Daemon`].
pub struct P2pManager {
    cfg: P2pConfig,
    #[cfg(feature = "p2p")]
    store: Store,
    #[cfg(feature = "p2p")]
    sessions: Mutex<HashMap<String, Arc<P2pSession>>>,
    #[cfg(not(feature = "p2p"))]
    _sessions: Mutex<HashMap<String, ()>>,
}

impl P2pManager {
    /// Creates a new manager bound to `store` and `cfg`.
    pub fn new(store: Store, cfg: P2pConfig) -> Self {
        #[cfg(not(feature = "p2p"))]
        let _ = store;
        Self {
            cfg,
            #[cfg(feature = "p2p")]
            store,
            #[cfg(feature = "p2p")]
            sessions: Mutex::new(HashMap::new()),
            #[cfg(not(feature = "p2p"))]
            _sessions: Mutex::new(HashMap::new()),
        }
    }

    /// Whether peer-to-peer downloads are enabled on this node.
    pub fn is_enabled(&self) -> bool {
        self.cfg.enabled
    }

    /// Whether opt-in peer-to-peer seeding is enabled on this node.
    pub fn is_seeding_enabled(&self) -> bool {
        self.cfg.enabled && self.cfg.seed
    }

    /// Resolves a manifest for a magnet-configured model from local sidecar
    /// metadata or BEP 9 peer metadata exchange.
    pub async fn resolve_manifest(
        &self,
        cancel: &CancellationToken,
        m: &Model,
        default_segment_size: i64,
    ) -> Result<Manifest, String> {
        if !self.cfg.enabled {
            return Err(p2p_disabled_error(&m.name, &m.revision));
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = (cancel, default_segment_size);
            return Err(format!(
                "model {:?}@{:?} requires peer-to-peer support, which is not compiled into this binary",
                m.name, m.revision
            ));
        }
        #[cfg(feature = "p2p")]
        {
            let sess = self.get_or_create_session(m)?;
            sess.resolve_manifest(cancel, default_segment_size).await
        }
    }

    /// Returns a [`Fetcher`] backed by `m`'s peer-to-peer session, attaching
    /// `mf` and `rs` so verified store bytes are shared immediately.
    pub fn fetcher(
        &self,
        m: &Model,
        mf: Option<Arc<Manifest>>,
        rs: Option<Arc<RevisionState>>,
    ) -> Result<Option<Arc<dyn Fetcher>>, String> {
        if !self.cfg.enabled || !m.source.has_magnet() {
            return Ok(None);
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = (mf, rs);
            return Ok(None);
        }
        #[cfg(feature = "p2p")]
        {
            let sess = self.get_or_create_session(m)?;
            if let (Some(mf), Some(rs)) = (mf, rs) {
                sess.attach_state(mf, rs);
            }
            let has_fallback = m.source.has_repo();
            Ok(Some(Arc::new(P2pFetcher::new(sess, has_fallback))))
        }
    }

    /// Selects wanted file paths on an active session so unwanted whole files
    /// are skipped under partial selections.
    pub fn select_files(&self, m: &Model, paths: &[&str]) {
        #[cfg(feature = "p2p")]
        if self.cfg.enabled
            && m.source.has_magnet()
            && let Ok(sess) = self.get_or_create_session(m)
        {
            let _ = sess.select_paths(paths);
        }
        #[cfg(not(feature = "p2p"))]
        let _ = (m, paths);
    }

    /// Called once a magnet model's wanted files are verified in the store:
    /// stops the session if `--p2p-seed` is off, or rechecks and starts seeding
    /// if `--p2p-seed` is on.
    pub async fn on_model_ready(
        &self,
        m: &Model,
        mf: Arc<Manifest>,
        rs: Arc<RevisionState>,
    ) -> Result<(), String> {
        if !self.cfg.enabled || !m.source.has_magnet() {
            return Ok(());
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = (mf, rs);
            return Ok(());
        }
        #[cfg(feature = "p2p")]
        {
            let key = want::key(&m.name, &m.revision);
            if !self.cfg.seed {
                let sess = self
                    .sessions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&key);
                if let Some(s) = sess {
                    s.finish_download(false).await?;
                }
                return Ok(());
            }
            let sess = self.get_or_create_session(m)?;
            sess.attach_state(mf, rs);
            sess.finish_download(true).await
        }
    }

    /// Stops every active peer-to-peer session cleanly (called on daemon shutdown).
    pub fn stop_all(&self) {
        #[cfg(feature = "p2p")]
        {
            let sessions: Vec<Arc<P2pSession>> = self
                .sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .drain()
                .map(|(_, s)| s)
                .collect();
            for s in sessions {
                s.stop();
            }
        }
    }

    /// Returns whether a live session exists for `model@revision` and whether it is seeding.
    pub fn session_state(&self, model: &str, revision: &str) -> (bool, bool) {
        #[cfg(feature = "p2p")]
        {
            let key = want::key(model, revision);
            let guard = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            match guard.get(&key) {
                Some(s) => (!s.is_stopped(), s.is_seeding()),
                None => (false, false),
            }
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = (model, revision);
            (false, false)
        }
    }

    /// Returns the bound peer-to-peer TCP address for `model@revision`, if running.
    pub fn listen_addr(&self, model: &str, revision: &str) -> Option<SocketAddr> {
        #[cfg(feature = "p2p")]
        {
            let key = want::key(model, revision);
            let guard = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            guard.get(&key).and_then(|s| s.listen_addr())
        }
        #[cfg(not(feature = "p2p"))]
        {
            let _ = (model, revision);
            None
        }
    }

    #[cfg(feature = "p2p")]
    fn get_or_create_session(&self, m: &Model) -> Result<Arc<P2pSession>, String> {
        let key = want::key(&m.name, &m.revision);
        {
            let guard = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(existing) = guard.get(&key)
                && !existing.is_stopped()
            {
                return Ok(existing.clone());
            }
        }
        let sidecar = self
            .cfg
            .catalog_dir
            .as_deref()
            .and_then(|dir| find_sidecar_metadata(dir, m));
        let sess = P2pSession::new(m, &self.store, &self.cfg, sidecar.as_deref())?;
        let mut guard = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        Ok(guard.entry(key).or_insert_with(|| sess).clone())
    }
}

/// Locates an optional sidecar peer-to-peer metadata file beside `catalog.toml`.
///
/// Checks `<v2_hash>.p2p`, `<v1_hash>.p2p`, `<name>.p2p` (and standard `.torrent`
/// fallback filenames if present on disk).
pub fn find_sidecar_metadata(dir: &Path, m: &Model) -> Option<PathBuf> {
    let mut names = Vec::new();
    if let Ok(hashes) = parse_magnet_hashes(&m.source.magnet) {
        if let Some(v2) = hashes.v2 {
            names.push(format!("{v2}.p2p"));
            names.push(format!("{v2}.torrent"));
        }
        if let Some(v1) = hashes.v1 {
            names.push(format!("{v1}.p2p"));
            names.push(format!("{v1}.torrent"));
        }
    }
    names.push(format!("{}.p2p", m.name));
    names.push(format!("{}.torrent", m.name));
    for name in names {
        let p = dir.join(name);
        if p.is_file() {
            return Some(p);
        }
    }
    None
}
