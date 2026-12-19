//! Per-model peer-to-peer session, inbound TCP wire listener, and [`Fetcher`]
//! adapter.
//!
//! One [`P2pSession`] exists per catalog revision configured with a `magnet`
//! URI while downloading or seeding. It wraps `bittorrent_rs::TorrentSession`,
//! installs [`StoreBlockStorage`], and runs a lightweight inbound TCP listener
//! so peers can fetch verified pieces and BEP 9 metadata from this node during
//! downloads and when `--p2p-seed` is enabled.

#[cfg(feature = "p2p")]
use std::collections::{BTreeMap, HashSet};
#[cfg(feature = "p2p")]
use std::io::Cursor;
#[cfg(feature = "p2p")]
use std::net::{SocketAddr, TcpListener, TcpStream};
#[cfg(feature = "p2p")]
use std::path::{Path, PathBuf};
#[cfg(feature = "p2p")]
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
#[cfg(feature = "p2p")]
use std::sync::{Arc, Mutex};
#[cfg(feature = "p2p")]
use std::time::{Duration, Instant};

#[cfg(feature = "p2p")]
use bittorrent_rs::internals::TorrentContext;
#[cfg(feature = "p2p")]
use bittorrent_rs::peer_network::{PeerNetwork, TcpSocket};
#[cfg(feature = "p2p")]
use bittorrent_rs::{
    MetaInfoFile, Peer, PeerDetails, PeerMessage, SessionConfig, Socket, StreamingPieceSelector,
    TorrentContextStatus, TorrentSession,
};
#[cfg(feature = "p2p")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "p2p")]
use super::P2pConfig;
#[cfg(feature = "p2p")]
use super::manifest::{manifest_from_metainfo, verify_metadata_matches_magnet};
#[cfg(feature = "p2p")]
use super::natpmp::PortMapGuard;
#[cfg(feature = "p2p")]
use super::storage::StoreBlockStorage;
#[cfg(feature = "p2p")]
use crate::catalog::{Model, parse_magnet_hashes};
#[cfg(feature = "p2p")]
use crate::source::BoxFuture;
#[cfg(feature = "p2p")]
use crate::store::{Manifest, RevisionState, Store};
#[cfg(feature = "p2p")]
use crate::transfer::{self, Claims, Ctx, Fetched, Fetcher};

/// Poll interval while waiting for verified peer-to-peer pieces or metadata.
#[cfg(feature = "p2p")]
const WAIT_POLL: Duration = Duration::from_millis(50);

/// Default stall window before falling back from peer-to-peer to a configured Hub repo.
#[cfg(feature = "p2p")]
pub(crate) const DEFAULT_FALLBACK_TIMEOUT: Duration = Duration::from_secs(15);

/// Live peer-to-peer session for a single `model@revision`.
#[cfg(feature = "p2p")]
pub(crate) struct P2pSession {
    model: Model,
    store: Store,
    session_dir: PathBuf,
    stage_dir: PathBuf,
    session_config: SessionConfig,
    download_rate: i64,
    seed_rate: i64,
    inner: Mutex<SessionInner>,
    shared_ctx: Arc<Mutex<Arc<Mutex<TorrentContext>>>>,
    piece_cursor: Arc<AtomicU32>,
    active_pieces: Mutex<BTreeMap<u32, usize>>,
    storage: Mutex<Option<Arc<StoreBlockStorage>>>,
    selected: Mutex<HashSet<usize>>,
    stop_listener: Arc<AtomicBool>,
    listen_addr: Mutex<Option<SocketAddr>>,
    bootstrap_peers: Mutex<Vec<SocketAddr>>,
    fallback_timeout: Duration,
    seeding: AtomicBool,
    stopped: AtomicBool,
}

#[cfg(feature = "p2p")]
struct SessionInner {
    session: TorrentSession,
    started: bool,
    port_map: Option<PortMapGuard>,
}

/// Tracks active `fetch_range` piece ranges, steers the streaming selector
/// cursor, and propagates active pieces into connected peers' Priority-1
/// `suggested_pieces` lists so `bittorrent-rs`'s `next_block_request_for_peer`
/// completes requested segments in order instead of scattering randomly.
#[cfg(feature = "p2p")]
struct ActivePieceGuard<'a> {
    session: &'a P2pSession,
    context: Arc<Mutex<TorrentContext>>,
    first: u32,
    last: u32,
}

#[cfg(feature = "p2p")]
impl<'a> ActivePieceGuard<'a> {
    fn new(
        session: &'a P2pSession,
        context: Arc<Mutex<TorrentContext>>,
        first: u32,
        last: u32,
    ) -> Self {
        {
            let mut active = session
                .active_pieces
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for piece in first..=last {
                *active.entry(piece).or_insert(0) += 1;
            }
            if let Some((&min_piece, _)) = active.iter().next() {
                session.piece_cursor.store(min_piece, Ordering::Relaxed);
            }
        }
        session.sync_suggested_pieces(&context);
        Self {
            session,
            context,
            first,
            last,
        }
    }
}

#[cfg(feature = "p2p")]
impl Drop for ActivePieceGuard<'_> {
    fn drop(&mut self) {
        {
            let mut active = self
                .session
                .active_pieces
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for piece in self.first..=self.last {
                if let Some(count) = active.get_mut(&piece) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        active.remove(&piece);
                    }
                }
            }
            if let Some((&min_piece, _)) = active.iter().next() {
                self.session
                    .piece_cursor
                    .store(min_piece, Ordering::Relaxed);
            }
        }
        self.session.sync_suggested_pieces(&self.context);
    }
}

#[cfg(feature = "p2p")]
impl P2pSession {
    /// Creates a new peer-to-peer session for `m`, bootstrapping from a local
    /// metadata file if present or from `m.source.magnet` via BEP 9 otherwise.
    pub(crate) fn new(
        m: &Model,
        store: &Store,
        cfg: &P2pConfig,
        metadata_file: Option<&Path>,
    ) -> Result<Arc<Self>, String> {
        let hashes = parse_magnet_hashes(&m.source.magnet)?;
        let session_dir = session_dir_for(store, &m.name, &m.revision)?;
        let stage_dir = session_dir.join("stage");
        std::fs::create_dir_all(&session_dir)
            .map_err(|e| format!("create peer-to-peer session dir: {e}"))?;

        let cached_meta = session_dir.join("metadata.p2p");
        let meta_source = metadata_file
            .filter(|p| p.exists())
            .or_else(|| cached_meta.exists().then_some(cached_meta.as_path()));

        let mut sc = SessionConfig {
            dht_enabled: cfg.dht_enabled,
            enable_pex: true,
            enable_webtorrent: false,
            enable_async_verification: false,
            skip_hash_check: true,
            ..SessionConfig::default()
        };
        if cfg.listen_port != 0 {
            sc.listen_port = cfg.listen_port;
        }

        // Bind our inbound TCP listener first so the session advertises the exact port.
        let bind_host = if cfg.loopback_only {
            "127.0.0.1"
        } else {
            "0.0.0.0"
        };
        let tcp_listener = TcpListener::bind((bind_host, cfg.listen_port))
            .map_err(|e| format!("bind peer-to-peer listener: {e}"))?;
        let bound_addr = tcp_listener
            .local_addr()
            .map_err(|e| format!("peer-to-peer listener addr: {e}"))?;
        sc.listen_port = bound_addr.port();

        let piece_cursor = Arc::new(AtomicU32::new(0));
        let (session, storage) = if let Some(path) = meta_source {
            let bytes = std::fs::read(path)
                .map_err(|e| format!("read peer-to-peer metadata {}: {e}", path.display()))?;
            let mut meta = MetaInfoFile::from_bytes(&bytes);
            meta.parse()
                .map_err(|e| format!("parse peer-to-peer metadata {}: {e}", path.display()))?;
            verify_metadata_matches_magnet(&meta, &m.source.magnet)?;
            let sess = TorrentSession::builder(path, &stage_dir)
                .config(sc.clone())
                .with_selector(Arc::new(StreamingPieceSelector::new(
                    piece_cursor.clone(),
                    16,
                )))
                .build()
                .map_err(|e| format!("create peer-to-peer session: {e}"))?;
            let stor = install_storage(&sess, store, m, &meta, stage_dir.clone())?;
            if path != cached_meta {
                let _ = write_atomic_bytes(&cached_meta, &bytes);
            }
            // Populate info_dict_bytes so inbound peers can also fetch BEP 9 metadata from us.
            if let Some(info_bytes) = extract_raw_info_dict(&bytes) {
                let ctx_arc = sess.context();
                let mut ctx = ctx_arc.lock().unwrap_or_else(|p| p.into_inner());
                ctx.metadata_size = Some(info_bytes.len());
                ctx.info_dict_bytes = Some(info_bytes);
            }
            (sess, Some(stor))
        } else {
            let _ = hashes;
            // Start a metadata-only magnet bootstrap session. Point download_path
            // at a 0-byte sentinel file so bittorrent-rs's transition_from_metadata
            // never preallocates or SHA-1 scans gigabytes of empty sparse files
            // while holding the context mutex; resolve_manifest intercepts the
            // assembled metadata pieces and rebuilds the download session cleanly
            // with skip_hash_check=true and StoreBlockStorage.
            let sess = TorrentSession::from_magnet(&m.source.magnet, &stage_dir)
                .config(sc.clone())
                .select_files(&[])
                .build()
                .map_err(|e| format!("create peer-to-peer session from magnet: {e}"))?;
            let no_alloc = session_dir.join("no-alloc");
            let _ = std::fs::write(&no_alloc, b"");
            {
                let ctx_arc = sess.context();
                let mut ctx = ctx_arc.lock().unwrap_or_else(|p| p.into_inner());
                ctx.download_path = no_alloc;
            }
            (sess, None)
        };

        if cfg.download_rate > 0 {
            session.set_download_limit(cfg.download_rate as u64);
        }
        if cfg.seed_rate > 0 {
            session.set_upload_limit(cfg.seed_rate as u64);
        }

        let port_map = if cfg.port_map {
            PortMapGuard::start(bound_addr.port())
        } else {
            None
        };

        let shared_ctx = Arc::new(Mutex::new(session.context()));
        let stop_listener = Arc::new(AtomicBool::new(false));
        spawn_inbound_listener(tcp_listener, shared_ctx.clone(), stop_listener.clone());

        Ok(Arc::new(Self {
            model: m.clone(),
            store: store.clone(),
            session_dir,
            stage_dir,
            session_config: sc,
            download_rate: cfg.download_rate,
            seed_rate: cfg.seed_rate,
            inner: Mutex::new(SessionInner {
                session,
                started: false,
                port_map,
            }),
            shared_ctx,
            piece_cursor,
            active_pieces: Mutex::new(BTreeMap::new()),
            storage: Mutex::new(storage),
            selected: Mutex::new(HashSet::new()),
            stop_listener,
            listen_addr: Mutex::new(Some(bound_addr)),
            bootstrap_peers: Mutex::new(cfg.bootstrap_peers.clone()),
            fallback_timeout: cfg.fallback_timeout.unwrap_or(DEFAULT_FALLBACK_TIMEOUT),
            seeding: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        }))
    }

    /// The TCP socket address this session accepts incoming peer connections on.
    pub(crate) fn listen_addr(&self) -> Option<SocketAddr> {
        *self.listen_addr.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether this session is actively seeding verified data.
    pub(crate) fn is_seeding(&self) -> bool {
        self.seeding.load(Ordering::SeqCst)
    }

    /// Whether this session has been stopped.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Attaches the revision's manifest and state to storage so reads serve
    /// verified canonical store bytes.
    pub(crate) fn attach_state(&self, mf: Arc<Manifest>, rs: Arc<RevisionState>) {
        if let Some(stor) = self
            .storage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            stor.attach_state(mf, rs);
        }
    }

    /// Starts the underlying `TorrentSession` if not already running.
    pub(crate) fn ensure_started(&self) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if !inner.started {
            inner
                .session
                .start()
                .map_err(|e| format!("start peer-to-peer session: {e}"))?;
            inner.started = true;
            self.stopped.store(false, Ordering::SeqCst);
            let ctx_arc = inner.session.context();
            let ih = ctx_arc
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .info_hash
                .clone();
            let peers = self
                .bootstrap_peers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            for addr in &peers {
                let _ = inner.session.connect_and_download_peer(PeerDetails {
                    info_hash: ih.clone(),
                    ip: addr.ip().to_string(),
                    port: addr.port(),
                    peer_id: None,
                });
            }
        }
        Ok(())
    }

    /// Resolves a `model-loader` [`Manifest`] from local metadata or by waiting
    /// for BEP 9 metadata exchange to complete.
    pub(crate) async fn resolve_manifest(
        self: &Arc<Self>,
        cancel: &CancellationToken,
        default_segment_size: i64,
    ) -> Result<Manifest, String> {
        let cached = self.session_dir.join("metadata.p2p");
        let has_storage = self
            .storage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        if cached.exists() && has_storage {
            let bytes = std::fs::read(&cached)
                .map_err(|e| format!("read cached peer-to-peer metadata: {e}"))?;
            return super::manifest::manifest_from_metadata_bytes(
                &self.model,
                &bytes,
                default_segment_size,
            );
        }

        self.ensure_started()?;
        let context = {
            let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.session.context()
        };

        loop {
            if cancel.is_cancelled() {
                return Err("context canceled".to_string());
            }
            let maybe_info = {
                let mut ctx = context.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(ref info) = ctx.info_dict_bytes {
                    Some(info.clone())
                } else if let Some(size) = ctx.metadata_size
                    && size > 0
                {
                    let num_pieces = size.div_ceil(16384);
                    if ctx.metadata_pieces.len() == num_pieces {
                        let mut assembled = Vec::with_capacity(size);
                        let mut ok = true;
                        for p in 0..num_pieces as u32 {
                            if let Some(chunk) = ctx.metadata_pieces.get(&p) {
                                assembled.extend_from_slice(chunk);
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            assembled.truncate(size);
                            // Claim metadata completion under the lock so no peer worker
                            // enters bittorrent-rs's transition_from_metadata.
                            ctx.info_dict_bytes = Some(assembled.clone());
                            Some(assembled)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(info_bytes) = maybe_info {
                let meta_bytes = wrap_info_dict_bytes(&info_bytes, &self.model.source.magnet);
                let mut meta = MetaInfoFile::from_bytes(&meta_bytes);
                let valid = meta
                    .parse()
                    .map_err(|e| format!("parse peer-to-peer metadata from peer: {e}"))
                    .and_then(|()| {
                        verify_metadata_matches_magnet(&meta, &self.model.source.magnet)
                    });
                if valid.is_err() {
                    {
                        let mut ctx = context.lock().unwrap_or_else(|p| p.into_inner());
                        ctx.metadata_pieces.clear();
                        ctx.requested_metadata_pieces.clear();
                        ctx.info_dict_bytes = None;
                    }
                    tokio::select! {
                        () = cancel.cancelled() => return Err("context canceled".to_string()),
                        () = tokio::time::sleep(WAIT_POLL) => continue,
                    }
                }
                // Carry over any live peers discovered during BEP 9 exchange so
                // piece downloads start immediately on the rebuilt session.
                let discovered: Vec<SocketAddr> = {
                    let ctx = context.lock().unwrap_or_else(|p| p.into_inner());
                    let swarm = ctx.peer_swarm.read().unwrap_or_else(|p| p.into_inner());
                    swarm
                        .values()
                        .filter_map(|p| {
                            let pg = p.lock().ok()?;
                            let ip: std::net::IpAddr = pg.ip.parse().ok()?;
                            (pg.port > 0).then(|| SocketAddr::new(ip, pg.port))
                        })
                        .collect()
                };
                if !discovered.is_empty() {
                    let mut bp = self
                        .bootstrap_peers
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    for addr in discovered {
                        if !bp.contains(&addr) && bp.len() < 64 {
                            bp.push(addr);
                        }
                    }
                }

                write_atomic_bytes(&cached, &meta_bytes)
                    .map_err(|e| format!("cache peer-to-peer metadata: {e}"))?;
                self.rebuild_from_cached_metadata(&cached, &meta, &info_bytes)?;
                let _ = std::fs::remove_file(self.session_dir.join("no-alloc"));
                return manifest_from_metainfo(&self.model, &meta, default_segment_size);
            }
            tokio::select! {
                () = cancel.cancelled() => return Err("context canceled".to_string()),
                () = tokio::time::sleep(WAIT_POLL) => {}
            }
        }
    }

    /// Replaces the bootstrap magnet session with a standard download session
    /// backed by [`StoreBlockStorage`] and `skip_hash_check=true`.
    fn rebuild_from_cached_metadata(
        &self,
        cached: &Path,
        meta: &MetaInfoFile,
        info_bytes: &[u8],
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let _ = inner.session.stop();
        let sess = TorrentSession::builder(cached, &self.stage_dir)
            .config(self.session_config.clone())
            .with_selector(Arc::new(StreamingPieceSelector::new(
                self.piece_cursor.clone(),
                16,
            )))
            .build()
            .map_err(|e| format!("create peer-to-peer session from cached metadata: {e}"))?;
        let stor = install_storage(
            &sess,
            &self.store,
            &self.model,
            meta,
            self.stage_dir.clone(),
        )?;
        {
            let ctx_arc = sess.context();
            let mut ctx = ctx_arc.lock().unwrap_or_else(|p| p.into_inner());
            ctx.metadata_size = Some(info_bytes.len());
            ctx.info_dict_bytes = Some(info_bytes.to_vec());
        }
        if self.download_rate > 0 {
            sess.set_download_limit(self.download_rate as u64);
        }
        if self.seed_rate > 0 {
            sess.set_upload_limit(self.seed_rate as u64);
        }
        *self.shared_ctx.lock().unwrap_or_else(|p| p.into_inner()) = sess.context();
        inner.session = sess;
        inner.started = false;
        *self.storage.lock().unwrap_or_else(|p| p.into_inner()) = Some(stor);
        Ok(())
    }

    /// Selects the given manifest paths for download via BEP 53 file selection,
    /// skipping unselected whole files.
    pub(crate) fn select_paths(&self, paths: &[&str]) -> Result<(), String> {
        let stor_opt = self
            .storage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(stor) = stor_opt else {
            return Ok(());
        };
        let mut sel = self.selected.lock().unwrap_or_else(|p| p.into_inner());
        let mut changed = false;
        for path in paths {
            if let Some(mf) = stor.file_by_path(path)
                && sel.insert(mf.index)
            {
                changed = true;
            }
        }
        if !changed {
            return Ok(());
        }
        let mut indices: Vec<usize> = sel.iter().copied().collect();
        indices.sort_unstable();
        drop(sel);
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .session
            .select_files(&indices)
            .map_err(|e| format!("select peer-to-peer files: {e}"))
    }

    /// Waits for all pieces overlapping `[offset, offset+length)` of `path` to
    /// be verified locally, then reads and returns the verified bytes.
    pub(crate) async fn fetch_range(
        self: &Arc<Self>,
        ctx: &Ctx,
        path: &str,
        offset: i64,
        length: i64,
        has_fallback: bool,
    ) -> Result<Vec<u8>, transfer::Error> {
        if offset < 0 || length < 0 {
            return Err(transfer::Error::other(format!(
                "peer-to-peer: invalid byte range {offset}+{length}"
            )));
        }
        if length == 0 {
            return Ok(Vec::new());
        }
        self.select_paths(&[path]).map_err(transfer::Error::other)?;
        self.ensure_started().map_err(transfer::Error::other)?;

        let stor = self
            .storage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| transfer::Error::other("peer-to-peer metadata not yet resolved"))?;
        let mf = stor
            .file_by_path(path)
            .ok_or_else(transfer::Error::range_unavailable)?;
        let start_global = mf.offset + offset as u64;
        let end_global = start_global + length as u64;
        if offset as u64 + length as u64 > mf.length {
            return Err(transfer::Error::other(format!(
                "peer-to-peer: range {offset}+{length} exceeds {} bytes of {path}",
                mf.length
            )));
        }

        let context = {
            let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.session.context()
        };
        let piece_len = {
            let tc = context.lock().unwrap_or_else(|p| p.into_inner());
            u64::from(tc.piece_length)
        };
        if piece_len == 0 {
            return Err(transfer::Error::range_unavailable());
        }
        let first_piece = (start_global / piece_len) as u32;
        let last_piece = ((end_global - 1) / piece_len) as u32;
        let _piece_guard = ActivePieceGuard::new(self, context.clone(), first_piece, last_piece);

        let mut last_progress_at = Instant::now();
        let mut last_sync_at = Instant::now();
        let mut last_done_bytes = {
            let tc = context.lock().unwrap_or_else(|p| p.into_inner());
            tc.total_bytes_downloaded.load(Ordering::Relaxed)
        };

        loop {
            if let Some(e) = ctx.err() {
                return Err(e);
            }
            if last_sync_at.elapsed() >= Duration::from_millis(500) {
                self.sync_suggested_pieces(&context);
                last_sync_at = Instant::now();
            }
            let (all_ready, done_bytes, ended) = {
                let tc = context.lock().unwrap_or_else(|p| p.into_inner());
                let ready = (first_piece..=last_piece).all(|p| tc.is_piece_local(p));
                let downloaded = tc.total_bytes_downloaded.load(Ordering::Relaxed);
                let ended = tc.status == TorrentContextStatus::Ended;
                (ready, downloaded, ended)
            };
            if all_ready {
                let path_owned = path.to_string();
                let stor2 = stor.clone();
                let data = tokio::task::spawn_blocking(move || {
                    stor2.read_verified_range(&path_owned, offset as u64, length as usize)
                })
                .await
                .map_err(|e| transfer::Error::other(format!("peer-to-peer read task: {e}")))?
                .map_err(|e| transfer::Error::other(format!("peer-to-peer read {path}: {e}")))?;
                return Ok(data);
            }
            if ended {
                return Err(transfer::Error::range_unavailable());
            }
            if done_bytes > last_done_bytes {
                last_done_bytes = done_bytes;
                last_progress_at = Instant::now();
            } else if has_fallback && last_progress_at.elapsed() >= self.fallback_timeout {
                return Err(transfer::Error::range_unavailable());
            }
            tokio::select! {
                () = ctx.cancel.cancelled() => {
                    return Err(ctx.err().unwrap_or_else(|| {
                        transfer::Error::new(transfer::ErrorKind::Canceled, "context canceled")
                    }));
                }
                () = tokio::time::sleep(WAIT_POLL) => {}
            }
        }
    }

    /// Syncs the sorted active requested piece indices (capped to 64 pieces)
    /// into every connected peer's `suggested_pieces` list so
    /// `bittorrent-rs`'s Priority-1 block scheduler prioritizes active segments.
    /// Uses non-nested locks and `try_lock` on peers to prevent deadlocks.
    fn sync_suggested_pieces(&self, context: &Arc<Mutex<TorrentContext>>) {
        const MAX_SUGGESTED: usize = 64;
        let active: Vec<u32> = {
            let map = self.active_pieces.lock().unwrap_or_else(|p| p.into_inner());
            map.keys().copied().take(MAX_SUGGESTED).collect()
        };
        let (wanted, peer_swarm) = {
            let tc = context.lock().unwrap_or_else(|p| p.into_inner());
            let wanted: Vec<u32> = active
                .into_iter()
                .filter(|&p| !tc.is_piece_local(p))
                .collect();
            (wanted, tc.peer_swarm.clone())
        };
        let peers: Vec<Arc<Mutex<Peer>>> = {
            let swarm = peer_swarm.read().unwrap_or_else(|p| p.into_inner());
            swarm.values().cloned().collect()
        };
        for peer in peers {
            if let Ok(mut pg) = peer.try_lock() {
                pg.suggested_pieces = wanted.clone();
            }
        }
    }

    /// Transitions the session after a model completes or reconciles:
    /// - `seed == false`: stops the session, leaves DHT, and removes staging files.
    /// - `seed == true`: switches storage to canonical `<store>/models/`, runs
    ///   `recheck_pieces`, and starts seeding verified holdings.
    pub(crate) async fn finish_download(&self, seed: bool) -> Result<(), String> {
        if !seed {
            self.stop();
            return Ok(());
        }
        if self.seeding.load(Ordering::SeqCst) {
            return Ok(());
        }
        if let Some(stor) = self
            .storage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            stor.switch_to_store_only();
        }
        let progress = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner
                .session
                .recheck_pieces()
                .map_err(|e| format!("recheck peer-to-peer pieces: {e}"))?
        };
        while !progress.is_complete.load(Ordering::SeqCst) {
            {
                let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                inner.session.drain_verification_results();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.session.drain_verification_results();
            inner
                .session
                .start_seeding()
                .map_err(|e| format!("start peer-to-peer seeding: {e}"))?;
            inner.started = true;
        }
        self.seeding.store(true, Ordering::SeqCst);
        self.stopped.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Stops the session, disconnects peers, releases port mappings, and removes
    /// temporary staging files.
    pub(crate) fn stop(&self) {
        self.stop_listener.store(true, Ordering::SeqCst);
        self.seeding.store(false, Ordering::SeqCst);
        self.stopped.store(true, Ordering::SeqCst);
        if let Ok(mut inner) = self.inner.lock() {
            inner.port_map = None;
            let _ = inner.session.stop();
            inner.started = false;
        }
        if let Ok(guard) = self.storage.lock()
            && let Some(stor) = guard.as_ref()
        {
            stor.cleanup_stage();
        }
    }
}

#[cfg(feature = "p2p")]
impl Drop for P2pSession {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Adapts a [`P2pSession`] to `model-loader`'s [`Fetcher`] trait so the pull
/// loop tries LAN peers, then peer-to-peer, then Hugging Face Hub.
#[cfg(feature = "p2p")]
pub struct P2pFetcher {
    session: Arc<P2pSession>,
    has_fallback: bool,
}

#[cfg(feature = "p2p")]
impl P2pFetcher {
    pub(crate) fn new(session: Arc<P2pSession>, has_fallback: bool) -> Self {
        Self {
            session,
            has_fallback,
        }
    }
}

#[cfg(feature = "p2p")]
impl Fetcher for P2pFetcher {
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, transfer::Error>> {
        Box::pin(async move {
            let bytes = self
                .session
                .fetch_range(ctx, path, offset, length, self.has_fallback)
                .await?;
            Ok(Fetched {
                body: Box::pin(Cursor::new(bytes)),
                claims: Claims {
                    p2p: true,
                    ..Claims::default()
                },
            })
        })
    }
}

#[cfg(feature = "p2p")]
fn install_storage(
    session: &TorrentSession,
    store: &Store,
    m: &Model,
    meta: &MetaInfoFile,
    stage_dir: PathBuf,
) -> Result<Arc<StoreBlockStorage>, String> {
    let root_name = meta.get_name().unwrap_or_default();
    let (_, raw_files) = meta
        .local_files_to_download_list(&stage_dir)
        .map_err(|e| format!("read peer-to-peer file list: {e}"))?;
    let stor = Arc::new(StoreBlockStorage::new(
        store,
        &m.name,
        &m.revision,
        &root_name,
        &raw_files,
        stage_dir.clone(),
    )?);
    // Clean up sparse directory stubs pre-created by bittorrent-rs's default
    // DiskIO backend (under <stage_dir>/<root_name>) so StoreBlockStorage owns
    // all staged files.
    if raw_files.len() > 1 && !root_name.is_empty() {
        let stub_dir = stage_dir.join(&root_name);
        if stub_dir.is_dir() {
            let _ = std::fs::remove_dir_all(&stub_dir);
        }
    }
    let ctx_arc = session.context();
    let mut ctx = ctx_arc.lock().unwrap_or_else(|p| p.into_inner());
    ctx.storage = stor.clone();
    ctx.storage_manager.storage = stor.clone();
    // Work around a bittorrent-rs 0.4.0 bug where verify_v2_block hashes full
    // 16 KiB padded blocks for sub-block files (< 16 KiB) in hybrid metadata
    // instead of truncating to the file length. model-loader verifies every
    // file's exact BEP 52 SHA-256 Merkle root in store::verify_whole_file_from.
    if ctx.files_to_download.len() > 1 {
        for fd in &mut ctx.files_to_download {
            if fd.length < crate::store::MERKLE_BLOCK_SIZE as u64 {
                fd.pieces_root = None;
            }
        }
    }
    // Adjust the final piece length when total_bytes is not an exact multiple
    // of piece_length so peers request the exact tail length.
    if ctx.number_of_pieces > 0 && ctx.piece_length > 0 && ctx.total_bytes_to_download > 0 {
        let rem = (ctx.total_bytes_to_download % u64::from(ctx.piece_length)) as u32;
        if rem > 0 {
            let last = (ctx.number_of_pieces - 1) as u32;
            ctx.set_piece_length(last, rem);
        }
    }
    Ok(stor)
}

#[cfg(feature = "p2p")]
fn session_dir_for(store: &Store, model: &str, revision: &str) -> Result<PathBuf, String> {
    if !Store::valid_model(model) || !Store::valid_revision(revision) {
        return Err(format!("invalid model/revision {model}@{revision}"));
    }
    Ok(store.dir().join("p2p").join(model).join(revision))
}

#[cfg(feature = "p2p")]
fn write_atomic_bytes(path: &Path, data: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Extracts percent-decoded `tr=` tracker URLs from a magnet URI.
#[cfg(feature = "p2p")]
fn magnet_trackers(magnet: &str) -> Vec<String> {
    let Some(query) = magnet.trim().strip_prefix("magnet:?") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "tr"
        {
            let decoded = percent_encoding::percent_decode_str(v)
                .decode_utf8_lossy()
                .trim()
                .to_string();
            if !decoded.is_empty() && !out.contains(&decoded) {
                out.push(decoded);
            }
        }
    }
    out
}

/// Wraps a raw bencoded info dictionary into a valid metadata document,
/// preserving any `tr=` trackers from `magnet` in `announce` / `announce-list`.
#[cfg(feature = "p2p")]
fn wrap_info_dict_bytes(info_bytes: &[u8], magnet: &str) -> Vec<u8> {
    let trackers = magnet_trackers(magnet);
    let primary = trackers.first().map(String::as_str).unwrap_or("");
    let mut out = Vec::with_capacity(info_bytes.len() + 64);
    out.extend_from_slice(b"d8:announce");
    out.extend_from_slice(format!("{}:{primary}", primary.len()).as_bytes());
    if !trackers.is_empty() {
        out.extend_from_slice(b"13:announce-listl");
        for tr in &trackers {
            out.extend_from_slice(format!("l{}:{tr}e", tr.len()).as_bytes());
        }
        out.push(b'e');
    }
    out.extend_from_slice(b"4:info");
    out.extend_from_slice(info_bytes);
    out.push(b'e');
    out
}

/// Extracts the exact raw bencoded `info` value slice from a metadata file.
#[cfg(feature = "p2p")]
pub(crate) fn extract_raw_info_dict(data: &[u8]) -> Option<Vec<u8>> {
    if data.first() != Some(&b'd') {
        return None;
    }
    let mut pos = 1usize;
    while pos < data.len() && data[pos] != b'e' {
        let key_start = pos;
        let key = parse_bencode_bytes(data, &mut pos)?;
        let val_start = pos;
        skip_bencode_value(data, &mut pos)?;
        let val_end = pos;
        if key == b"info" {
            let _ = key_start;
            return Some(data[val_start..val_end].to_vec());
        }
    }
    None
}

#[cfg(feature = "p2p")]
fn parse_bencode_bytes<'a>(data: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let colon = data[*pos..].iter().position(|&b| b == b':')? + *pos;
    let len: usize = std::str::from_utf8(&data[*pos..colon]).ok()?.parse().ok()?;
    let start = colon + 1;
    let end = start.checked_add(len)?;
    if end > data.len() {
        return None;
    }
    *pos = end;
    Some(&data[start..end])
}

#[cfg(feature = "p2p")]
fn skip_bencode_value(data: &[u8], pos: &mut usize) -> Option<()> {
    let &b = data.get(*pos)?;
    match b {
        b'i' => {
            let end = data[*pos + 1..].iter().position(|&c| c == b'e')? + *pos + 1;
            *pos = end + 1;
            Some(())
        }
        b'l' => {
            *pos += 1;
            while *pos < data.len() && data[*pos] != b'e' {
                skip_bencode_value(data, pos)?;
            }
            if data.get(*pos) != Some(&b'e') {
                return None;
            }
            *pos += 1;
            Some(())
        }
        b'd' => {
            *pos += 1;
            while *pos < data.len() && data[*pos] != b'e' {
                parse_bencode_bytes(data, pos)?;
                skip_bencode_value(data, pos)?;
            }
            if data.get(*pos) != Some(&b'e') {
                return None;
            }
            *pos += 1;
            Some(())
        }
        b'0'..=b'9' => {
            parse_bencode_bytes(data, pos)?;
            Some(())
        }
        _ => None,
    }
}

/// Spawns a background thread accepting inbound peer connections on `listener`
/// and serving verified pieces + BEP 9 metadata from `context`.
#[cfg(feature = "p2p")]
fn spawn_inbound_listener(
    listener: TcpListener,
    shared_ctx: Arc<Mutex<Arc<Mutex<TorrentContext>>>>,
    stop: Arc<AtomicBool>,
) {
    let _ = listener.set_nonblocking(true);
    let _ = std::thread::Builder::new()
        .name("p2p-accept".to_string())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, addr)) => {
                        let ctx = shared_ctx.lock().unwrap_or_else(|p| p.into_inner()).clone();
                        let stop_conn = stop.clone();
                        let _ = std::thread::Builder::new()
                            .name("p2p-inbound".to_string())
                            .spawn(move || {
                                if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                                    .enable_all()
                                    .build()
                                {
                                    rt.block_on(handle_inbound_peer(stream, addr, ctx, stop_conn));
                                }
                            });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => break,
                }
            }
        });
}

#[cfg(feature = "p2p")]
async fn handle_inbound_peer(
    stream: TcpStream,
    addr: SocketAddr,
    context: Arc<Mutex<TorrentContext>>,
    stop: Arc<AtomicBool>,
) {
    // On BSD/macOS an accepted stream inherits non-blocking mode from the listener.
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let peer_ip = addr.ip().to_string();
    let socket = Arc::new(Socket::Tcp(TcpSocket::new(stream)));
    let peer = Arc::new(Mutex::new(Peer::new_with_socket(
        peer_ip.clone(),
        addr.port(),
        socket.clone(),
    )));
    let net = PeerNetwork::new(socket);
    let (remote_ih, _remote_id, reserved) = match net.read_handshake().await {
        Ok(h) => h,
        Err(_) => return,
    };
    let (local_ih, local_id, bitfield, num_pieces, bitfield_len, meta_size) = {
        let tc = context.lock().unwrap_or_else(|e| e.into_inner());
        let mut pid = *b"-KL0034-000000000000";
        let n = std::process::id().to_be_bytes();
        pid[8..12].copy_from_slice(&n);
        (
            tc.info_hash.clone(),
            pid.to_vec(),
            tc.bitfield.clone(),
            tc.number_of_pieces,
            tc.bitfield.len(),
            tc.metadata_size,
        )
    };
    if remote_ih != local_ih {
        return;
    }
    if net.write_handshake(&local_ih, &local_id).await.is_err() {
        return;
    }
    {
        let mut pg = peer.lock().unwrap_or_else(|e| e.into_inner());
        pg.supports_extensions = (reserved[5] & 0x10) != 0;
        pg.supports_fast_extension = (reserved[7] & 0x04) != 0;
        pg.am_choking = false;
        pg.init_bitfield(num_pieces, bitfield_len);
        pg.network = Some(net.clone());
    }
    if (reserved[5] & 0x10) != 0 {
        let ext_payload = build_ext_handshake(meta_size);
        let _ = net
            .write_message(PeerMessage::Extended {
                ext_id: 0,
                payload: &ext_payload,
            })
            .await;
    }
    if !bitfield.is_empty() {
        let _ = net.write_message(PeerMessage::Bitfield(&bitfield)).await;
    }
    let _ = net.write_message(PeerMessage::Unchoke).await;

    let mut read_buf = vec![0u8; 64 * 1024];
    while !stop.load(Ordering::Relaxed) {
        let ended = {
            let tc = context.lock().unwrap_or_else(|e| e.into_inner());
            tc.status == TorrentContextStatus::Ended
        };
        if ended {
            break;
        }
        let msg = match net.read_message(&mut read_buf).await {
            Ok(m) => m,
            Err(bittorrent_rs::BitTorrentError::Io(ref e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => break,
        };
        let actions = {
            let mut tc = context.lock().unwrap_or_else(|e| e.into_inner());
            let mut pg = peer.lock().unwrap_or_else(|e| e.into_inner());
            pg.am_choking = false;
            match pg.handle_peer_message(msg, &mut tc) {
                Ok(acts) => acts,
                Err(_) => break,
            }
        };
        if !actions.is_empty()
            && Peer::execute_actions(&peer, actions, &net, &context, &peer_ip, &None)
                .await
                .is_err()
        {
            break;
        }
    }
}

#[cfg(feature = "p2p")]
fn build_ext_handshake(metadata_size: Option<usize>) -> Vec<u8> {
    let mut out = Vec::from(b"d1:md11:ut_metadatai1ee".as_slice());
    if let Some(sz) = metadata_size {
        out.extend_from_slice(format!("13:metadata_sizei{sz}e").as_bytes());
    }
    out.push(b'e');
    out
}
