//! Manifest acquisition from peers and per-segment source ordering.

use std::sync::Arc;
use std::time::Duration;

use crate::transfer::SeedFetcher;
use futures_util::future::join_all;
use tokio::time::Instant;

use super::pull::at_commit;
use super::{Daemon, Error};
use crate::catalog::Model;
use crate::discovery::{Link, Peer};
use crate::server::{RelayedHolder, STATE_READY, SegmentsResponse};
use crate::store::{FileManifest, Manifest};
use crate::transfer::{self, Ctx, Fetcher, OrderFn, PeerFetcher, WanFetcher};
use crate::want::Want;

/// Bounds how long one peer's /manifest may take, so a peer that takes the
/// connection and never answers is passed over. A root asked for one it
/// does not hold fetches it from its origin first.
const MANIFEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounds how long one peer's /segments may take.
pub(super) const AVAILABILITY_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounds how many peers the node asks at once, across every model it
/// reconciles.
pub(super) const AVAILABILITY_QUERIES: usize = 8;

/// The places a node can fetch m's segments from: every known LAN peer,
/// then this node's own WAN source if it may use one, with what each peer
/// reported holding.
pub(super) struct Sources {
    pub(super) built_at: Instant,
    pub(super) seeds: std::ops::Range<usize>,
    pub(super) wan_eligible: bool,
    pub(super) fetchers: Vec<Arc<dyn Fetcher>>,
    /// What peer k holds, or `None` when it did not say (an older version,
    /// or the query failed). Unused past the peers.
    pub(super) avail: Vec<Option<SegmentsResponse>>,
    /// Peer k is a plain peer too old for /segments whose /status reports
    /// the revision ready: it holds every segment.
    pub(super) whole: Vec<bool>,
    /// How this node reaches peer k.
    pub(super) link: Vec<Link>,
    /// What the nodes peer k relays for hold, empty if it relays none.
    pub(super) relays: Vec<Vec<RelayedHolder>>,
    pub(super) peers: usize,
    /// Leaves out of each segment's order the LAN nodes that do not hold
    /// it: a root filling a pull asks them with X-No-Pull, so they could
    /// only answer 416.
    pub(super) holders_only: bool,
}

impl Default for Sources {
    fn default() -> Self {
        Self {
            built_at: Instant::now(),
            seeds: 0..0,
            wan_eligible: false,
            fetchers: vec![],
            avail: vec![],
            whole: vec![],
            link: vec![],
            relays: vec![],
            peers: 0,
            holders_only: false,
        }
    }
}

impl Daemon {
    /// Gets m's manifest onto this node for the first time, preferring a
    /// LAN peer that already has it and falling back to a WAN fetch only
    /// when this node is root-eligible, so two root-eligible nodes booting
    /// at once don't both hit WAN for the same new catalog entry if one of
    /// them (or a plain peer that already mirrored it) answers first.
    ///
    /// A root without the manifest publishes one at once from the origin's
    /// file list (see manifest), whether it wants the model whole or only
    /// part of it, and then fetches what it wants through it, as it does for
    /// a peer.
    pub(super) async fn acquire_manifest(
        &self,
        ctx: &Ctx,
        w: &Want,
    ) -> Result<Arc<Manifest>, Error> {
        let m = &w.model;
        for root in &self.seed_stores {
            if let Some(e) = ctx.err() {
                return Err(e.into());
            }
            let seed = SeedFetcher::new(root, m);
            if let Some(mf) = super::blocking(move || seed.manifest()).await? {
                return self
                    .save_manifest_async(mf)
                    .await
                    .map(Arc::new)
                    .map_err(|e| Error::other(format!("save seed manifest: {e}")));
            }
        }
        if let Ok(peers) = self.discoverer().peers(&ctx.cancel).await {
            for p in peers {
                if let Some(e) = ctx.err() {
                    return Err(e.into());
                }
                let (mctx, cancel) = ctx.with_timeout(MANIFEST_TIMEOUT);
                let res = self
                    .peers
                    .manifest(&mctx, &p.addr, &m.name, &m.revision)
                    .await;
                drop(cancel);
                let Ok(mf) = res else {
                    if let Some(e) = ctx.err() {
                        return Err(e.into());
                    }
                    continue;
                };
                if mf.model != m.name || mf.revision != m.revision {
                    continue;
                }
                if mf.validate().is_err() {
                    continue;
                }
                let mf = self.save_manifest_async(mf).await.map_err(|e| {
                    Error::other(format!(
                        "save manifest from peer {}: {}",
                        p.addr,
                        crate::catalog::gofmt::os_error(&e)
                    ))
                })?;
                return Ok(Arc::new(mf));
            }
        }
        if let Some(e) = ctx.err() {
            return Err(e.into());
        }

        if !self.is_wan_eligible() {
            return Err(Error::other(format!(
                "no peer has {}@{} yet, and this node is not WAN-eligible",
                m.name, m.revision
            )));
        }
        self.manifest(ctx, &m.name, &m.revision).await
    }

    /// Lists m's sources and asks every peer, in parallel, which segments it
    /// holds.
    pub(super) async fn build_sources(
        &self,
        ctx: &Ctx,
        m: &Model,
        manifest: &Manifest,
        peers: Vec<Peer>,
    ) -> Sources {
        let n = peers.len();
        let mut s = Sources {
            avail: vec![None; n],
            whole: vec![false; n],
            link: peers.iter().map(|p| p.link).collect(),
            relays: vec![Vec::new(); n],
            peers: n,
            seeds: n..n + self.seed_stores.len(),
            wan_eligible: self.is_wan_eligible(),
            ..Sources::default()
        };
        for p in &peers {
            s.fetchers.push(Arc::new(PeerFetcher {
                client: self.peers.clone(),
                addr: p.addr.clone(),
                model: m.name.clone(),
                revision: m.revision.clone(),
                rate: self.peer_rate.clone(),
            }));
        }
        let answers = join_all(peers.iter().map(|p| async move {
            // One bound across the node, however many models reconcile.
            let _slot = tokio::select! {
                s = self.avail_slots.acquire() => s.ok()?,
                _ = ctx.cancel.cancelled() => return None,
            };
            let (qctx, _cancel) = ctx.with_timeout(AVAILABILITY_TIMEOUT);
            // On any error (a timeout, a bad answer) avail stays unknown,
            // which ranks the peer behind every holder.
            match self
                .peers
                .segments(&qctx, &p.addr, &m.name, &m.revision)
                .await
            {
                Ok(resp) => {
                    if resp.valid(manifest) {
                        let relays = resp.valid_relayed(manifest, &self.node_id);
                        Some((Some(resp), relays, false))
                    } else {
                        None
                    }
                }
                Err(e) if e.is(transfer::ErrorKind::NoSegments) => Some((
                    None,
                    Vec::new(),
                    self.older_peer_has_all(&qctx, &p.addr, m).await,
                )),
                Err(_) => None,
            }
        }))
        .await;
        for (k, a) in answers.into_iter().enumerate() {
            if let Some((avail, relays, whole)) = a {
                s.avail[k] = avail;
                s.relays[k] = relays;
                s.whole[k] = whole;
            }
        }
        for root in &self.seed_stores {
            s.fetchers.push(Arc::new(SeedFetcher::new(root, m)));
        }
        s.built_at = Instant::now();
        if s.wan_eligible {
            if self.p2p.is_enabled() && m.source.has_magnet() {
                let mf_arc = Some(Arc::new(manifest.clone()));
                let rs_arc = self.rev_state(manifest).ok();
                if let Ok(Some(p2p_fetcher)) = self.p2p.fetcher(m, mf_arc, rs_arc) {
                    s.fetchers.push(p2p_fetcher);
                }
            }
            if let Ok(src) = self.sources.for_model(m) {
                s.fetchers.push(Arc::new(WanFetcher {
                    source: src,
                    model: at_commit(m, manifest),
                    rate: self.origin_rate.clone(),
                }));
            }
        }
        s
    }

    /// Whether a peer too old for /segments is a plain peer whose /status
    /// reports m ready, as nodes chose sources before.
    async fn older_peer_has_all(&self, ctx: &Ctx, addr: &str, m: &Model) -> bool {
        let Ok(st) = self.peers.status(ctx, addr).await else {
            return false;
        };
        if st.roles.iter().any(|r| r == "root") {
            return false; // a root ranks after peers anyway.
        }
        st.models
            .iter()
            .any(|ms| ms.model == m.name && ms.revision == m.revision && ms.state == STATE_READY)
    }
}

impl Sources {
    /// Try seeds, holders, then unknowns. A peer gives non-holders one
    /// more chance before triggering a root pull. WAN always comes last.
    ///
    /// A relay that relays a node holding the segment goes after the
    /// holders this node reaches at a preferred address and before every
    /// other holder: a holder reached at no preferred address may be a box
    /// on the slow LAN that the relay reaches on a fast link.
    ///
    /// The rotation is by chunk (see `store::chunk_size`), the same for
    /// every segment of one.
    pub(super) fn order(self: &Arc<Self>, fm: &FileManifest) -> OrderFn {
        let s = self.clone();
        let shape = FileManifest {
            path: fm.path.clone(),
            size: fm.size,
            segment_size: fm.segment_size,
            ..FileManifest::default()
        };
        Arc::new(move |i| s.order_of(&shape, i))
    }

    fn order_of(&self, fm: &FileManifest, i: usize) -> Vec<usize> {
        let path = fm.path.as_str();
        let rot = fm.chunk_of(i);
        let (mut peer_holders, mut root_holders, mut far_peers, mut far_roots) =
            (vec![], vec![], vec![], vec![]);
        let (mut relays, mut unknown, mut roots, mut others) = (vec![], vec![], vec![], vec![]);
        for k in 0..self.peers {
            let a = self.avail[k].as_ref();
            let has = self.whole[k]
                || a.is_some_and(|a| a.files.get(path).is_some_and(|f| f.has(i as i64)));
            let far = has && self.far(k, path, i);
            let is_root = a.is_some_and(SegmentsResponse::is_root);
            if has && far && (self.whole[k] || !is_root) {
                far_peers.push(k);
            } else if has && far {
                far_roots.push(k);
            } else if self.whole[k] {
                peer_holders.push(k);
            } else if a.is_none() {
                unknown.push(k);
            } else if has && is_root {
                root_holders.push(k);
            } else if has {
                peer_holders.push(k);
            } else if relay_holds(&self.relays[k], path, i) {
                relays.push(k);
            } else if is_root {
                roots.push(k);
            } else {
                others.push(k);
            }
        }
        let mut out = Vec::with_capacity(self.fetchers.len());
        out.extend(self.seeds.clone());
        append_rotated(&mut out, &peer_holders, rot);
        append_rotated(&mut out, &root_holders, rot);
        append_rotated(&mut out, &relays, rot);
        append_rotated(&mut out, &far_peers, rot);
        append_rotated(&mut out, &far_roots, rot);
        out.extend(unknown);
        if !self.holders_only {
            if !self.wan_eligible {
                std::mem::swap(&mut roots, &mut others);
            }
            out.extend(roots);
            out.extend(others);
        }
        out.extend(self.seeds.end..self.fetchers.len());
        out
    }

    /// Whether holder k of segment i of the file at path ranks after a relay
    /// of it: some other peer relays a node holding it, and this node
    /// reaches k at an address with no preferred tag, or does not know how
    /// it reaches k and k is a node that relay relays for.
    fn far(&self, k: usize, path: &str, i: usize) -> bool {
        if self.link[k] == Link::Preferred {
            return false;
        }
        let id = self.avail[k].as_ref().map_or("", |a| a.node_id.as_str());
        for j in 0..self.peers {
            if j == k || self.relays[j].is_empty() {
                continue;
            }
            for h in &self.relays[j] {
                if !h.files.get(path).is_some_and(|fs| fs.has(i as i64)) {
                    continue;
                }
                if self.link[k] == Link::Other || (!id.is_empty() && h.node_id == id) {
                    return true;
                }
            }
        }
        false
    }
}

/// Whether one of hs holds segment i of the file at path.
fn relay_holds(hs: &[RelayedHolder], path: &str, i: usize) -> bool {
    hs.iter()
        .any(|h| h.files.get(path).is_some_and(|fs| fs.has(i as i64)))
}

/// Appends ks to out starting at ks[i % len(ks)].
fn append_rotated(out: &mut Vec<usize>, ks: &[usize], i: usize) {
    for j in 0..ks.len() {
        out.push(ks[(i + j) % ks.len()]);
    }
}
