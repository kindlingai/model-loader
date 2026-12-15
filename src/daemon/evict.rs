//! Disk-budget eviction, unheld-block reclamation, and retired-revision removal.
//!
//! With a disk budget, when current store use plus active reservations exceeds
//! the budget, or with a free-space floor, when the filesystem's available
//! bytes less active reservations fall below it, space is freed in two phases:
//!
//! 1. Unheld blocks left by failed transfers are reclaimed via hole punching.
//! 2. Eligible held segments are evicted, least recently used first.
//!
//! A segment is eligible for eviction only when nothing on this node pins it
//! (re-checked under `pin_mu`), nothing is serving or writing it, and either
//! this node can refetch from origin or the fleet retains a copy (a root whose
//! catalog still names the revision, or a peer with a lower `node_id`).
//!
//! Revisions removed from both the catalog and local pins are retired: any
//! segment held by a lower-ID node is evicted, and once nothing remains local
//! the revision's files, state, and manifest are removed.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures_util::future::join_all;

use super::peer::AVAILABILITY_TIMEOUT;
use super::requests::resolve_each;
use super::reserve::{
    DEDUP_USE, FILE_USE, InUse, ReclaimGuard, chunks_in_use_locked, in_use_locked,
    revision_block_reason_locked, use_key,
};
use super::{Daemon, Error, blocking, io_err, lock};
use crate::catalog::Model;
use crate::catalog::gofmt::os_error;
use crate::logf;
use crate::server::{self, CatalogModel, DiskStatus, SegmentsResponse};
use crate::store::{FileManifest, Manifest, RevisionRef, RevisionState, runs};
use crate::transfer::Ctx;
use crate::want::{self, Need};

/// Evictable held segments of one chunk of a file, stored as sorted half-open
/// segment index ranges.
#[derive(Clone)]
pub(super) struct Victim {
    pub(super) mf: Arc<Manifest>,
    pub(super) rs: Arc<RevisionState>,
    pub(super) fi: usize,
    pub(super) chunk: usize,
    pub(super) runs: Vec<[usize; 2]>,
    pub(super) bytes: i64,
    pub(super) used: i64,
}

impl Victim {
    fn clone_head(&self) -> Victim {
        Victim {
            mf: self.mf.clone(),
            rs: self.rs.clone(),
            runs: Vec::new(),
            ..*self
        }
    }

    pub(super) fn fm(&self) -> &FileManifest {
        &self.mf.files[self.fi]
    }

    /// Keeps only the segments of `self` for which `keep` returns true.
    pub(super) fn filter(self, keep: impl Fn(usize) -> bool) -> Victim {
        let every = self.runs.iter().all(|r| (r[0]..r[1]).all(&keep));
        if every {
            return self;
        }
        let mut out = Victim {
            runs: Vec::with_capacity(self.runs.len()),
            bytes: 0,
            ..self.clone_head()
        };
        for r in &self.runs {
            for i in r[0]..r[1] {
                if keep(i) {
                    out.add(i);
                }
            }
        }
        out
    }

    /// Appends segment `i` (strictly greater than previous segments) and adds its bytes.
    fn add(&mut self, i: usize) {
        match self.runs.last_mut() {
            Some(last) if last[1] == i => last[1] += 1,
            _ => self.runs.push([i, i + 1]),
        }
        let (start, end) = self.mf.files[self.fi].segment_bounds(i);
        self.bytes += end - start;
    }
}

/// Cached per-revision fleet `/segments` replies shared across one disk pass.
pub(super) type Asked = HashMap<String, Vec<Option<SegmentsResponse>>>;

/// Wanted segments per revision key; `None` pins the entire revision.
pub(super) type Pins = HashMap<String, Option<Need>>;

impl Daemon {
    /// Frees space until store use plus all reservations fits the budget, or
    /// nothing more may be freed. `disk_mu` is held.
    pub(super) async fn free_locked(&self, ctx: &Ctx, asked: Option<&mut Asked>) {
        let d = self.arc();
        let fits = blocking(move || {
            d.reclaim_locked();
            d.fits_locked()
        });
        if fits.await.unwrap_or(true) {
            return;
        }
        let vs = match self.victims(ctx, asked).await {
            Ok(v) => v,
            Err(e) => {
                logf!("model-loader: not evicting: {}", e);
                return;
            }
        };
        let d = self.arc();
        let _ = blocking(move || d.evict_victims_locked(vs)).await;
    }

    fn evict_victims_locked(&self, vs: Vec<Victim>) {
        // Re-read pins under `pin_mu` now that fleet queries have returned so
        // a request acknowledged meanwhile is never evicted.
        let _pin = lock(&self.pin_mu);
        let pins = match self.pins() {
            Ok(p) => p,
            Err(e) => {
                logf!("model-loader: not evicting: {}", e);
                return;
            }
        };
        let Ok(s) = self.space_locked() else {
            return;
        };
        let mut over = self.over(&s);
        let mut vs = vs.into_iter().peekable();
        while vs.peek().is_some() && over > 0 {
            let mut batch = Vec::new();
            let mut bytes = 0;
            while bytes < over {
                let Some(v) = vs.next() else {
                    break;
                };
                let pin = pinned(&pins, &v.mf, v.fm());
                let v = v.filter(|i| !pin(i));
                if !v.runs.is_empty() {
                    bytes += v.bytes;
                    batch.push(v);
                }
            }
            for err in self.evict_batch(&batch) {
                logf!("model-loader: evict: {}", err);
            }
            let Ok(s) = self.space_locked() else {
                return;
            };
            over = self.over(&s);
        }
    }

    /// Frees blocks under unheld segments in every file nothing is writing.
    /// Never holds `self.serving` across filesystem syscalls; instead marks
    /// the file in `reclaiming` while hole-punching so concurrent writers wait.
    pub(super) fn reclaim_locked(&self) {
        let Ok(refs) = self.store.revisions() else {
            return;
        };
        for r in refs {
            let Ok(mf) = self.store.load_manifest(&r.model, &r.revision) else {
                continue;
            };
            let Ok(rs) = self.rev_state(&mf) else {
                continue;
            };
            let Ok(saved) = self.store.load_state(&mf) else {
                continue;
            };
            for fm in &mf.files {
                let alloc = self.store.file_allocated(&mf.model, &mf.revision, &fm.path);
                if alloc == 0 {
                    continue;
                }
                let held_bytes = rs.view(fm, |fs| fs.bytes_done(fm));
                if alloc <= held_bytes {
                    continue;
                }
                let saved_held = saved.view(fm, |fs| fs.segments_done.clone());
                let fk = use_key(&mf.model, &mf.revision, &fm.path, FILE_USE);
                let dk = use_key(&mf.model, &mf.revision, &fm.path, DEDUP_USE);
                let work = {
                    let mut s = lock(&self.serving.state);
                    if s.counts.get(&fk).copied().unwrap_or(0) > 0
                        || s.counts.get(&dk).copied().unwrap_or(0) > 0
                        || s.reclaiming.contains(&fk)
                    {
                        None
                    } else {
                        let busy = chunks_in_use_locked(&s.counts, &mf, fm);
                        let free: Vec<bool> = rs.view(fm, |fs| {
                            (0..fm.num_segments())
                                .map(|i| {
                                    !fs.segments_done.get(i).copied().unwrap_or(false)
                                        && !saved_held.get(i).copied().unwrap_or(false)
                                        && !busy.contains(&fm.chunk_of(i))
                                })
                                .collect()
                        });
                        let free_runs = runs(&free);
                        if free_runs.is_empty() {
                            None
                        } else {
                            s.reclaiming.insert(fk.clone());
                            Some((ReclaimGuard::new(self.serving.clone(), fk), free_runs))
                        }
                    }
                };
                if let Some((_guard, free_runs)) = work {
                    let _ =
                        self.store
                            .free_segments(&mf.model, &mf.revision, fm, &free_runs, false);
                }
            }
        }
    }

    /// Runs on every reconcile tick: retires uncataloged revisions, trims disk
    /// use to the budget, and updates `/status` disk metrics.
    pub(super) async fn disk_pass(&self, ctx: &Ctx) {
        let _disk = self.disk_mu.lock().await;
        self.prune_expired_requests();
        self.purge_pass().await;
        self.trim_locked(ctx).await;
        self.held_pass().await;
    }

    /// The budget half of [`Daemon::disk_pass`]. `disk_mu` is held.
    async fn trim_locked(&self, ctx: &Ctx) {
        if self.limited() {
            self.retire_locked(ctx).await;
        }
        let mut asked = Asked::new();
        if self.limited() {
            let d = self.arc();
            if !blocking(move || d.fits_locked()).await.unwrap_or(true) {
                self.free_locked(ctx, Some(&mut asked)).await;
            }
        }
        let used = match self.measure().await {
            Ok((used, _)) => used,
            Err(e) => {
                logf!("model-loader: disk use: {}", os_error(&e));
                return;
            }
        };
        if !self.limited() {
            self.set_disk(DiskStatus {
                used_bytes: used,
                ..DiskStatus::default()
            });
            return;
        }
        let evictable = match self.victims(ctx, Some(&mut asked)).await {
            Ok(vs) => vs.iter().map(|v| v.bytes).sum(),
            Err(_) => 0,
        };
        self.set_disk(DiskStatus {
            budget_bytes: self.disk_budget,
            used_bytes: used,
            evictable_bytes: evictable,
            min_free_bytes: self.min_free,
            evicted_bytes: 0,
        });
    }

    fn set_disk(&self, ds: DiskStatus) {
        lock(&self.mu).disk = Some(ds);
    }

    pub(super) fn set_disk_used(&self, used: i64) {
        let mut g = lock(&self.mu);
        let budget = self.disk_budget;
        let ds = g.disk.get_or_insert(DiskStatus {
            budget_bytes: budget,
            min_free_bytes: self.min_free,
            ..DiskStatus::default()
        });
        ds.used_bytes = used;
    }

    /// Computes pinned segments for every revision wanted locally; returns an
    /// error if wants cannot be resolved so nothing is mistakenly evicted.
    pub(super) fn pins(&self) -> Result<Pins, Error> {
        let sel = self.selection();
        let (sel, _) = self.with_requests(&sel);
        let (wants, err) = want::from_selection(&self.catalog(), &sel);
        if let Some(err) = err {
            return Err(err.into());
        }
        let mut out = Pins::with_capacity(wants.len());
        for w in wants {
            let key = want::key(&w.model.name, &w.model.revision);
            let Ok(mf) = self.store.load_manifest(&w.model.name, &w.model.revision) else {
                out.insert(key, None);
                continue;
            };
            // Keep all of it rather than guess when it does not resolve.
            out.insert(key, resolve_each(&mf, &w).0);
        }
        Ok(out)
    }

    /// Returns currently evictable held chunks ordered least-recently-used first.
    pub(super) async fn victims(
        &self,
        ctx: &Ctx,
        mut asked: Option<&mut Asked>,
    ) -> Result<Vec<Victim>, Error> {
        let d = self.arc();
        let (pins, refs) = blocking(move || -> Result<_, Error> {
            let pins = d.pins()?;
            let refs = d.store.revisions().map_err(|e| io_err(&e))?;
            Ok((Arc::new(pins), refs))
        })
        .await??;
        let mut out: Vec<Victim> = Vec::new();
        for r in refs {
            let Some(m) = self.catalog_model(&r.model, &r.revision) else {
                continue;
            };
            if let Some(None) = pins.get(&want::key(&r.model, &r.revision)) {
                continue;
            }
            let (d, pins) = (self.arc(), pins.clone());
            let mut mine = blocking(move || d.held_victims(&r, &pins)).await??;
            let Some(mf) = mine.first().map(|v| v.mf.clone()) else {
                continue;
            };
            if !self.can_refetch(&m) {
                let key = want::key(&m.name, &m.revision);
                let cached = asked.as_ref().and_then(|a| a.get(&key).cloned());
                let answers = match cached {
                    Some(a) => a,
                    None => {
                        let a = self.ask_peers(ctx, &m.name, &m.revision, Some(&mf)).await;
                        if let Some(asked) = asked.as_mut() {
                            asked.insert(key, a.clone());
                        }
                        a
                    }
                };
                let keeps = self.fleet_keeps(&answers);
                let mut kept = Vec::with_capacity(mine.len());
                let mut file: Option<usize> = None;
                let mut keep: Box<dyn Fn(usize) -> bool> = Box::new(|_| false);
                for v in mine {
                    if file != Some(v.fi) {
                        file = Some(v.fi);
                        keep = holds(&keeps, &v.fm().path);
                    }
                    let v = v.filter(&keep);
                    if !v.runs.is_empty() {
                        kept.push(v);
                    }
                }
                mine = kept;
            }
            out.extend(mine);
        }
        blocking(move || {
            out.sort_by(|a, b| {
                a.used
                    .cmp(&b.used)
                    .then_with(|| {
                        want::key(&a.mf.model, &a.mf.revision)
                            .cmp(&want::key(&b.mf.model, &b.mf.revision))
                    })
                    .then_with(|| a.fm().path.cmp(&b.fm().path))
                    .then_with(|| a.chunk.cmp(&b.chunk))
            });
            out
        })
        .await
    }

    fn held_victims(&self, r: &RevisionRef, pins: &Pins) -> Result<Vec<Victim>, Error> {
        let Ok(mf) = self.store.load_manifest(&r.model, &r.revision) else {
            return Ok(Vec::new());
        };
        let mf = Arc::new(mf);
        let rs = self.rev_state(&mf).map_err(|e| io_err(&e))?;
        let mut mine = Vec::new();
        for (fi, fm) in mf.files.iter().enumerate() {
            let pin = pinned(pins, &mf, fm);
            for v in held_chunks(&mf, &rs, fi, Some(&|i| !pin(i))) {
                if !self.in_use(&v) {
                    mine.push(v);
                }
            }
        }
        Ok(mine)
    }

    /// Whether this node can fetch `m` from its origin.
    pub(super) fn can_refetch(&self, m: &Model) -> bool {
        self.is_wan_eligible() && self.sources.for_model(m).is_ok()
    }

    /// Queries every discovered peer in parallel for what it holds of `model@revision`.
    pub(super) async fn ask_peers(
        &self,
        ctx: &Ctx,
        model: &str,
        revision: &str,
        mf: Option<&Manifest>,
    ) -> Vec<Option<SegmentsResponse>> {
        let Ok(peers) = self.discoverer().peers(&ctx.cancel).await else {
            return vec![None];
        };
        let answers = join_all(peers.iter().map(|p| async move {
            let _slot = tokio::select! {
                s = self.avail_slots.acquire() => s.ok()?,
                _ = ctx.cancel.cancelled() => return None,
            };
            let (qctx, _cancel) = ctx.with_timeout(AVAILABILITY_TIMEOUT);
            let resp = self
                .peers
                .segments(&qctx, &p.addr, model, revision)
                .await
                .ok()?;
            if resp.model != model
                || resp.revision != revision
                || mf.is_some_and(|mf| !resp.valid(mf))
            {
                return None;
            }
            Some(resp)
        }))
        .await;
        answers
            .into_iter()
            .filter(|a| a.as_ref().is_none_or(|a| a.node_id != self.node_id))
            .collect()
    }

    /// Fleet responses that keep a copy so this node may evict its own: a root
    /// whose catalog names the revision, or a node with a lower `node_id`.
    pub(super) fn fleet_keeps<'a>(
        &self,
        answers: &'a [Option<SegmentsResponse>],
    ) -> Vec<&'a SegmentsResponse> {
        holders(answers, |a| {
            (a.is_root() && a.cataloged.is_none_or(|c| c))
                || (!a.node_id.is_empty() && a.node_id < self.node_id)
        })
    }

    /// Fleet responses from nodes with a lower `node_id` (used for retired revisions).
    pub(super) fn lower_holds<'a>(
        &self,
        answers: &'a [Option<SegmentsResponse>],
    ) -> Vec<&'a SegmentsResponse> {
        holders(answers, |a| {
            !a.node_id.is_empty() && a.node_id < self.node_id
        })
    }

    /// Evicts a single victim (used by tests).
    #[cfg(test)]
    pub(super) fn evict(&self, v: &Victim) -> (bool, Option<Error>) {
        let (dropped, errs) = self.evict_batch_n(std::slice::from_ref(v));
        (dropped > 0, Error::join(errs))
    }

    /// Evicts every victim in `vs` whose chunk is not in use.
    pub(super) fn evict_batch(&self, vs: &[Victim]) -> Vec<Error> {
        self.evict_batch_n(vs).1
    }

    /// Evicts held segments of each victim not currently in use, saves each
    /// affected revision's state once, and frees disk blocks. Never holds
    /// `self.serving` across `lock_file` or filesystem syscalls.
    pub(super) fn evict_batch_n(&self, vs: &[Victim]) -> (usize, Vec<Error>) {
        let mut taken: Vec<(Victim, bool)> = Vec::new();
        let mut keys = Vec::new();
        // Acquire `lock_file` outside `self.serving` so waiting for an active
        // check or finish never blocks `/blob` handlers on async workers.
        for v in vs {
            if self.in_use(v) {
                continue;
            }
            let fm = v.fm();
            let _unlock = v.rs.lock_file(&fm.path);
            let mut s = lock(&self.serving.state);
            if in_use_locked(&s.counts, v) {
                continue;
            }
            let v =
                v.rs.view(fm, |fs| v.clone().filter(|i| !fs.trust_of(i).is_empty()));
            if !v.runs.is_empty() {
                v.rs.evict_segments(fm, &v.runs);
                let last =
                    v.rs.view(fm, |fs| fs.segments_done.iter().all(|held| !held));
                let k = use_key(&v.mf.model, &v.mf.revision, &fm.path, v.chunk as i64);
                *s.counts.entry(k.clone()).or_insert(0) += 1;
                keys.push(k);
                taken.push((v, last));
            }
        }
        let _in_use = InUse {
            serving: self.serving.clone(),
            keys,
        };

        let mut errs = Vec::new();
        let mut saved: HashMap<*const RevisionState, bool> = HashMap::new();
        for (v, _) in &taken {
            let p = Arc::as_ptr(&v.rs);
            if let std::collections::hash_map::Entry::Vacant(e) = saved.entry(p) {
                let res = self.store.save_state(&v.rs);
                e.insert(res.is_ok());
                if let Err(err) = res {
                    errs.push(Error::other(format!(
                        "{}@{}: save state: {}",
                        v.mf.model,
                        v.mf.revision,
                        os_error(&err)
                    )));
                }
            }
        }
        for (v, last) in &taken {
            if !saved[&Arc::as_ptr(&v.rs)] {
                continue;
            }
            let fm = v.fm();
            let fail = |e: std::io::Error| {
                Error::other(format!(
                    "{}@{} {} chunk {}: {}",
                    v.mf.model,
                    v.mf.revision,
                    fm.path,
                    v.chunk,
                    os_error(&e)
                ))
            };
            // Remove an empty file only when no writer is active; guard the
            // unlink via `reclaiming` rather than holding `self.serving`.
            if *last {
                let fk = use_key(&v.mf.model, &v.mf.revision, &fm.path, FILE_USE);
                let dk = use_key(&v.mf.model, &v.mf.revision, &fm.path, DEDUP_USE);
                let reclaim = {
                    let mut s = lock(&self.serving.state);
                    if s.counts.get(&fk).copied().unwrap_or(0) == 0
                        && s.counts.get(&dk).copied().unwrap_or(0) == 0
                        && !s.reclaiming.contains(&fk)
                    {
                        s.reclaiming.insert(fk.clone());
                        Some(ReclaimGuard::new(self.serving.clone(), fk))
                    } else {
                        None
                    }
                };
                if let Some(_guard) = reclaim {
                    if let Err(e) =
                        self.store
                            .free_segments(&v.mf.model, &v.mf.revision, fm, &v.runs, true)
                    {
                        errs.push(fail(e));
                    } else {
                        self.evicted.fetch_add(v.bytes, Ordering::Relaxed);
                    }
                    continue;
                }
            }
            match self
                .store
                .free_segments(&v.mf.model, &v.mf.revision, fm, &v.runs, false)
            {
                Ok(()) => {
                    self.evicted.fetch_add(v.bytes, Ordering::Relaxed);
                }
                Err(e) => errs.push(fail(e)),
            }
        }
        (taken.len(), errs)
    }

    /// Evicts eligible segments of retired revisions and removes revisions
    /// once nothing of them remains held locally. `disk_mu` is held.
    pub(super) async fn retire_locked(&self, ctx: &Ctx) {
        let d = self.arc();
        let refs = match blocking(move || d.store.revisions()).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                logf!("model-loader: list revisions: {}", os_error(&e));
                return;
            }
            Err(_) => return,
        };
        for r in refs {
            if self.cataloged(&r.model, &r.revision) || self.named_locally(&r) {
                continue;
            }
            let (d, model, revision) = (self.arc(), r.model.clone(), r.revision.clone());
            let loaded = blocking(move || {
                // Skip revisions whose manifest is absent (e.g., an aborted download).
                let mf = Arc::new(d.store.load_manifest(&model, &revision).ok()?);
                let rs = d.rev_state(&mf).ok()?;
                Some((mf, rs))
            });
            let Ok(Some((mf, rs))) = loaded.await else {
                continue;
            };
            let answers = self.ask_peers(ctx, &r.model, &r.revision, Some(&mf)).await;
            let d = self.arc();
            let _ = blocking(move || d.retire_one_locked(&r, &mf, &rs, &answers)).await;
        }
    }

    fn retire_one_locked(
        &self,
        r: &RevisionRef,
        mf: &Arc<Manifest>,
        rs: &Arc<RevisionState>,
        answers: &[Option<SegmentsResponse>],
    ) {
        let lower = self.lower_holds(answers);
        let _pin = lock(&self.pin_mu);
        if self.named_locally(r) {
            return;
        }
        let mut held = false;
        let mut batch = Vec::new();
        for (fi, fm) in mf.files.iter().enumerate() {
            let lower_here = holds(&lower, &fm.path);
            for v in held_chunks(mf, rs, fi, None) {
                let all = v.bytes;
                let v = v.filter(&lower_here);
                if v.bytes < all {
                    held = true;
                }
                if !v.runs.is_empty() {
                    batch.push(v);
                }
            }
        }
        let (dropped, errs) = self.evict_batch_n(&batch);
        for err in &errs {
            logf!(
                "model-loader: evict retired {}@{}: {}",
                r.model,
                r.revision,
                err
            );
        }
        held = held || dropped < batch.len() || !errs.is_empty();
        if held {
            return;
        }
        // Check `self.serving` briefly and drop it before removing files on disk:
        // all segments are evicted and `pin_mu` prevents new local pins, while
        // `state_load_mu` prevents concurrent `rev_state` resurrection.
        if revision_block_reason_locked(&lock(&self.serving.state).counts, r).is_some() {
            return;
        }
        let paths: Vec<&str> = mf.files.iter().map(|fm| fm.path.as_str()).collect();
        rs.close();
        let load = lock(&self.state_load_mu);
        let res = self.store.remove_revision(&r.model, &r.revision, &paths);
        lock(&self.states).remove(&want::key(&r.model, &r.revision));
        drop(load);
        match res {
            Err(e) => logf!(
                "model-loader: remove retired {}@{}: {}",
                r.model,
                r.revision,
                os_error(&e)
            ),
            Ok(()) => logf!(
                "model-loader: removed retired {}@{}: nothing of it is held here",
                r.model,
                r.revision
            ),
        }
    }

    /// Whether a saved request or selection entry names `r`.
    pub(super) fn named_locally(&self, r: &RevisionRef) -> bool {
        if let Some(reqs) = &self.requests
            && reqs
                .list()
                .iter()
                .any(|q| q.model == r.model && q.revision == r.revision)
        {
            return true;
        }
        let sel = self.selection();
        if sel.matches(&r.model) {
            return true;
        }
        sel.partial
            .iter()
            .any(|p| p.model == r.model && (p.revision.is_empty() || p.revision == r.revision))
    }

    /// Whether the catalog currently names `model@revision`.
    pub fn cataloged(&self, model: &str, revision: &str) -> bool {
        self.catalog_model(model, revision).is_some()
    }
}

/// Returns a predicate reporting whether `pins` pins segment `i` of `fm`.
pub(super) fn pinned<'a>(
    pins: &'a Pins,
    mf: &Manifest,
    fm: &FileManifest,
) -> impl Fn(usize) -> bool + 'a {
    let entry = pins.get(&want::key(&mf.model, &mf.revision));
    let fneed = entry
        .and_then(|n| n.as_ref())
        .and_then(|n| n.files.get(&fm.path));
    move |i| match entry {
        None => false,
        Some(None) => true,
        Some(Some(_)) => fneed.is_some_and(|f| f.segments.get(i).copied().unwrap_or(false)),
    }
}

/// Returns one [`Victim`] per chunk of file `fi` containing held segments
/// accepted by `keep` (or all held segments when `keep` is `None`).
pub(super) fn held_chunks(
    mf: &Arc<Manifest>,
    rs: &Arc<RevisionState>,
    fi: usize,
    keep: Option<&dyn Fn(usize) -> bool>,
) -> Vec<Victim> {
    let fm = &mf.files[fi];
    rs.view(fm, |fs| {
        let mut out = Vec::new();
        let mut runs = Vec::new();
        for c in 0..fm.num_chunks() {
            let (first, end) = fm.chunk_bounds(c);
            runs.clear();
            let mut v = Victim {
                mf: mf.clone(),
                rs: rs.clone(),
                fi,
                chunk: c,
                runs,
                bytes: 0,
                used: fs.last_used(c),
            };
            for i in first..end.min(fs.segments_done.len()) {
                if fs.segments_done[i] && keep.is_none_or(|k| k(i)) {
                    v.add(i);
                }
            }
            runs = std::mem::take(&mut v.runs);
            if !runs.is_empty() {
                v.runs = runs.clone();
                out.push(v);
            }
        }
        out
    })
}

fn holders(
    answers: &[Option<SegmentsResponse>],
    counts: impl Fn(&SegmentsResponse) -> bool,
) -> Vec<&SegmentsResponse> {
    answers.iter().flatten().filter(|a| counts(a)).collect()
}

/// Returns a predicate reporting whether any of `hs` holds segment `i` of `path`.
pub(super) fn holds<'a>(
    hs: &[&'a SegmentsResponse],
    path: &str,
) -> Box<dyn Fn(usize) -> bool + 'a> {
    let files: Vec<&'a server::FileSegments> =
        hs.iter().filter_map(|a| a.files.get(path)).collect();
    Box::new(move |i| files.iter().any(|fs| fs.has(i as i64)))
}

impl server::Cataloger for Daemon {
    fn cataloged(&self, model: &str, revision: &str) -> bool {
        Daemon::cataloged(self, model, revision)
    }

    fn catalog_models(&self) -> Vec<CatalogModel> {
        Daemon::catalog_models(self)
    }
}

impl server::StateSource for Daemon {
    fn revision_state(&self, m: &Manifest) -> std::io::Result<Arc<RevisionState>> {
        self.rev_state(m)
    }
}
