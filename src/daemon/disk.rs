//! Disk budget and eviction (kindlingai/model-loader#15). Port of
//! `disk.go`.
//!
//! The store's use is the disk space its model files take: the blocks the
//! filesystem has allocated to them (`Store::allocated`). That counts what
//! is really on disk, including bytes a failed transfer wrote and space a
//! hole punch could not free, and it holds across restarts.
//!
//! With a budget, a fetch first reserves room for every segment it still
//! has to fetch. A reservation is per segment, shared by every fetch of
//! that segment. If the store's use plus what every reservation still has
//! to fetch would go over the budget, the node frees space until it fits:
//!
//!  1. Bytes in files nothing is writing that no held segment covers (left
//!     by a failed transfer) are freed.
//!  2. Held segments are evicted, least recently used first.
//!
//! A segment may be evicted only when all of these hold:
//!
//!   - Nothing on this node wants it: no request, and no entry of the
//!     selection file, names it. Those pieces are pinned. The pins are read
//!     again just before each eviction, under pin_mu, which a request change
//!     also holds, so a request acknowledged before eviction is never
//!     overtaken by it.
//!   - Nothing is serving it, nor writing its file, just now.
//!   - The fleet keeps a copy. A root (one that can fetch the model from its
//!     origin) may always evict, as the origin has it. A peer may evict only
//!     a segment a root holds, or a peer with a lower node ID holds. Of the
//!     peers holding a segment no root holds, the one with the lowest ID
//!     never evicts it, so two peers evicting at once cannot both drop the
//!     last copy. A peer that does not answer is taken to hold nothing.
//!
//! A revision the catalog no longer names, and that no saved request or
//! selection entry here names either, is retired: at every tick its
//! segments are evicted, whatever the budget, by the same fleet rule except
//! that no node can fetch it again, roots included. So a node drops a
//! retired segment only if a node with a lower ID holds it, and the
//! lowest-ID holder keeps one copy until it is removed by hand. Once nothing
//! of it is held here, its files, state and manifest go.
//!
//! For the same reason a root's copy counts for a peer only while the
//! root's catalog names the revision (cataloged in /segments).
//!
//! Without a budget nothing is evicted or removed.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use futures_util::future::join_all;

use super::peer::AVAILABILITY_TIMEOUT;
use super::requests::resolve_each;
use super::{Daemon, Error, blocking, io_err, lock};
use crate::catalog::Model;
use crate::catalog::gofmt::os_error;
use crate::logf;
use crate::server::{self, DiskStatus, DoneFn, SegmentsResponse};
use crate::store::{FileManifest, Manifest, RevisionRef, RevisionState, runs};
use crate::transfer::Ctx;
use crate::want::{self, Need};

/// The room still to fetch for a reservation.
pub(super) type RemainingFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Room held for some segments of one chunk that fetches still have to
/// fetch.
pub(super) struct Reservation {
    refs: i64,
    remaining: RemainingFn,
    chunk: Option<Arc<Mutex<ChunkNeed>>>,
}

/// The reservations, by key; shared with the [`Room`]s that release them.
pub(super) type Reserved = Arc<Mutex<HashMap<String, Reservation>>>;

/// One thing a fetch needs room for, keyed so that fetches of the same
/// chunk share one reservation.
pub(super) struct SpaceNeed {
    pub(super) key: String,
    pub(super) remaining: RemainingFn,
    pub(super) chunk: Option<Arc<Mutex<ChunkNeed>>>,
}

/// The segments of one chunk of a file that fetches need, held or not.
/// Fetches of the same chunk share one, the union of what each needs.
pub(super) struct ChunkNeed {
    rs: Arc<RevisionState>,
    mf: Arc<Manifest>,
    fi: usize,
    bs: i64,
    first: usize,    // the chunk's first segment
    segs: Vec<bool>, // segs[k]: segment first+k is needed

    // The last count, at rs generation gen; see remaining.
    counted: bool,
    generation: u64,
    left: u64,
}

impl ChunkNeed {
    /// The room the segments not held yet need, in the filesystem blocks
    /// each touches, bs bytes a block, as the store's use is counted.
    fn remaining(&mut self) -> i64 {
        let generation = self.rs.generation();
        if self.counted && self.generation == generation {
            return self.left as i64;
        }
        let fm = &self.mf.files[self.fi];
        let (first, bs) = (self.first, self.bs);
        let n: i64 = self.rs.view(fm, |fs| {
            let mut n = 0;
            for (k, &want) in self.segs.iter().enumerate() {
                let i = first + k;
                if !want || fs.segments_done.get(i).copied().unwrap_or(false) {
                    continue;
                }
                let (start, end) = fm.segment_bounds(i);
                n += round_up(end, bs) - start / bs * bs;
            }
            n
        });
        self.counted = true;
        self.generation = generation;
        self.left = n as u64;
        n
    }
}

/// The room the segments segs marks of file fi of mf need until they are
/// held, one reservation per chunk.
pub(super) fn segment_needs(
    mf: &Arc<Manifest>,
    rs: &Arc<RevisionState>,
    fi: usize,
    segs: &[bool],
    bs: i64,
) -> Vec<SpaceNeed> {
    let fm = &mf.files[fi];
    let mut chunks: Vec<(usize, ChunkNeed)> = Vec::new();
    rs.view(fm, |fs| {
        for (i, &want) in segs.iter().enumerate() {
            if !want || fs.segments_done.get(i).copied().unwrap_or(false) {
                continue;
            }
            let c = fm.chunk_of(i);
            if chunks.last().is_none_or(|(cur, _)| *cur != c) {
                let (first, end) = fm.chunk_bounds(c);
                chunks.push((
                    c,
                    ChunkNeed {
                        rs: rs.clone(),
                        mf: mf.clone(),
                        fi,
                        bs,
                        first,
                        segs: vec![false; end - first],
                        counted: false,
                        generation: 0,
                        left: 0,
                    },
                ));
            }
            let cur = &mut chunks.last_mut().expect("pushed above").1;
            cur.segs[i - cur.first] = true;
        }
    });
    chunks
        .into_iter()
        .map(|(c, cn)| {
            let chunk = Arc::new(Mutex::new(cn));
            let ch = chunk.clone();
            SpaceNeed {
                key: use_key(&mf.model, &mf.revision, &fm.path, c as i64),
                remaining: Arc::new(move || lock(&ch).remaining()),
                chunk: Some(chunk),
            }
        })
        .collect()
}

/// Rounds n up to a multiple of bs.
pub(super) fn round_up(n: i64, bs: i64) -> i64 {
    (n + bs - 1) / bs * bs
}

/// Room reserved by make_room, released when dropped.
pub(super) struct Room {
    reserved: Option<Reserved>,
    keys: Vec<String>,
}

impl Room {
    fn none() -> Room {
        Room {
            reserved: None,
            keys: Vec::new(),
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        let Some(reserved) = &self.reserved else {
            return;
        };
        let mut res = lock(reserved);
        for k in &self.keys {
            if let Some(r) = res.get_mut(k) {
                r.refs -= 1;
                if r.refs <= 0 {
                    res.remove(k);
                }
            }
        }
    }
}

/// What eviction may remove of one chunk of a file (one segment, for a
/// file of 64 MiB segments): its held segments, as sorted half-open index
/// ranges.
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
    /// v without its runs: a clone that allocates nothing.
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

    /// Keeps the segments of v keep reports true for, and their bytes: v
    /// itself if it keeps every one.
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

    /// Adds segment i, past every segment v has, and its bytes.
    fn add(&mut self, i: usize) {
        match self.runs.last_mut() {
            Some(last) if last[1] == i => last[1] += 1,
            _ => self.runs.push([i, i + 1]),
        }
        let (start, end) = self.mf.files[self.fi].segment_bounds(i);
        self.bytes += end - start;
    }
}

/// What the fleet said of each revision, so the calls of one disk pass
/// ask each peer once.
pub(super) type Asked = HashMap<String, Vec<Option<SegmentsResponse>>>;

/// For each revision this node wants, what of it is wanted: `None` means
/// all of it.
pub(super) type Pins = HashMap<String, Option<Need>>;

/// Marks chunks of a file in use (served or written) until dropped; see
/// [`Daemon::begin_use`].
pub struct InUse {
    serving: Arc<Mutex<HashMap<String, i64>>>,
    keys: Vec<String>,
}

impl Drop for InUse {
    fn drop(&mut self) {
        let mut serving = lock(&self.serving);
        for k in &self.keys {
            if let Some(n) = serving.get_mut(k) {
                *n -= 1;
                if *n <= 0 {
                    serving.remove(k);
                }
            }
        }
    }
}

impl Daemon {
    /// The store's filesystem block size, looked up once.
    pub(super) fn block_size(&self) -> i64 {
        *self.bs.get_or_init(|| self.store.block_size())
    }

    /// Reserves room for needs, freeing space as it must so that the
    /// store's use plus every reservation fits the budget. It returns the
    /// Room to drop once the fetch is over, or an error if the needs cannot
    /// fit even after freeing everything it may.
    pub(super) async fn make_room(&self, ctx: &Ctx, needs: Vec<SpaceNeed>) -> Result<Room, Error> {
        if self.disk_budget <= 0 || needs.is_empty() {
            return Ok(Room::none());
        }
        let _disk = self.disk_mu.lock().await;
        let mut joined = true;
        {
            let mut res = lock(&self.reserved);
            for n in &needs {
                match res.get_mut(&n.key) {
                    None => {
                        res.insert(
                            n.key.clone(),
                            Reservation {
                                refs: 0,
                                remaining: n.remaining.clone(),
                                chunk: n.chunk.clone(),
                            },
                        );
                        joined = false;
                    }
                    Some(r) => {
                        if let (Some(rc), Some(nc)) = (&r.chunk, &n.chunk)
                            && !Arc::ptr_eq(rc, nc)
                        {
                            // The reservation covers what every fetch of the
                            // chunk needs.
                            let want = lock(nc).segs.clone();
                            let mut rc = lock(rc);
                            for (k, &w) in want.iter().enumerate() {
                                if w && k < rc.segs.len() && !rc.segs[k] {
                                    rc.segs[k] = true;
                                    rc.counted = false;
                                    joined = false;
                                }
                            }
                        }
                    }
                }
                if let Some(r) = res.get_mut(&n.key) {
                    r.refs += 1;
                }
            }
        }
        let room = Room {
            reserved: Some(self.reserved.clone()),
            keys: needs.into_iter().map(|n| n.key).collect(),
        };
        if joined {
            // Every segment is being fetched already, and was let in: the
            // bytes it wrote so far are in the store's use and its whole
            // length is still reserved, so checking again would count them
            // twice.
            return Ok(room);
        }
        let mut m = self.measure().await;
        if let Ok((used, need)) = m
            && used + need > self.disk_budget
        {
            self.free_locked(ctx, None).await;
            m = self.measure().await;
        }
        let (used, need) = match m {
            Ok(v) => v,
            Err(e) => return Err(Error::other(format!("disk budget: {}", os_error(&e)))),
        };
        self.set_disk_used(used);
        if used + need > self.disk_budget {
            return Err(Error::other(format!(
                "disk budget: {used} bytes on disk and {need} to fetch, over the budget of {} bytes; nothing more may be evicted",
                self.disk_budget
            )));
        }
        Ok(room)
    }

    /// Holds a reservation for each of needs, as a fetch would (tests).
    #[cfg(test)]
    pub(super) fn reserve(&self, needs: Vec<SpaceNeed>) {
        let mut res = lock(&self.reserved);
        for n in needs {
            res.insert(
                n.key,
                Reservation {
                    refs: 1,
                    remaining: n.remaining,
                    chunk: n.chunk,
                },
            );
        }
    }

    /// measure_locked, off the async threads. disk_mu is held.
    async fn measure(&self) -> std::io::Result<(i64, i64)> {
        let d = self.arc();
        blocking(move || d.measure_locked())
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())))
    }

    /// The store's use and what every reservation still has to fetch. What
    /// is still to fetch is read first: a segment that lands in between is
    /// then counted twice, never not at all. disk_mu is held.
    pub(super) fn measure_locked(&self) -> std::io::Result<(i64, i64)> {
        let fns: Vec<RemainingFn> = lock(&self.reserved)
            .values()
            .map(|r| r.remaining.clone())
            .collect();
        let need: i64 = fns.iter().map(|f| f().max(0)).sum();
        let used = self.store.allocated()?;
        Ok((used, need))
    }

    /// Whether the store's use plus every reservation fits the budget.
    /// disk_mu is held.
    pub(super) fn fits_locked(&self) -> bool {
        self.measure_locked()
            .is_ok_and(|(used, need)| used + need <= self.disk_budget)
    }

    /// Frees space until the store's use plus every reservation fits the
    /// budget, or nothing more may be freed: first bytes no held segment
    /// covers, then victims, oldest use first. disk_mu is held.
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

    /// The part of free_locked after the fleet has answered.
    fn evict_victims_locked(&self, vs: Vec<Victim>) {
        // Read the pins again, under pin_mu, now that the fleet has
        // answered: a request made meanwhile pins what it names before it
        // is answered.
        let _pin = lock(&self.pin_mu);
        let pins = match self.pins() {
            Ok(p) => p,
            Err(e) => {
                logf!("model-loader: not evicting: {}", e);
                return;
            }
        };
        let Ok((used, need)) = self.measure_locked() else {
            return;
        };
        let mut over = used + need - self.disk_budget;
        // Pick victims, oldest first, until their bytes cover what is over,
        // then evict them together: one state save per revision, not one
        // per chunk. Freed space is measured again after, and another batch
        // goes if holes did not free what was counted (a partial block,
        // say).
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
            let Ok((used, need)) = self.measure_locked() else {
                return;
            };
            over = used + need - self.disk_budget;
        }
    }

    /// Frees, in every file nothing is writing, the space under segments
    /// not held: what a transfer wrote before it failed, or a hole punch
    /// that failed before. A segment counts as not held only if neither the
    /// state in memory nor the one saved says it is: one whose drop was not
    /// saved would be held again after a restart. A segment being served is
    /// left alone, as the reader may have its bytes still to send. disk_mu
    /// is held.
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
                // Only a file with more on disk than its held segments take
                // has anything to free. (Allocated includes the blocks a
                // held run's ends share with unheld bytes: none of those can
                // be freed anyway.)
                let held_bytes = rs.view(fm, |fs| fs.bytes_done(fm));
                if alloc <= held_bytes {
                    continue;
                }
                let saved_held = saved.view(fm, |fs| fs.segments_done.clone());
                let serving = lock(&self.serving);
                if serving
                    .get(&use_key(&mf.model, &mf.revision, &fm.path, FILE_USE))
                    .copied()
                    .unwrap_or(0)
                    == 0
                {
                    let busy = chunks_in_use_locked(&serving, &mf, fm);
                    let free: Vec<bool> = rs.view(fm, |fs| {
                        (0..fm.num_segments())
                            .map(|i| {
                                !fs.segments_done.get(i).copied().unwrap_or(false)
                                    && !saved_held.get(i).copied().unwrap_or(false)
                                    && !busy.contains(&fm.chunk_of(i))
                            })
                            .collect()
                    });
                    let _ =
                        self.store
                            .free_segments(&mf.model, &mf.revision, fm, &runs(&free), false);
                }
                drop(serving);
            }
        }
    }

    /// Runs at every reconcile tick: with a budget, it evicts what it may
    /// of retired revisions, frees space down to the budget (it may have
    /// been lowered), and counts what could be evicted, for /status.
    pub(super) async fn disk_pass(&self, ctx: &Ctx) {
        let _disk = self.disk_mu.lock().await;
        if self.disk_budget > 0 {
            self.retire_locked(ctx).await;
        }
        // Eviction and the count after it share what the fleet said: the
        // pass asks each peer once.
        let mut asked = Asked::new();
        if self.disk_budget > 0 {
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
        if self.disk_budget <= 0 {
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
        });
    }

    fn set_disk(&self, ds: DiskStatus) {
        lock(&self.mu).disk = Some(ds);
    }

    fn set_disk_used(&self, used: i64) {
        let mut g = lock(&self.mu);
        let budget = self.disk_budget;
        let ds = g.disk.get_or_insert(DiskStatus {
            budget_bytes: budget,
            ..DiskStatus::default()
        });
        ds.used_bytes = used;
    }

    /// For each revision this node wants, what of it is wanted: `None`
    /// means all of it. It fails if the wants cannot all be worked out;
    /// then nothing may be evicted, as a pinned piece could look unwanted.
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

    /// The held segments this node may evict now, least recently used
    /// first: not pinned, not in use, and kept by the fleet. asked, if set,
    /// keeps what the fleet said of each revision, so calls that share it
    /// ask each peer once.
    pub(super) async fn victims(
        &self,
        ctx: &Ctx,
        mut asked: Option<&mut Asked>,
    ) -> Result<Vec<Victim>, Error> {
        // The store is read off the async threads; only the fleet's answers
        // are awaited here.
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
                continue; // see retire_locked.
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
                        file = Some(v.fi); // mine holds one manifest
                        keep = holds(&keeps, &v.fm().path); // once a file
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

    /// The held chunks of r that pins leaves and nothing uses; none for a
    /// revision with no manifest. Blocking.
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

    /// Whether this node can fetch m from its origin.
    pub(super) fn can_refetch(&self, m: &Model) -> bool {
        self.is_wan_eligible() && self.sources.for_model(m).is_ok()
    }

    /// Asks every peer, in parallel, what it holds of model@revision. An
    /// entry is `None` for a peer that did not answer, answered for another
    /// revision, or (with mf) answered with files or ranges mf does not
    /// have; this node's own answer is left out.
    pub(super) async fn ask_peers(
        &self,
        ctx: &Ctx,
        model: &str,
        revision: &str,
        mf: Option<&Manifest>,
    ) -> Vec<Option<SegmentsResponse>> {
        let Ok(peers) = self.discoverer().peers(&ctx.cancel).await else {
            return vec![None]; // unknown: one peer that did not answer.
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

    /// The answers of nodes that keep a copy of a file's segments, so this
    /// node may drop its own: a root whose catalog names the revision (so it
    /// can fetch it again), or a node with a lower ID.
    pub(super) fn fleet_keeps<'a>(
        &self,
        answers: &'a [Option<SegmentsResponse>],
    ) -> Vec<&'a SegmentsResponse> {
        holders(answers, |a| {
            (a.is_root() && a.cataloged.is_none_or(|c| c))
                || (!a.node_id.is_empty() && a.node_id < self.node_id)
        })
    }

    /// The answers of nodes with a lower ID than this one: the rule for
    /// retired revisions, which no node can fetch again.
    pub(super) fn lower_holds<'a>(
        &self,
        answers: &'a [Option<SegmentsResponse>],
    ) -> Vec<&'a SegmentsResponse> {
        holders(answers, |a| {
            !a.node_id.is_empty() && a.node_id < self.node_id
        })
    }

    /// Removes the segments of v from the store (see evict_batch). It
    /// reports whether it dropped any from the state.
    #[cfg(test)]
    #[allow(dead_code)] // TODO(tests)
    pub(super) fn evict(&self, v: &Victim) -> (bool, Option<Error>) {
        let (dropped, errs) = self.evict_batch_n(std::slice::from_ref(v));
        (dropped > 0, Error::join(errs))
    }

    /// Removes the segments of every victim of vs whose chunk is not in
    /// use, and returns what went wrong.
    pub(super) fn evict_batch(&self, vs: &[Victim]) -> Vec<Error> {
        self.evict_batch_n(vs).1
    }

    /// Removes the held segments of every victim of vs whose chunk is not
    /// in use; those no longer held are left alone. They are dropped from
    /// the state in memory, with the chunk marked in use so nothing serves
    /// or fetches into it meanwhile; each revision's state is saved once;
    /// then their blocks are freed. A revision whose save fails keeps its
    /// bytes. It returns how many victims it dropped segments of; the space
    /// it frees is measured, not assumed.
    pub(super) fn evict_batch_n(&self, vs: &[Victim]) -> (usize, Vec<Error>) {
        let mut taken: Vec<(Victim, bool)> = Vec::new();
        let mut keys = Vec::new();
        {
            let mut serving = lock(&self.serving);
            for v in vs {
                if in_use_locked(&serving, v) {
                    continue;
                }
                let fm = v.fm();
                let unlock = v.rs.lock_file(&fm.path);
                let v =
                    v.rs.view(fm, |fs| v.clone().filter(|i| !fs.trust_of(i).is_empty()));
                if !v.runs.is_empty() {
                    v.rs.evict_segments(fm, &v.runs);
                    let last =
                        v.rs.view(fm, |fs| fs.segments_done.iter().all(|held| !held));
                    let k = use_key(&v.mf.model, &v.mf.revision, &fm.path, v.chunk as i64);
                    *serving.entry(k.clone()).or_insert(0) += 1;
                    keys.push(k);
                    taken.push((v, last));
                }
                drop(unlock);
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
            // The chunk is marked in use, so nothing writes into it now. A
            // file with nothing held is removed only if nothing writes any
            // of it (FILE_USE); else just the hole is punched. If this fails
            // the space stays charged, and reclaim_locked tries again.
            if *last {
                let serving = lock(&self.serving);
                let writing = serving
                    .get(&use_key(&v.mf.model, &v.mf.revision, &fm.path, FILE_USE))
                    .copied()
                    .unwrap_or(0);
                if writing == 0 {
                    let res =
                        self.store
                            .free_segments(&v.mf.model, &v.mf.revision, fm, &v.runs, true);
                    drop(serving);
                    if let Err(e) = res {
                        errs.push(fail(e));
                    }
                    continue;
                }
            }
            if let Err(e) =
                self.store
                    .free_segments(&v.mf.model, &v.mf.revision, fm, &v.runs, false)
            {
                errs.push(fail(e));
            }
        }
        (taken.len(), errs)
    }

    /// Evicts what it may of every retired revision (see the top of this
    /// file), and removes one once nothing of it is held here. disk_mu is
    /// held.
    pub(super) async fn retire_locked(&self, ctx: &Ctx) {
        // The store is read and written off the async threads; only the
        // fleet's answers are awaited here.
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
                // None: a download that never finished; see below.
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
        let _pin = lock(&self.pin_mu); // see free_locked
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
                    held = true; // a segment only this node holds stays.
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
        let serving = lock(&self.serving);
        if revision_in_use_locked(&serving, r) {
            return;
        }
        let paths: Vec<&str> = mf.files.iter().map(|fm| fm.path.as_str()).collect();
        rs.close(); // no save put off for later may write it back.
        let load = lock(&self.state_load_mu); // no rev_state load in between
        let res = self.store.remove_revision(&r.model, &r.revision, &paths);
        // Closed, rs saves nothing more: load it again if needed.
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
        drop(serving);
    }

    /// Whether a saved request or an entry of the selection file names r,
    /// whatever the catalog says: such a revision is kept until it is
    /// released.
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

    /// Whether every peer answered and said its catalog no longer names the
    /// revision.
    #[cfg(test)]
    #[allow(dead_code)] // TODO(tests)
    pub(super) fn fleet_retired(&self, answers: &[Option<SegmentsResponse>]) -> bool {
        answers
            .iter()
            .all(|a| a.as_ref().is_some_and(|a| a.cataloged == Some(false)))
    }

    /// Go's `Cataloged` (server.Cataloger).
    pub fn cataloged(&self, model: &str, revision: &str) -> bool {
        self.catalog_model(model, revision).is_some()
    }

    /// Whether v is being served or its file written.
    pub(super) fn in_use(&self, v: &Victim) -> bool {
        in_use_locked(&lock(&self.serving), v)
    }

    /// Marks keys in use until the returned guard is dropped.
    pub(super) fn use_keys(&self, keys: Vec<String>) -> InUse {
        let mut serving = lock(&self.serving);
        for k in &keys {
            *serving.entry(k.clone()).or_insert(0) += 1;
        }
        InUse {
            serving: self.serving.clone(),
            keys,
        }
    }

    /// Marks fm's file as being written, so eviction leaves the whole file
    /// alone, until the returned guard is dropped.
    pub(super) fn writing(&self, model: &str, revision: &str, fm: &FileManifest) -> InUse {
        self.use_keys(vec![use_key(model, revision, &fm.path, FILE_USE)])
    }

    /// Marks the chunks of the segments segs marks of fm in use.
    pub(super) fn use_segments(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        segs: &[bool],
    ) -> InUse {
        let mut keys = Vec::new();
        let mut last = None;
        for (i, &s) in segs.iter().enumerate() {
            let c = fm.chunk_of(i);
            if s && last != Some(c) {
                keys.push(use_key(model, revision, &fm.path, c as i64));
                last = Some(c);
            }
        }
        self.use_keys(keys)
    }

    /// Go's `BeginUse` (server.UseTracker): segments being served are not
    /// evicted, and serving them counts as a use.
    pub fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> InUse {
        let (first, last) = (fm.segment_index(start), fm.segment_index(end - 1));
        let keys = (fm.chunk_of(first)..=fm.chunk_of(last))
            .map(|c| use_key(model, revision, &fm.path, c as i64))
            .collect();
        let done = self.use_keys(keys);
        let rs = lock(&self.states).get(&want::key(model, revision)).cloned();
        if let Some(rs) = rs {
            rs.touch(fm, first, last);
        }
        done
    }
}

/// Whether pins names each segment of fm.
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

/// For each chunk of file fi with a held segment keep reports true for
/// (`None`: every one), a victim of those segments.
pub(super) fn held_chunks(
    mf: &Arc<Manifest>,
    rs: &Arc<RevisionState>,
    fi: usize,
    keep: Option<&dyn Fn(usize) -> bool>,
) -> Vec<Victim> {
    let fm = &mf.files[fi];
    rs.view(fm, |fs| {
        let mut out = Vec::new();
        let mut runs = Vec::new(); // reused: each victim gets a copy its own size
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

/// The answers that count.
fn holders(
    answers: &[Option<SegmentsResponse>],
    counts: impl Fn(&SegmentsResponse) -> bool,
) -> Vec<&SegmentsResponse> {
    answers.iter().flatten().filter(|a| counts(a)).collect()
}

/// Whether one of hs holds segment i of the file at path.
pub(super) fn holds<'a>(
    hs: &[&'a SegmentsResponse],
    path: &str,
) -> Box<dyn Fn(usize) -> bool + 'a> {
    let files: Vec<&'a server::FileSegments> =
        hs.iter().filter_map(|a| a.files.get(path)).collect();
    Box::new(move |i| files.iter().any(|fs| fs.has(i as i64)))
}

/// The chunks of fm being served or fetched. serving is the locked map.
fn chunks_in_use_locked(
    serving: &HashMap<String, i64>,
    mf: &Manifest,
    fm: &FileManifest,
) -> HashSet<usize> {
    let prefix = format!("{}\x00{}\x00", want::key(&mf.model, &mf.revision), fm.path);
    serving
        .iter()
        .filter(|(_, n)| **n > 0)
        .filter_map(|(k, _)| k.strip_prefix(&prefix)?.parse::<usize>().ok())
        .collect()
}

/// The chunk index use_key takes for a whole file: something is writing
/// it. Use is counted per chunk (see `store::chunk_size`; a segment, for a
/// file of 64 MiB segments).
pub(super) const FILE_USE: i64 = -1;

pub(super) fn use_key(model: &str, revision: &str, path: &str, chunk: i64) -> String {
    format!("{}\x00{path}\x00{chunk}", want::key(model, revision))
}

fn in_use_locked(serving: &HashMap<String, i64>, v: &Victim) -> bool {
    let fm = v.fm();
    let n = |c: i64| {
        serving
            .get(&use_key(&v.mf.model, &v.mf.revision, &fm.path, c))
            .copied()
            .unwrap_or(0)
    };
    n(v.chunk as i64) > 0 || n(FILE_USE) > 0
}

/// Whether anything of r is being served or written. serving is the
/// locked map.
fn revision_in_use_locked(serving: &HashMap<String, i64>, r: &RevisionRef) -> bool {
    let prefix = format!("{}\x00", want::key(&r.model, &r.revision));
    serving
        .iter()
        .any(|(k, n)| *n > 0 && k.starts_with(&prefix))
}

impl server::Cataloger for Daemon {
    fn cataloged(&self, model: &str, revision: &str) -> bool {
        Daemon::cataloged(self, model, revision)
    }
}

impl server::UseTracker for Daemon {
    fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> DoneFn {
        let g = Daemon::begin_use(self, model, revision, fm, start, end);
        Box::new(move || drop(g))
    }
}

impl server::StateSource for Daemon {
    fn revision_state(&self, m: &Manifest) -> std::io::Result<Arc<RevisionState>> {
        self.rev_state(m)
    }
}
