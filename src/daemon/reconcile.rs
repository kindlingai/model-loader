//! Per-model reconciliation passes and consumer-checksum application.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::dedup;
use super::disk::{SpaceNeed, segment_needs};
use super::peer::Sources;
use super::pull::{chunk_workers, lazy};
use super::requests::{FileJob, resolve_each};
use super::{Daemon, Error, ErrorKind, blocking, io_err, join_all_tasks, lock};
use crate::catalog::gofmt::{os_error, path_error};
use crate::logf;
use crate::server::{
    ModelStatus, SELECTION_PARTIAL, STATE_DOWNLOADING, STATE_ERROR, STATE_PARTIAL, STATE_PENDING,
    STATE_READY,
};
use crate::store::{Manifest, RevisionState};
use crate::transfer::{self, Ctx};
use crate::want::{self, Need, Want};

impl Daemon {
    /// Brings `w`'s manifest and files up to date. Files run highest request
    /// priority first, each fetched at its own priority. A want received on
    /// `updates` while files are being fetched immediately starts any newly
    /// requested or higher-priority files alongside those already running.
    pub(super) async fn reconcile_model(
        &self,
        ctx: &Ctx,
        w: &Want,
        mut updates: Option<watch::Receiver<Option<Want>>>,
    ) -> Result<(), Error> {
        let m = &w.model;
        // A revision being removed is skipped; the next pass sees what the selection says then.
        let Some(_running) = self.begin_reconcile(&m.name, &m.revision) else {
            return Ok(());
        };
        let manifest = match self.load_manifest_async(&m.name, &m.revision).await {
            Ok(mf) => Arc::new(mf),
            Err(_) => match self.acquire_manifest(ctx, w).await {
                Ok(mf) => mf,
                Err(e) => {
                    let is_p2p_disabled = e.is(ErrorKind::P2pDisabled);
                    let mut ms = ModelStatus {
                        model: m.name.clone(),
                        revision: m.revision.clone(),
                        state: if is_p2p_disabled {
                            STATE_ERROR.to_string()
                        } else {
                            STATE_PENDING.to_string()
                        },
                        error: e.to_string(),
                        ..ModelStatus::default()
                    };
                    if !w.whole {
                        ms.selection = SELECTION_PARTIAL.to_string();
                    }
                    self.set_status(ms);
                    return if is_p2p_disabled { Err(e) } else { Ok(()) };
                }
            },
        };

        let need = match resolve_each(&manifest, w) {
            (Some(n), _) => Arc::new(n),
            (None, err) => {
                let err = err.unwrap_or_else(|| Error::other("resolve failed"));
                self.set_status(ModelStatus {
                    model: m.name.clone(),
                    revision: m.revision.clone(),
                    state: STATE_ERROR.to_string(),
                    selection: SELECTION_PARTIAL.to_string(),
                    error: err.to_string(),
                    ..ModelStatus::default()
                });
                return Err(err);
            }
        };

        let rs = self
            .rev_state_async(&manifest)
            .await
            .map_err(|e| Error::other(format!("load state: {}", os_error(&e))))?;
        let key = want::key(&m.name, &m.revision);
        if self.verify_on_start && !self.visited(&key) {
            let (st, mf, rs2) = (self.store.clone(), manifest.clone(), rs.clone());
            let (dropped, res) = blocking(move || st.reverify(&mf, &rs2)).await?;
            res.map_err(|e| Error::other(format!("re-verify: {}", os_error(&e))))?;
            self.mark_visited(&key);
            if dropped > 0 {
                logf!(
                    "model-loader: {}@{}: re-verify dropped {} segments that no longer match the manifest",
                    m.name,
                    m.revision,
                    dropped
                );
            }
        }
        {
            let (d, mf, n, rs2) = (self.arc(), manifest.clone(), need.clone(), rs.clone());
            if let Some(err) = blocking(move || d.apply_pending_checks(&mf, &n, &rs2)).await? {
                logf!("model-loader: {}@{}: {}", m.name, m.revision, err);
            }
        }
        if rs.complete() || need.satisfied(&manifest, &rs) {
            self.set_status(progress(w, &manifest, &need, &rs, STATE_READY));
            if self.is_wan_eligible()
                && m.source.has_magnet()
                && let Err(e) = self
                    .p2p
                    .on_model_ready(m, manifest.clone(), rs.clone())
                    .await
            {
                logf!("model-loader: {}@{}: peer-to-peer: {e}", m.name, m.revision);
            }
            return Ok(());
        }

        self.set_status(progress(w, &manifest, &need, &rs, STATE_DOWNLOADING));

        let mut needs: Vec<SpaceNeed> = Vec::new();
        for (fi, fm) in manifest.files.iter().enumerate() {
            if let Some(fneed) = need.files.get(&fm.path) {
                needs.extend(segment_needs(
                    &manifest,
                    &rs,
                    fi,
                    &fneed.segments,
                    self.block_size(),
                ));
            }
        }
        let room = match self.make_room(ctx, needs).await {
            Ok(r) => r,
            Err(e) => {
                let mut ms = progress(w, &manifest, &need, &rs, STATE_ERROR);
                ms.error = e.to_string();
                self.set_status(ms);
                return Err(e);
            }
        };

        let pull = self.is_wan_eligible() && lazy(&manifest);
        let pass = Arc::new(Pass {
            d: self.arc(),
            ctx: ctx.clone(),
            w: w.clone(),
            manifest: manifest.clone(),
            need: need.clone(),
            rs: rs.clone(),
            pull,
            files: if pull { self.pull_workers } else { 1 },
            st: Mutex::new(PassState {
                errs: Vec::new(),
                last_progress: Instant::now(),
                started: HashSet::new(),
                queued: HashMap::new(),
                stale: false,
                srcs: None,
            }),
            twins: tokio::sync::OnceCell::new(),
        });
        if !pull {
            let s = pass.discover().await;
            lock(&pass.st).srcs = Some(s);
        }

        if self.is_wan_eligible() && m.source.has_magnet() && self.p2p.is_enabled() {
            let wanted_paths: Vec<&str> = need.files.keys().map(String::as_str).collect();
            self.p2p.select_files(m, &wanted_paths);
        }

        let prio = self.file_priorities(m, &manifest);
        let js = pass.jobs_for(&need, &prio);
        let mut runs: JoinSet<()> = JoinSet::new();
        runs.spawn(pass.clone().fetch(js));
        loop {
            tokio::select! {
                    r = runs.join_next() => match r {
                        None => break,
                        Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                        Some(_) => {}
                    },
                    nw = next_update(&mut updates) => {
                        let n = match resolve_each(&manifest, &nw) {
                            (Some(n), _) => n,
                            (None, _) => continue,
                        };
                        if self.is_wan_eligible() && m.source.has_magnet() && self.p2p.is_enabled() {
                let wanted_paths: Vec<&str> = need.files.keys().map(String::as_str).collect();
                self.p2p.select_files(m, &wanted_paths);
            }

            let prio = self.file_priorities(m, &manifest);
                        let js = pass.jobs_for(&n, &prio);
                        if js.is_empty() {
                            continue;
                        }
                        let pass = pass.clone();
                        runs.spawn(async move {
                            let mut needs = Vec::new();
                            for j in &js {
                                needs.extend(segment_needs(
                                    &pass.manifest,
                                    &pass.rs,
                                    j.fi,
                                    &j.fneed.segments,
                                    pass.d.block_size(),
                                ));
                            }
                            let room = match pass.d.make_room(&pass.ctx, needs).await {
                                Ok(r) => r,
                                Err(e) => {
                                    lock(&pass.st).errs.push(e);
                                    return;
                                }
                            };
                            pass.clone().fetch(js).await;
                            drop(room);
                        });
                    }
                }
        }
        drop(room);
        let errs = std::mem::take(&mut lock(&pass.st).errs);
        if let Some(err) = Error::join(errs) {
            let mut ms = progress(w, &manifest, &need, &rs, STATE_ERROR);
            ms.error = err.to_string();
            self.set_status(ms);
            return Err(err);
        }

        self.set_status(progress(w, &manifest, &need, &rs, STATE_DOWNLOADING));
        if self.is_wan_eligible()
            && m.source.has_magnet()
            && (rs.complete() || need.satisfied(&manifest, &rs))
            && let Err(e) = self
                .p2p
                .on_model_ready(m, manifest.clone(), rs.clone())
                .await
        {
            logf!("model-loader: {}@{}: peer-to-peer: {e}", m.name, m.revision);
        }
        Ok(())
    }

    /// Checks every consumer checksum in `need` covering only held segments
    /// that has not matched before, holding a file write guard so eviction
    /// skips the file while checks run. Blocking.
    pub(super) fn apply_pending_checks(
        &self,
        m: &Manifest,
        need: &Need,
        rs: &RevisionState,
    ) -> Option<Error> {
        let mut errs = Vec::new();
        let mut changed = false;
        for fm in &m.files {
            let Some(fneed) = need.files.get(&fm.path) else {
                continue;
            };
            let pending = transfer::pending_checks(fm, rs, &fneed.checks);
            if pending.is_empty() {
                continue;
            }
            changed = true;
            let _writing = self.writing_blocking(&m.model, &m.revision, fm);
            let path = self.store.file_path(&m.model, &m.revision, &fm.path);
            let f = match File::open(&path) {
                Ok(f) => f,
                Err(e) => {
                    for c in &pending {
                        let (first, last) = c.segments(fm);
                        for i in first..=last {
                            rs.drop_segment(fm, i);
                        }
                    }
                    errs.push(Error::other(path_error("open", &path, &e)));
                    continue;
                }
            };
            if let Err(e) = transfer::apply_checks(&f, fm, rs, &fneed.checks) {
                errs.push(Error::from(e).wrap(&fm.path));
            }
        }
        if changed && let Err(e) = self.store.save_state(rs) {
            errs.push(io_err(&e));
        }
        Error::join(errs)
    }
}

async fn next_update(updates: &mut Option<watch::Receiver<Option<Want>>>) -> Want {
    if let Some(rx) = updates {
        while rx.changed().await.is_ok() {
            if let Some(w) = rx.borrow_and_update().clone() {
                return w;
            }
        }
    }
    std::future::pending().await
}

/// Computes the status of `w` from `need` and `rs`.
fn progress(w: &Want, m: &Manifest, need: &Need, rs: &RevisionState, state: &str) -> ModelStatus {
    let mut ms = ModelStatus {
        model: w.model.name.clone(),
        revision: w.model.revision.clone(),
        state: state.to_string(),
        bytes_total: need.bytes(m),
        bytes_done: need.bytes_done(m, rs),
        ..ModelStatus::default()
    };
    if !w.whole {
        ms.selection = SELECTION_PARTIAL.to_string();
    }
    if rs.complete() {
        ms.state = STATE_READY.to_string();
    } else if state != STATE_ERROR && need.satisfied(m, rs) {
        ms.state = STATE_PARTIAL.to_string();
    }
    ms
}

const SOURCES_TTL: Duration = Duration::from_secs(10);

struct PassState {
    errs: Vec<Error>,
    last_progress: Instant,
    started: HashSet<String>,
    queued: HashMap<String, i64>,
    stale: bool,
    srcs: Option<Arc<Sources>>,
}

struct Pass {
    d: Arc<Daemon>,
    ctx: Ctx,
    w: Want,
    manifest: Arc<Manifest>,
    need: Arc<Need>,
    rs: Arc<RevisionState>,
    pull: bool,
    files: usize,
    st: Mutex<PassState>,
    twins: tokio::sync::OnceCell<dedup::Twins>,
}

impl Pass {
    async fn discover(&self) -> Arc<Sources> {
        let m = &self.w.model;
        let peers = self
            .d
            .discoverer()
            .peers(&self.ctx.cancel)
            .await
            .unwrap_or_default();
        Arc::new(
            self.d
                .build_sources(&self.ctx, m, &self.manifest, peers)
                .await,
        )
    }

    fn jobs_for(&self, n: &Need, prio: &HashMap<String, i64>) -> Vec<FileJob> {
        let mut st = lock(&self.st);
        let mut js = Vec::new();
        for (fi, fm) in self.manifest.files.iter().enumerate() {
            let Some(fneed) = n.files.get(&fm.path) else {
                continue;
            };
            if st.started.contains(&fm.path) || self.rs.view(fm, |fs| fs.complete) {
                continue;
            }
            let p = prio.get(&fm.path).copied().unwrap_or(0);
            if let Some(&q) = st.queued.get(&fm.path)
                && p <= q
            {
                continue;
            }
            st.queued.insert(fm.path.clone(), p);
            js.push(FileJob {
                fi,
                fneed: fneed.clone(),
                prio: p,
            });
        }
        js.sort_by_key(|j| std::cmp::Reverse(j.prio));
        js
    }

    async fn fetch(self: Arc<Self>, js: Vec<FileJob>) {
        let slots = Arc::new(Semaphore::new(self.files));
        let workers = chunk_workers(self.d.pull_workers, js.len());
        let mut set = JoinSet::new();
        for j in js {
            if self.ctx.err().is_some() {
                break;
            }
            let permit = tokio::select! {
                p = slots.clone().acquire_owned() => match p {
                    Ok(p) => p,
                    Err(_) => break,
                },
                _ = self.ctx.cancel.cancelled() => break,
            };
            if self.ctx.err().is_some() {
                break;
            }
            let (begun, rediscover, mut s) = {
                let mut st = lock(&self.st);
                let begun = !st.started.insert(self.manifest.files[j.fi].path.clone());
                let rediscover = !begun
                    && !self.pull
                    && (st.stale
                        || st
                            .srcs
                            .as_ref()
                            .is_some_and(|s| s.built_at.elapsed() >= SOURCES_TTL));
                st.stale = st.stale && !rediscover;
                (begun, rediscover, st.srcs.clone())
            };
            if begun {
                continue;
            }
            if rediscover {
                let fresh = self.discover().await;
                if self.ctx.err().is_some() {
                    break;
                }
                lock(&self.st).srcs = Some(fresh.clone());
                s = Some(fresh);
            }
            let pass = self.clone();
            set.spawn(async move {
                let _permit = permit;
                pass.fetch_one(j, s, workers).await;
            });
        }
        join_all_tasks(&mut set).await;
    }

    async fn fetch_one(self: &Arc<Self>, j: FileJob, s: Option<Arc<Sources>>, workers: usize) {
        let d = &self.d;
        let m = &self.w.model;
        let fm = &self.manifest.files[j.fi];
        let ctx = self.ctx.clone().with_priority(j.prio);
        let mut err: Option<Error> = None;
        let mut reused = false;
        let done = d.writing_async(&m.name, &m.revision, fm).await;
        if d.dedup && j.fneed.whole {
            let twins = self
                .twins
                .get_or_try_init(|| {
                    let d = d.clone();
                    blocking(move || d.twins())
                })
                .await
                .cloned();
            let reuse = match twins {
                Ok(twins) => {
                    d.reuse_held(&ctx, m, &self.manifest, j.fi, &self.rs, twins)
                        .await
                }
                Err(e) => Err(e),
            };
            match reuse {
                Ok(r) => reused = r,
                Err(e) => err = Some(e),
            }
        }
        if !reused && err.is_none() {
            let pass_progress = Arc::clone(self);
            let on_progress: transfer::ProgressFn = Arc::new(move || {
                pass_progress.report_progress();
            });
            if self.pull {
                err = d
                    .pull_file(
                        &ctx,
                        m,
                        &self.manifest,
                        j.fi,
                        &j.fneed.segments,
                        &j.fneed.checks,
                        workers,
                        Some(on_progress),
                    )
                    .await
                    .err();
            } else {
                let s = s.unwrap_or_default();
                let opts = transfer::Options {
                    start: crate::xxh64::sum64(d.node_id.as_bytes()) as usize,
                    need: Some(j.fneed.segments.clone()),
                    order: Some(s.order(fm)),
                    limit: Some(d.limit.clone()),
                    priority: j.prio,
                    checks: j.fneed.checks.clone(),
                    on_progress: Some(on_progress),
                    ..transfer::Options::default()
                };
                err = transfer::fetch_file(
                    &ctx,
                    &d.store,
                    &m.name,
                    &m.revision,
                    fm,
                    &self.rs,
                    &s.fetchers,
                    &opts,
                )
                .await
                .err()
                .map(Error::from);
            }
        }
        drop(done);
        if let Some(err) = err {
            let err = err.wrap(format!("fetch {}", fm.path));
            logf!("model-loader: {}@{}: {}", m.name, m.revision, err);
            {
                let mut st = lock(&self.st);
                st.errs.push(err.clone());
                st.stale = true;
                st.last_progress = Instant::now();
            }
            let mut ms = progress(
                &self.w,
                &self.manifest,
                &self.need,
                &self.rs,
                STATE_DOWNLOADING,
            );
            ms.error = err.to_string();
            d.set_status(ms);
            return;
        }
        self.report_progress();
    }

    fn report_progress(&self) {
        let should_report = {
            let mut st = lock(&self.st);
            if st.last_progress.elapsed() >= Duration::from_secs(1) {
                st.last_progress = Instant::now();
                true
            } else {
                false
            }
        };
        if should_report {
            self.d.set_status(progress(
                &self.w,
                &self.manifest,
                &self.need,
                &self.rs,
                STATE_DOWNLOADING,
            ));
        }
    }
}
