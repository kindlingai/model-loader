//! Named local requests: each request contributes its pieces to what the
//! node wants alongside the selection file.
//!
//! Every reconcile adds the pieces of every request to the selection's. So
//! a replaced request fetches only what the node does not hold yet, and the
//! pieces both requests name are kept, not fetched again. While a request
//! exists its pieces are wanted, and so pinned: eviction removes only
//! pieces nothing wants.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use time::OffsetDateTime;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use super::{Daemon, Error, ErrorKind, blocking, lock};
use crate::catalog::{Model, Pieces, Selection};
use crate::logf;
use crate::request::{self, Request};
use crate::server::{
    self, CatalogModel, CatalogSource, RequestStatus, STATE_DOWNLOADING, STATE_INVALID,
    STATE_PENDING, STATE_READY,
};
use crate::store::{Manifest, RevisionState};
use crate::transfer;
use crate::want::{self, FileNeed, Need, Want};

/// How often wait_request looks at a request between status changes.
const WAIT_POLL: Duration = Duration::from_millis(250);

/// The text of an error that some pieces of a want were left out.
const ERR_SOME_PIECES: &str = "some pieces do not match the manifest";

/// A file a reconcile pass fetches, what it needs of it, and the priority
/// its transfers ask for slots at.
pub(super) struct FileJob {
    pub(super) fi: usize,
    pub(super) fneed: FileNeed,
    pub(super) prio: i64,
}

/// A request's need, worked out once for the request and manifest it was
/// worked out from: a consumer waiting on a request asks for its status
/// four times a second.
pub(super) struct ResolvedNeed {
    updated: OffsetDateTime,
    mf: Arc<Manifest>,
    need: Result<Arc<Need>, want::Error>,

    // What the need came to against rs at generation gen.
    rs: Option<Arc<RevisionState>>,
    generation: u64,
    total: i64,
    done: i64,
    ready: bool,
    has_counted: bool,
}

/// Sets each want's priority to its highest request priority and orders
/// wants by it, highest first, keeping catalog order among equals. The
/// order is the order models start in.
pub(super) fn sort_by_priority(wants: &mut [Want], prio: &HashMap<String, i64>) {
    if prio.is_empty() {
        return;
    }
    for w in wants.iter_mut() {
        w.priority = prio
            .get(&want::key(&w.model.name, &w.model.revision))
            .copied()
            .unwrap_or(0);
    }
    wants.sort_by_key(|w| std::cmp::Reverse(w.priority));
}

impl Daemon {
    /// sel with the pieces of every request added, and the highest request
    /// priority of each model revision.
    pub(super) fn with_requests(&self, sel: &Selection) -> (Selection, HashMap<String, i64>) {
        let mut prio = HashMap::new();
        let reqs = self.requests.as_ref().map(|r| r.list()).unwrap_or_default();
        if reqs.is_empty() {
            return (sel.clone(), prio);
        }
        let mut out = sel.clone();
        for r in reqs {
            let k = want::key(&r.model, &r.revision);
            let p = prio.entry(k).or_insert(r.priority);
            if r.priority > *p {
                *p = r.priority;
            }
            out.partial.push(r.pieces);
        }
        (out, prio)
    }

    /// For each file of m's manifest mf that a request needs, the highest
    /// priority of the requests that need it. A file no request needs has
    /// the selection file's priority, 0. So the files a request asks for are
    /// fetched ahead of the rest of a model the selection wants (#59).
    pub(super) fn file_priorities(&self, m: &Model, mf: &Arc<Manifest>) -> HashMap<String, i64> {
        let mut prio = HashMap::new();
        let Some(reqs) = &self.requests else {
            return prio;
        };
        for r in reqs.list() {
            if !r.names(m) {
                continue;
            }
            // Its pieces that resolve go at 0; request_status reports it.
            let Ok(need) = self.resolve_request(&r, m, mf) else {
                continue;
            };
            for path in need.files.keys() {
                let p = prio.entry(path.clone()).or_insert(r.priority);
                if r.priority > *p {
                    *p = r.priority;
                }
            }
        }
        prio
    }

    /// Records that what the node wants changed, and starts a reconcile
    /// pass now rather than at the next tick. A pass already running for a
    /// model read its wants before the change; when it finishes it sees the
    /// change and wakes the loop again, so a request made mid-pass is not
    /// left for a whole interval.
    pub fn kick(&self) {
        self.wants_gen
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.wake();
    }

    /// Starts a reconcile pass now, without recording a change, so passes
    /// waking the loop do not wake each other without end.
    pub(super) fn wake(&self) {
        self.kick.notify_one();
    }

    /// Wakes everything waiting for a status change.
    pub(super) fn notify(&self) {
        self.change.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Creates or replaces a named local request under `pin_mu`.
    pub fn put_request(&self, mut r: Request) -> Result<RequestStatus, request::Error> {
        let Some(reqs) = &self.requests else {
            return Err(request::Error::Other(
                "this node takes no requests".to_string(),
            ));
        };
        // Under pin_mu, so an eviction under way either sees this request's
        // pins or is over before the request is acknowledged.
        let (saved, changed) = {
            let _pin = lock(&self.pin_mu);
            let same = reqs
                .get(&r.name)
                .is_some_and(|old| old.pieces == r.pieces && old.priority == r.priority);
            if !same {
                request::resolve(&self.catalog(), &mut r)?;
            }
            (reqs.put(r)?, !same)
        };
        let status = self.request_status_of(saved);
        if changed || status.state != STATE_READY {
            self.kick();
            self.notify();
        }
        Ok(status)
    }

    /// Returns the status of a named local request, if present.
    pub fn request_status(&self, name: &str) -> Option<RequestStatus> {
        let r = self.requests.as_ref()?.get(name)?;
        Some(self.request_status_of(r))
    }

    /// Waits until `name` becomes ready or invalid, or `cancel` ends, returning
    /// its latest status. While actively waiting, refreshes the request's TTL
    /// lease so long downloads are not pruned mid-transfer.
    pub async fn wait_request(
        &self,
        cancel: &CancellationToken,
        name: &str,
    ) -> Option<RequestStatus> {
        // Segments land without a status change, so this also looks again
        // every WAIT_POLL.
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + WAIT_POLL, WAIT_POLL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let mut ch = self.change.subscribe();
            let st = self.wait_poll_blocking(name).await;
            match &st {
                None => return None,
                Some(s) if s.state == STATE_READY || s.state == STATE_INVALID => return st,
                _ => {}
            }
            tokio::select! {
                _ = ch.changed() => {}
                _ = tick.tick() => {}
                _ = cancel.cancelled() => return self.request_status_blocking(name).await, // as it is now, not as it was
            }
        }
    }

    /// Touches any active lease on `name` and reads its latest status off the
    /// async threads.
    async fn wait_poll_blocking(&self, name: &str) -> Option<RequestStatus> {
        let (d, name) = (self.arc(), name.to_string());
        blocking(move || {
            if let Some(reqs) = &d.requests {
                reqs.touch(&name);
            }
            d.request_status(&name)
        })
        .await
        .ok()
        .flatten()
    }

    /// request_status, off the async threads: it reads the manifest and
    /// counts what is held.
    async fn request_status_blocking(&self, name: &str) -> Option<RequestStatus> {
        let (d, name) = (self.arc(), name.to_string());
        blocking(move || d.request_status(&name))
            .await
            .ok()
            .flatten()
    }

    /// Removes expired leased requests. Caller must hold `pin_mu`.
    pub(super) fn prune_expired_requests_locked(&self) -> usize {
        let Some(reqs) = &self.requests else {
            return 0;
        };
        let now = OffsetDateTime::now_utc();
        let pruned = reqs.prune(|r| r.expired_at(now));
        if !pruned.is_empty() {
            let mut needs = lock(&self.needs);
            for (name, model, revision) in &pruned {
                needs.remove(name);
                logf!(
                    "model-loader: pruned expired request {} ({}@{})",
                    name,
                    model,
                    revision
                );
            }
        }
        pruned.len()
    }

    /// Prunes expired local requests under `pin_mu`.
    pub fn prune_expired_requests(&self) -> usize {
        let n = {
            let _pin = lock(&self.pin_mu);
            self.prune_expired_requests_locked()
        };
        if n > 0 {
            self.notify();
        }
        n
    }

    /// Deletes a named local request and evicts its cached resolved need.
    pub fn delete_request(&self, name: &str) -> Result<bool, request::Error> {
        let Some(reqs) = &self.requests else {
            return Ok(false);
        };
        let res = {
            let _pin = lock(&self.pin_mu);
            reqs.delete(name)
        };
        if res == Ok(true) {
            lock(&self.needs).remove(name);
            self.kick();
            self.notify();
        }
        res
    }

    /// Lists every catalog entry in catalog order.
    pub fn catalog_models(&self) -> Vec<CatalogModel> {
        self.catalog()
            .models
            .iter()
            .map(|m| CatalogModel {
                name: m.name.clone(),
                revision: m.revision.clone(),
                source: CatalogSource {
                    kind: m.source.api_kind().to_string(),
                    repo: m.source.repo.clone(),
                    url: m.source.url.clone(),
                    magnet: m.source.magnet.clone(),
                },
            })
            .collect()
    }

    /// Returns the status of every active local request.
    pub fn list_requests(&self) -> Vec<RequestStatus> {
        let Some(reqs) = &self.requests else {
            return Vec::new();
        };
        reqs.list()
            .into_iter()
            .map(|r| self.request_status_of(r))
            .collect()
    }

    /// How much of r this node holds, from the revision's manifest and
    /// state.
    pub(super) fn request_status_of(&self, r: Request) -> RequestStatus {
        let (model, revision, name) = (r.model.clone(), r.revision.clone(), r.name.clone());
        let mut st = RequestStatus::new(r);
        st.state = STATE_PENDING.to_string();
        st.dir = self
            .store
            .model_dir(&model, &revision)
            .to_string_lossy()
            .into_owned();
        if let Some(ms) = lock(&self.mu).statuses.get(&want::key(&model, &revision)) {
            st.error = ms.error.clone();
        }
        let Ok(mf) = self.store.load_manifest(&model, &revision) else {
            if self.is_wan_eligible()
                && !self.p2p.is_enabled()
                && self
                    .catalog_model(&model, &revision)
                    .is_some_and(|cm| cm.source.is_p2p_only())
            {
                st.state = STATE_INVALID.to_string();
                st.error = crate::p2p::p2p_disabled_error(&model, &revision);
            }
            return st; // no manifest yet
        };
        let mf = Arc::new(mf);
        let m = self
            .catalog()
            .models
            .iter()
            .rev()
            .find(|cm| cm.name == model && cm.revision == revision)
            .cloned()
            .unwrap_or_default();
        let need = match self.resolve_request(&st.request, &m, &mf) {
            Ok(n) => n,
            Err(e) => {
                st.state = STATE_INVALID.to_string();
                st.error = e.to_string();
                return st;
            }
        };
        let rs = match self.rev_state(&mf) {
            Ok(rs) => rs,
            Err(e) => {
                st.error = crate::catalog::gofmt::os_error(&e);
                return st;
            }
        };
        let (total, done, ready) = self.count_request(&name, &mf, &need, &rs);
        st.bytes_total = total;
        st.bytes_done = done;
        st.state = STATE_DOWNLOADING.to_string();
        if ready {
            st.state = STATE_READY.to_string();
            st.error.clear();
        }
        st
    }

    /// Resolves r against mf, reusing the last answer for the same request
    /// version and manifest.
    pub(super) fn resolve_request(
        &self,
        r: &Request,
        m: &Model,
        mf: &Arc<Manifest>,
    ) -> Result<Arc<Need>, want::Error> {
        if let Some(c) = lock(&self.needs).get(&r.name)
            && c.updated == r.updated
            && same_manifest(&c.mf, mf)
        {
            return c.need.clone();
        }
        let need = want::resolve(
            mf,
            &Want {
                model: m.clone(),
                pieces: vec![r.pieces.clone()],
                ..Want::default()
            },
        )
        .map(Arc::new);
        lock(&self.needs).insert(
            r.name.clone(),
            ResolvedNeed {
                updated: r.updated,
                mf: mf.clone(),
                need: need.clone(),
                rs: None,
                generation: 0,
                total: 0,
                done: 0,
                ready: false,
                has_counted: false,
            },
        );
        need
    }

    /// How much of need rs holds and whether all of it is ready, reusing the
    /// last count while rs has not changed: over a release's segments a
    /// count takes tens of ms, and a waiting consumer asks four times a
    /// second.
    fn count_request(
        &self,
        name: &str,
        mf: &Manifest,
        need: &Arc<Need>,
        rs: &Arc<RevisionState>,
    ) -> (i64, i64, bool) {
        let generation = rs.generation();
        let same = |c: &ResolvedNeed| c.need.as_ref().is_ok_and(|n| Arc::ptr_eq(n, need));
        if let Some(c) = lock(&self.needs).get(name)
            && same(c)
            && c.has_counted
            && c.rs.as_ref().is_some_and(|r| Arc::ptr_eq(r, rs))
            && c.generation == generation
        {
            return (c.total, c.done, c.ready);
        }
        let total = need.bytes(mf);
        let done = need.bytes_done(mf, rs);
        let ready = need.satisfied(mf, rs) && !checks_pending(mf, need, rs);
        if let Some(c) = lock(&self.needs).get_mut(name)
            && same(c)
        {
            c.rs = Some(rs.clone());
            c.generation = generation;
            c.total = total;
            c.done = done;
            c.ready = ready;
            c.has_counted = true;
        }
        (total, done, ready)
    }
}

/// Whether a and b describe the same files.
fn same_manifest(a: &Arc<Manifest>, b: &Arc<Manifest>) -> bool {
    if Arc::ptr_eq(a, b) {
        return true;
    }
    if a.model != b.model
        || a.revision != b.revision
        || a.commit != b.commit
        || a.files.len() != b.files.len()
    {
        return false;
    }
    a.files.iter().zip(&b.files).all(|(x, y)| {
        x.path == y.path
            && x.size == y.size
            && x.sha256 == y.sha256
            && x.segment_size == y.segment_size
            && x.segment_sha256.len() == y.segment_sha256.len()
    })
}

/// Whether a consumer checksum in need has not yet matched the bytes held.
fn checks_pending(m: &Manifest, need: &Need, rs: &RevisionState) -> bool {
    m.files.iter().any(|fm| {
        need.files
            .get(&fm.path)
            .is_some_and(|fneed| !transfer::pending_checks(fm, rs, &fneed.checks).is_empty())
    })
}

/// Resolves w against m piece by piece, leaving out any piece that does not
/// resolve (a range past the end of its file, say), so one bad request does
/// not stop the node fetching every other piece of the model, or the whole
/// model when w is whole. With a need, the error (if any) is of kind
/// SomePieces and says why each piece left out failed.
pub(super) fn resolve_each(m: &Manifest, w: &Want) -> (Option<Need>, Option<Error>) {
    if let Ok(need) = want::resolve(m, w) {
        return (Some(need), None);
    }
    let mut ok: Vec<Pieces> = Vec::new();
    let mut errs = Vec::new();
    for p in &w.pieces {
        let one = Want {
            model: w.model.clone(),
            pieces: vec![p.clone()],
            ..Want::default()
        };
        match want::resolve(m, &one) {
            Err(e) => errs.push(e),
            Ok(_) => ok.push(p.clone()),
        }
    }
    let w = Want {
        pieces: ok,
        ..w.clone()
    };
    match want::resolve(m, &w) {
        Err(e) => (None, Some(e.into())),
        Ok(need) => {
            for e in &errs {
                logf!(
                    "model-loader: {}@{}: ignoring a piece: {}",
                    m.model,
                    m.revision,
                    e
                );
            }
            let joined = errs
                .iter()
                .map(|e| e.0.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            (
                Some(need),
                Some(Error::new(
                    ErrorKind::SomePieces,
                    format!("{ERR_SOME_PIECES}: {joined}"),
                )),
            )
        }
    }
}

impl server::Requests for Daemon {
    fn put_request(&self, r: Request) -> Result<RequestStatus, request::Error> {
        Daemon::put_request(self, r)
    }

    fn request_status(&self, name: &str) -> Option<RequestStatus> {
        Daemon::request_status(self, name)
    }

    fn wait_request<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        name: &'a str,
    ) -> BoxFuture<'a, Option<RequestStatus>> {
        Box::pin(Daemon::wait_request(self, cancel, name))
    }

    fn delete_request(&self, name: &str) -> Result<bool, request::Error> {
        Daemon::delete_request(self, name)
    }

    fn list_requests(&self) -> Vec<RequestStatus> {
        Daemon::list_requests(self)
    }

    fn catalog_models(&self) -> Vec<CatalogModel> {
        Daemon::catalog_models(self)
    }
}
