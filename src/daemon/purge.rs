//! Explicit removal of revisions the selection's `[[remove]]` entries name,
//! and the held-revision inventory `/status` reports.
//!
//! A removal deletes everything the store holds for one exact `model@revision`,
//! including orphans no catalog entry names. It never runs while the selection
//! or a consumer request still wants the revision, or while a reconcile pass,
//! a fetch, or a reader uses it.

use std::sync::Arc;

use super::reserve::{InUse, RECONCILE_USE, ReclaimGuard, revision_block_reason_locked, use_key};
use super::{Daemon, blocking, lock};
use crate::catalog::Removal;
use crate::catalog::gofmt::os_error;
use crate::logf;
use crate::server::{
    BLOCK_PINNED, BLOCK_RECONCILING, BLOCK_REQUESTED, HeldStatus, REMOVAL_BLOCKED, REMOVAL_ERROR,
    REMOVAL_REMOVED, RemovalStatus, STATE_PARTIAL, STATE_READY,
};
use crate::store::RevisionRef;
use crate::want;

impl Daemon {
    /// Acts on every `[[remove]]` entry of the selection and publishes how
    /// each stands. `disk_mu` is held.
    pub(super) async fn purge_pass(&self) {
        let sel = self.selection();
        let d = self.arc();
        let Ok(out) = blocking(move || {
            sel.remove
                .iter()
                .map(|r| {
                    let (state, reason) = d.purge_one(r);
                    RemovalStatus {
                        id: r.id.clone(),
                        model: r.model.clone(),
                        revision: r.revision.clone(),
                        state: state.to_string(),
                        reason: reason.to_string(),
                    }
                })
                .collect::<Vec<_>>()
        })
        .await
        else {
            return;
        };
        let mut g = lock(&self.mu);
        if g.removals != out {
            g.removals = out;
            drop(g);
            self.notify();
        }
    }

    /// Deletes one revision unless something wants or uses it. Blocking.
    /// Returns `(state, reason)`.
    fn purge_one(&self, r: &Removal) -> (&'static str, &'static str) {
        let key = want::key(&r.model, &r.revision);
        let _purging = {
            // `pin_mu` orders this check against selection reloads and request
            // changes; the revision key in `reclaiming` then keeps new fetches
            // and writers out while the files go.
            let _pin = lock(&self.pin_mu);
            let sel = self.selection();
            let catalog = self.catalog();
            self.prune_expired_requests_locked();
            // If the catalog no longer names this revision and the operator's
            // own selection does not pin it, any leftover non-leased local
            // request for it is orphaned and must not block explicit removal.
            let in_catalog = catalog
                .models
                .iter()
                .any(|m| m.name == r.model && m.revision == r.revision);
            let pinned_by_sel = self.selection_names_exactly(&catalog, &sel, &r.model, &r.revision);
            if !in_catalog
                && !pinned_by_sel
                && let Some(reqs) = &self.requests
            {
                let pruned = reqs.prune(|req| {
                    req.ttl_seconds == 0
                        && req.model == r.model
                        && (req.revision == r.revision || req.revision.is_empty())
                });
                if !pruned.is_empty() {
                    let mut needs = lock(&self.needs);
                    for (name, model, revision) in &pruned {
                        needs.remove(name);
                        logf!(
                            "model-loader: pruned orphaned request {} for removed {}@{}",
                            name,
                            model,
                            revision
                        );
                    }
                }
            }
            if pinned_by_sel {
                return (REMOVAL_BLOCKED, BLOCK_PINNED);
            }
            if self.selected_exactly(&r.model, &r.revision) {
                return (REMOVAL_BLOCKED, BLOCK_REQUESTED);
            }
            let mut s = lock(&self.serving.state);
            let rr = RevisionRef::new(&r.model, &r.revision);
            if let Some(reason) = revision_block_reason_locked(&s.counts, &rr) {
                return (REMOVAL_BLOCKED, reason);
            }
            if !s.reclaiming.insert(key.clone()) {
                return (REMOVAL_BLOCKED, BLOCK_RECONCILING);
            }
            ReclaimGuard::new(self.serving.clone(), key.clone())
        };
        if let Some(rs) = lock(&self.states).get(&key) {
            rs.close();
        }
        let load = lock(&self.state_load_mu);
        let res = self.store.purge_revision(&r.model, &r.revision);
        lock(&self.states).remove(&key);
        drop(load);
        {
            let mut g = lock(&self.mu);
            g.verified.remove(&key);
            g.reused.remove(&key);
            g.statuses.remove(&key);
        }
        match res {
            Ok(found) => {
                if found {
                    logf!(
                        "model-loader: removed {}@{} on request",
                        r.model,
                        r.revision
                    );
                }
                (REMOVAL_REMOVED, "")
            }
            Err(e) => {
                logf!(
                    "model-loader: remove {}@{}: {}",
                    r.model,
                    r.revision,
                    os_error(&e)
                );
                (REMOVAL_ERROR, "")
            }
        }
    }

    /// Whether `sel` alone (without local consumer requests) selects `model@revision`.
    fn selection_names_exactly(
        &self,
        catalog: &crate::catalog::Catalog,
        sel: &crate::catalog::Selection,
        model: &str,
        revision: &str,
    ) -> bool {
        let (wants, _) = want::from_selection(catalog, sel);
        wants
            .iter()
            .any(|w| w.model.name == model && w.model.revision == revision)
            // A partial entry naming a model the catalog lacks still pins it.
            || sel.partial.iter().any(|p| {
                p.model == model
                    && (p.revision == revision
                        || (p.revision.is_empty()
                            && !catalog.models.iter().any(|m| m.name == model)))
            })
    }

    /// Whether the selection or a consumer request wants exactly
    /// `model@revision`.
    pub(super) fn selected_exactly(&self, model: &str, revision: &str) -> bool {
        let sel = self.selection();
        let (sel, _) = self.with_requests(&sel);
        let catalog = self.catalog();
        self.selection_names_exactly(&catalog, &sel, model, revision)
    }

    /// Marks a reconcile pass of `model@revision` as running, or returns
    /// `None` while the revision is being removed.
    pub(super) fn begin_reconcile(&self, model: &str, revision: &str) -> Option<InUse> {
        let mut s = lock(&self.serving.state);
        if s.reclaiming.contains(&want::key(model, revision)) {
            return None;
        }
        let k = use_key(model, revision, "", RECONCILE_USE);
        *s.counts.entry(k.clone()).or_insert(0) += 1;
        Some(InUse {
            serving: self.serving.clone(),
            keys: vec![k],
        })
    }

    /// Lists every revision the store holds for `/status`. `disk_mu` is held.
    pub(super) async fn held_pass(&self) {
        let d = self.arc();
        let Ok(held) = blocking(move || d.held_revisions()).await else {
            return;
        };
        let mut g = lock(&self.mu);
        if g.held != held {
            g.held = held;
            drop(g);
            self.notify();
        }
    }

    fn held_revisions(&self) -> Vec<HeldStatus> {
        let refs = match self.store.revisions() {
            Ok(r) => r,
            Err(e) => {
                logf!("model-loader: list held revisions: {}", os_error(&e));
                return Vec::new();
            }
        };
        let mut out: Vec<HeldStatus> = refs
            .into_iter()
            .map(|r| {
                let mut h = HeldStatus {
                    model: r.model.clone(),
                    revision: r.revision.clone(),
                    state: STATE_PARTIAL.to_string(),
                    ..HeldStatus::default()
                };
                if let Ok(mf) = self
                    .store
                    .load_manifest(&r.model, &r.revision)
                    .map(Arc::new)
                    && let Ok(rs) = self.rev_state(&mf)
                {
                    h.bytes = rs.bytes_done(&mf);
                    if rs.complete() {
                        h.state = STATE_READY.to_string();
                    }
                }
                h
            })
            .collect();
        out.sort_by(|a, b| (&a.model, &a.revision).cmp(&(&b.model, &b.revision)));
        out
    }
}
