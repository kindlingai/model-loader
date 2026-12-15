//! Content deduplication: copying whole files already held in another
//! revision with the same size and sha256 instead of refetching.
//!
//! With `Config::dedup`, a node about to fetch a whole file first looks for
//! a file of the same size and sha256 that a revision in its store holds
//! complete, and copies that instead: a root before it downloads the file
//! from the origin, a peer before it fetches it over the LAN. The copy is a
//! file of its own (see `Store::copy_file`), cloned where the filesystem
//! can, so eviction, repair and removal of one revision never touch the
//! other, as they would through a hard link.
//!
//! The copy is not hashed again: its twin was checked whole when it landed,
//! and the sha256 of each segment is carried over from it where it has them
//! at the segment size the new file needs. Otherwise the copy is hashed
//! once.

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use super::pull::claim_key;
use super::{Daemon, Error, ErrorKind, blocking, io_err, lock};
use crate::catalog::Model;
use crate::catalog::gofmt::path_error;
use crate::logf;
use crate::store::{self, FileManifest, Manifest, RevisionRef, RevisionState, TRUST_MANIFEST};
use crate::transfer::Ctx;
use crate::want;

/// A file a revision in the store has, a candidate to copy.
#[derive(Clone)]
pub(super) struct Twin {
    pub(super) mf: Arc<Manifest>,
    pub(super) fi: usize,
}

impl Twin {
    pub(super) fn fm(&self) -> &FileManifest {
        &self.mf.files[self.fi]
    }
}

/// Every file with an origin digest in the store's manifests, by sha256.
pub(super) type Twins = Arc<HashMap<String, Vec<Twin>>>;

/// The text of a twin that is no longer held whole.
const ERR_NOT_HELD: &str = "no longer held whole";

fn not_held() -> Error {
    Error::new(ErrorKind::NotHeld, ERR_NOT_HELD)
}

impl Daemon {
    /// Indexes by sha256 every file with an origin digest in the store's
    /// manifests. Whether one is still held whole is checked when it is
    /// used.
    pub(super) fn twins(&self) -> Twins {
        let mut out: HashMap<String, Vec<Twin>> = HashMap::new();
        let refs = match self.store.revisions() {
            Ok(r) => r,
            Err(e) => {
                logf!(
                    "model-loader: dedup: {}",
                    crate::catalog::gofmt::os_error(&e)
                );
                return Arc::new(out);
            }
        };
        for r in refs {
            let Ok(mf) = self.store.load_manifest(&r.model, &r.revision) else {
                continue; // a revision with no manifest
            };
            let mf = Arc::new(mf);
            for (fi, fm) in mf.files.iter().enumerate() {
                if !fm.sha256.is_empty() && fm.size > 0 {
                    out.entry(fm.sha256.clone())
                        .or_default()
                        .push(Twin { mf: mf.clone(), fi });
                }
            }
        }
        Arc::new(out)
    }

    /// Copies into fm's place in m's revision a twin held whole with fm's
    /// size and sha256, if there is one, and returns the sha256 of each of
    /// fm's segments: an empty list for a file of small segments, whose side
    /// file it writes instead. `None` when no twin could be copied; the
    /// caller fetches the file as before. Blocking.
    pub(super) fn reuse(
        &self,
        ctx: &Ctx,
        m: &Model,
        fm: &FileManifest,
        twins: &HashMap<String, Vec<Twin>>,
        progress: &mut dyn FnMut(i64),
    ) -> Option<Vec<String>> {
        let list = twins.get(&fm.sha256)?;
        // Prefer twins from revisions scheduled for removal so we can rename
        // them in place instead of copying bytes.
        let sel = self.selection();
        let mut ordered: Vec<&Twin> = list.iter().collect();
        if !sel.remove.is_empty() && ordered.len() > 1 {
            ordered.sort_by_key(|t| {
                !sel.remove
                    .iter()
                    .any(|r| r.model == t.mf.model && r.revision == t.mf.revision)
            });
        }
        for t in ordered {
            let tfm = t.fm();
            if tfm.size != fm.size
                || (t.mf.model == m.name && t.mf.revision == m.revision && tfm.path == fm.path)
            {
                continue;
            }
            // The cheap re-check: segment hashes of the same size agree too.
            if fm.hashed()
                && tfm.hashed()
                && fm.segment_size == tfm.segment_size
                && fm.segment_sha256 != tfm.segment_sha256
            {
                continue;
            }
            match self.reuse_from(ctx, m, fm, t, progress) {
                Err(e) => {
                    if ctx.err().is_some() {
                        return None;
                    }
                    if !e.is(ErrorKind::NotHeld) {
                        logf!(
                            "model-loader: dedup {}@{} {} from {}@{}: {}",
                            m.name,
                            m.revision,
                            fm.path,
                            t.mf.model,
                            t.mf.revision,
                            e
                        );
                    }
                }
                Ok((sums, moved)) => {
                    let verb = if moved { "moved" } else { "copied" };
                    logf!(
                        "model-loader: {}@{} {}: {} {} bytes from {}@{} {} instead of fetching",
                        m.name,
                        m.revision,
                        fm.path,
                        verb,
                        fm.size,
                        t.mf.model,
                        t.mf.revision,
                        tfm.path
                    );
                    return Some(sums);
                }
            }
        }
        None
    }

    fn reuse_from(
        &self,
        ctx: &Ctx,
        m: &Model,
        fm: &FileManifest,
        t: &Twin,
        progress: &mut dyn FnMut(i64),
    ) -> Result<(Vec<String>, bool), Error> {
        let tfm = t.fm();
        let from = RevisionRef::new(t.mf.model.clone(), t.mf.revision.clone());
        // When the twin's revision is queued for [[remove]] and nothing else
        // selects or reads this file, move it directly via rename(2) instead of
        // copying bytes.
        let move_claim = {
            let _pin = lock(&self.pin_mu);
            let removing = self
                .selection()
                .remove
                .iter()
                .any(|r| r.model == t.mf.model && r.revision == t.mf.revision);
            if removing && !self.selected_exactly(&t.mf.model, &t.mf.revision) {
                self.try_take_for_move(&t.mf.model, &t.mf.revision, tfm)
            } else {
                None
            }
        };
        if let Some((reclaim, _dedup)) = move_claim {
            if !self.store.has_manifest(&t.mf.model, &t.mf.revision) {
                return Err(not_held());
            }
            let rs = self.rev_state(&t.mf).map_err(|e| io_err(&e))?;
            let (whole, _) = rs.whole(tfm);
            if !whole {
                return Err(not_held());
            }
            match self
                .store
                .move_file(&m.name, &m.revision, fm, &from, &tfm.path)
            {
                Ok(()) => {
                    let sums = self.reused_sums(m, fm, t, &rs)?;
                    rs.evict_segments(tfm, &[[0, tfm.num_segments()]]);
                    let _ = self.store.save_state(&rs);
                    progress(fm.size);
                    return Ok((sums, true));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(not_held());
                }
                Err(_) => {
                    // Cross-device rename or platform restriction: fall back to copy.
                    drop(reclaim);
                }
            }
        }
        // Marked as being read for dedup, so eviction and retiring leave the
        // twin alone; checked whole only after, so one evicted just before is
        // seen.
        let _dedup = self.dedup_blocking(&t.mf.model, &t.mf.revision, tfm);
        // Retired since twins read it: rev_state would cache an empty state
        // for it, which a later download of the same revision would use.
        if !self.store.has_manifest(&t.mf.model, &t.mf.revision) {
            return Err(not_held());
        }
        let rs = self.rev_state(&t.mf).map_err(|e| io_err(&e))?;
        let (whole, lost) = rs.whole(tfm);
        if !whole {
            return Err(not_held());
        }
        self.store
            .copy_file(
                &ctx.cancel,
                &m.name,
                &m.revision,
                fm,
                &from,
                &tfm.path,
                progress,
            )
            .map_err(|e| io_err(&e))?;
        let sums = self.reused_sums(m, fm, t, &rs)?;
        // A re-verify may have found part of the twin bad while it was
        // copied, and it may have been fetched again since: the copy read it
        // as it was.
        let (whole, now) = rs.whole(tfm);
        if !whole || now != lost {
            return Err(not_held());
        }
        Ok((sums, false))
    }

    /// The sha256 of each of fm's segments, the copy of t having just been
    /// made: fm's own, if its manifest entry has them; for a file of small
    /// segments none, its side file written; else t's, if it has them at
    /// fm's segment size. Failing those it hashes the copy.
    fn reused_sums(
        &self,
        m: &Model,
        fm: &FileManifest,
        t: &Twin,
        rs: &RevisionState,
    ) -> Result<Vec<String>, Error> {
        let tfm = t.fm();
        if fm.hashed() {
            return Ok(fm.segment_sha256.clone());
        }
        if fm.small() {
            let from = RevisionRef::new(t.mf.model.clone(), t.mf.revision.clone());
            if tfm.small()
                && tfm.segment_size == fm.segment_size
                && self
                    .store
                    .copy_segment_hashes(&m.name, &m.revision, fm, &from, &tfm.path)
                    .is_ok()
            {
                return Ok(Vec::new());
            }
            self.hash_small_file(m, fm)?;
            return Ok(Vec::new());
        }
        if tfm.segment_size == fm.segment_size && !tfm.small() {
            let sums: Option<Vec<String>> = rs.view(tfm, |fs| {
                (0..fm.num_segments())
                    .map(|i| {
                        let s = self
                            .store
                            .segment_hash_of(&t.mf.model, &t.mf.revision, tfm, fs, i);
                        (!s.is_empty()).then_some(s)
                    })
                    .collect()
            });
            if let Some(sums) = sums {
                return Ok(sums);
            }
        }
        let path = self.store.file_path(&m.name, &m.revision, &fm.path);
        let f = File::open(&path).map_err(|e| Error::other(path_error("open", &path, &e)))?;
        let (sums, whole) =
            store::hash_file(&f, fm.size, fm.segment_size, &mut |_| {}).map_err(|e| io_err(&e))?;
        if whole != fm.sha256 {
            return Err(Error::other(format!(
                "the copy's sha256 is {whole}, not {}",
                fm.sha256
            )));
        }
        Ok(sums)
    }

    /// reuse for file fi of a revision this node has the manifest of and
    /// holds none of: once copied, every segment of it is marked held and
    /// the file complete, and rs saved. A file it holds part of fetches the
    /// rest: the copy writes the whole file, so one that failed would leave
    /// segments marked held with the twin's bytes in them. Every segment is
    /// claimed as a root's pull claims those it fetches (see
    /// claim_segments), so a peer's pull into the file waits for the copy
    /// rather than writes under it; one already pulling part of it leaves
    /// the file to be fetched.
    pub(super) async fn reuse_held(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Arc<Manifest>,
        fi: usize,
        rs: &Arc<RevisionState>,
        twins: Twins,
    ) -> Result<bool, Error> {
        let (d, ctx, m, mf, rs) = (self.arc(), ctx.clone(), m.clone(), mf.clone(), rs.clone());
        blocking(move || d.reuse_held_blocking(&ctx, &m, &mf.files[fi], &rs, &twins)).await?
    }

    fn reuse_held_blocking(
        &self,
        ctx: &Ctx,
        m: &Model,
        fm: &FileManifest,
        rs: &RevisionState,
        twins: &HashMap<String, Vec<Twin>>,
    ) -> Result<bool, Error> {
        let file = claim_key(m, fm);
        let (mine, theirs) = self.claim_segments(&file, fm, rs, &vec![true; fm.num_segments()]);
        struct Release<'a>(&'a Daemon, &'a str, Option<Vec<bool>>);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                if let Some(mine) = &self.2 {
                    self.0.release_segments(self.1, mine);
                }
            }
        }
        let held = mine.as_ref().is_none_or(|mine| mine.contains(&false));
        let _release = Release(self, &file, mine);
        if !theirs.is_empty() || held {
            return Ok(false); // held or being pulled, in part
        }
        let Some(sums) = self.reuse(ctx, m, fm, twins, &mut |_| {}) else {
            return Ok(false);
        };
        for i in 0..fm.num_segments() {
            let sum = sums.get(i).map_or("", String::as_str);
            rs.mark_segment(fm, i, sum, TRUST_MANIFEST);
        }
        if !rs.set_complete(fm) {
            return Ok(false); // a segment was dropped meanwhile: fetch it.
        }
        self.store.save_state(rs).map_err(|e| io_err(&e))?;
        *lock(&self.mu)
            .reused
            .entry(want::key(&m.name, &m.revision))
            .or_insert(0) += fm.size;
        Ok(true)
    }

    /// Writes the sha256 of every segment of fm, a file of small segments
    /// held whole, to its side file, a chunk at a time.
    fn hash_small_file(&self, m: &Model, fm: &FileManifest) -> Result<(), Error> {
        let path = self.store.file_path(&m.name, &m.revision, &fm.path);
        let f = File::open(&path).map_err(|e| Error::other(path_error("open", &path, &e)))?;
        for c in 0..fm.num_chunks() {
            let (first, end) = fm.chunk_bounds(c);
            let sums = store::hash_segments(&f, fm, first, end - first).map_err(|e| io_err(&e))?;
            self.store
                .write_segment_hashes(&m.name, &m.revision, fm, first, &sums)
                .map_err(|e| io_err(&e))?;
        }
        Ok(())
    }
}
