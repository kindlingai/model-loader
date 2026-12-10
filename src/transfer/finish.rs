//! Run I/O, whole-file verification, and consumer range checksums.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::io::AsyncReadExt;

use super::stats::{SegmentHasher, Stats, add_since};
use super::whole::{WholeRun, take_whole};
use super::{Ctx, Error, ErrorKind, blocking, lock};
use crate::catalog::gofmt::{os_error, path_error};
use crate::source::Body;
use crate::store::{
    ERR_CHECK_FAILED, FileManifest, FileState, RangeCheck, RevisionState, Store, TRUST_MANIFEST,
    TRUST_REQUESTER, check_range, verify_whole_file_from,
};
use crate::xxh64;

/// Ends a whole-hash run off the async threads: it may hash runs kept
/// ahead of it.
pub(super) async fn end_run(run: Option<WholeRun>, ok: bool) {
    if let Some(run) = run {
        // A lost task drops the run, which ends it as failed.
        let _ = blocking(move || run.done(ok)).await;
    }
}

/// Where a transfer's bytes go: the file at their offset, the run's
/// segment hasher, and the whole-file hash.
pub(super) struct Sink {
    pub(super) file: Arc<File>,
    pub(super) path: Arc<PathBuf>,
    pub(super) off: u64,
    pub(super) seg: SegmentHasher,
    pub(super) run: Option<WholeRun>,
    pub(super) stats: Arc<Stats>,
}

impl Sink {
    fn write(&mut self, p: &[u8]) -> Result<(), Error> {
        let t = Instant::now();
        let r = self.file.write_all_at(p, self.off);
        add_since(&self.stats.write, t);
        r.map_err(|e| Error::other(path_error("write", self.path.as_path(), &e)))?;
        self.off += p.len() as u64;
        self.seg.write(p);
        if let Some(run) = &mut self.run {
            run.write(p);
        }
        Ok(())
    }
}

pub(super) struct CopyOut {
    pub(super) copied: i64,
    pub(super) err: Option<Error>,
    pub(super) sink: Option<Sink>,
    pub(super) body: Body,
}

/// The size of the buffers transfers copy through: larger than a 32 KiB
/// buffer so a segment reaches the store in fewer writes.
const COPY_BUF: usize = 1 << 20;

/// Spare copy buffers.
static COPY_BUFS: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

fn get_copy_buf() -> Vec<u8> {
    lock(&COPY_BUFS)
        .pop()
        .unwrap_or_else(|| vec![0u8; COPY_BUF])
}

fn put_copy_buf(b: Vec<u8>) {
    if b.len() == COPY_BUF {
        let mut bufs = lock(&COPY_BUFS);
        if bufs.len() < 64 {
            bufs.push(b);
        }
    }
}

/// Copies at most `length` bytes of `body` into `sink`, a buffer at a time,
/// writing and hashing each off the async threads.
pub(super) async fn copy_run(
    ctx: &Ctx,
    body: Body,
    length: i64,
    sink: Sink,
    stats: &Stats,
) -> CopyOut {
    let mut limited = body.take(length.max(0) as u64);
    let mut buf = get_copy_buf();
    let mut sink = Some(sink);
    let mut copied = 0i64;
    let mut err = None;
    loop {
        let mut filled = 0;
        let mut eof = false;
        let mut rerr = None;
        while filled < buf.len() {
            let t = Instant::now();
            let r = limited.read(&mut buf[filled..]).await;
            add_since(&stats.read, t);
            match r {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(k) => filled += k,
                Err(e) => {
                    rerr = Some(e);
                    break;
                }
            }
        }
        if filled > 0 {
            let Some(mut s) = sink.take() else {
                break;
            };
            let b = std::mem::take(&mut buf);
            match blocking(move || {
                let r = s.write(&b[..filled]);
                (s, b, r)
            })
            .await
            {
                Ok((s, b, r)) => {
                    sink = Some(s);
                    buf = b;
                    if let Err(e) = r {
                        err = Some(e);
                        break;
                    }
                    copied += filled as i64;
                }
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = rerr {
            err = Some(Error::from_read(ctx, &e));
            break;
        }
        if eof {
            break;
        }
    }
    put_copy_buf(buf);
    stats.bytes.fetch_add(copied, Ordering::Relaxed);
    CopyOut {
        copied,
        err,
        sink,
        body: limited.into_inner(),
    }
}

/// Verifies `fm` whole and marks it complete once every segment is held.
/// Bytes hashed in order as they landed are not read back from the store;
/// the rest are. A file with segments still missing is left partial. If the
/// whole file fails its check, every segment not verified against manifest
/// segment hashes is dropped so it is fetched again rather than served. If
/// segments verified against the manifest remain, the file is marked
/// `whole_failed` and nothing of it is served. `f` is the file at
/// `st.file_path(rs.model, rs.revision, fm.path)`. Blocking.
pub fn finish_file(
    st: &Store,
    f: &File,
    fm: &FileManifest,
    rs: &RevisionState,
) -> Result<(), Error> {
    let _unlock = rs.lock_file(&fm.path);
    let fs = rs.file_state(fm);
    if fs.complete
        || fs.segments_done.len() != fm.num_segments()
        || !fs.segments_done.iter().all(|d| *d)
    {
        return Ok(());
    }
    let failed = || {
        Error::other(format!(
            "fetch {}: whole-file verification failed after every segment passed",
            fm.path
        ))
    };
    if fs.whole_failed {
        return Err(failed()); // checked before; the bytes have not changed since.
    }
    let (h, from) = take_whole(&st.file_path(&rs.model, &rs.revision, &fm.path), fm);
    let ok = verify_whole_file_from(f, fm, h, from)
        .map_err(|e| Error::other(format!("fetch {}: verify whole file: {e}", fm.path)))?;
    if !ok {
        for i in 0..fs.segments_done.len() {
            if fs.trust_of(i) != TRUST_MANIFEST || !fm.hashed() {
                rs.drop_segment(fm, i);
            }
        }
        rs.set_whole_failed(fm);
        let _ = st.save_state(rs);
        return Err(failed());
    }
    if !rs.set_complete(fm) {
        return Ok(()); // a segment was dropped meanwhile; it is fetched again.
    }
    st.save_state(rs).map_err(|e| Error::other(e.to_string()))
}

/// Whether `apply_checks` would check `c` now, given `fs`: every segment it
/// covers is held, not every one of those was verified against the
/// manifest, and it has not matched these bytes before.
fn pending(fm: &FileManifest, fs: &FileState, c: &RangeCheck) -> bool {
    if fs.has_checked(c) {
        return false;
    }
    let (first, last) = c.segments(fm);
    let mut manifest = true;
    for i in first..=last {
        let t = fs.trust_of(i);
        if t.is_empty() {
            return false;
        }
        manifest = manifest && t == TRUST_MANIFEST;
    }
    !manifest
}

/// Those of `checks` that [`apply_checks`] would check now.
pub fn pending_checks(
    fm: &FileManifest,
    rs: &RevisionState,
    checks: &[RangeCheck],
) -> Vec<RangeCheck> {
    if checks.is_empty() {
        return Vec::new();
    }
    rs.view(fm, |fs| {
        checks
            .iter()
            .filter(|c| pending(fm, fs, c))
            .copied()
            .collect()
    })
}

/// Checks each of `checks` that is pending against the held bytes. When
/// every segment a check covers was verified against the manifest, the
/// bytes are the origin's and a mismatch is the consumer's mistake, so it
/// is not checked. A range that matches is recorded, and its segments'
/// trust goes up to `TRUST_REQUESTER`. One that does not (or cannot be read,
/// as in a file cut short) drops its segments that were not verified
/// against the manifest so they are fetched again, and returns a
/// [`ErrorKind::CheckFailed`] error naming it. Each check is judged against
/// the state as it is then, so one check's drop is seen by the next. `rs`
/// is not saved. Blocking.
pub fn apply_checks(
    f: &File,
    fm: &FileManifest,
    rs: &RevisionState,
    checks: &[RangeCheck],
) -> Result<(), Error> {
    let _unlock = rs.lock_file(&fm.path);
    let mut errs = Vec::new();
    for c in checks {
        if !rs.view(fm, |fs| pending(fm, fs, c)) {
            continue;
        }
        let (ok, err) = match check_range(f, c) {
            Ok(ok) => (ok, None),
            Err(e) => (false, Some(e)),
        };
        let (first, last) = c.segments(fm);
        let trusts: Vec<&'static str> =
            rs.view(fm, |fs| (first..=last).map(|i| fs.trust_of(i)).collect());
        for (i, t) in (first..=last).zip(trusts) {
            if t == TRUST_MANIFEST {
                continue;
            }
            if ok {
                rs.set_trust(fm, i, TRUST_REQUESTER);
            } else {
                rs.drop_segment(fm, i);
            }
        }
        if ok {
            rs.add_checked(fm, c);
        } else if let Some(e) = err {
            errs.push(Error::new(
                ErrorKind::CheckFailed,
                format!(
                    "range offset {} length {}: {ERR_CHECK_FAILED}: {}",
                    c.offset,
                    c.length,
                    os_error(&e)
                ),
            ));
        } else {
            errs.push(Error::new(
                ErrorKind::CheckFailed,
                format!(
                    "range offset {} length {}: {ERR_CHECK_FAILED}: xxh64 {}",
                    c.offset,
                    c.length,
                    xxh64::format(c.xxh64)
                ),
            ));
        }
    }
    Error::join(errs).map_or(Ok(()), Err)
}

/// The checks that share a byte with `[start, end)`. A source that takes
/// checks fetches every segment they span and checks them before it
/// answers, so a check spanning segments is verified at the root too.
pub(super) fn checks_overlapping(checks: &[RangeCheck], start: i64, end: i64) -> Vec<RangeCheck> {
    checks
        .iter()
        .filter(|c| c.overlaps(start, end))
        .copied()
        .collect()
}
