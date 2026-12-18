//! Store-aware `BlockStorage` backing peer-to-peer sessions.
//!
//! - Hybrid `.pad/` alignment files are served as virtual zeros and never hit disk.
//! - Unverified incoming blocks are written to an isolated staging directory
//!   under `<store>/p2p/<model>/<revision>/stage/` so unverified peer bytes can
//!   never overwrite canonical `<store>/models/` files or race with `/blob` serving.
//! - Reads check canonical `<store>/models/` first (when bytes are held or when
//!   seeding/rechecking), falling back to the staging file during downloads.

#[cfg(feature = "p2p")]
use std::collections::{HashMap, VecDeque};
#[cfg(feature = "p2p")]
use std::fs::{File, OpenOptions};
#[cfg(feature = "p2p")]
use std::io::{self, Read, Seek, SeekFrom, Write};
#[cfg(feature = "p2p")]
use std::path::{Path, PathBuf};
#[cfg(feature = "p2p")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "p2p")]
use std::sync::{Arc, Mutex};

#[cfg(feature = "p2p")]
use bittorrent_rs::{BitTorrentError, BlockReader, BlockWriter, FileDetails};

#[cfg(feature = "p2p")]
use super::manifest::{is_multi_file, is_pad_path, relative_file_path};
#[cfg(feature = "p2p")]
use crate::store::{Manifest, RevisionState, Store};

#[cfg(feature = "p2p")]
const MAX_OPEN_HANDLES: usize = 32;

/// One file in the linear global offset space of a peer-to-peer revision.
#[cfg(feature = "p2p")]
#[derive(Debug, Clone)]
pub(crate) struct MappedFile {
    /// Index into `TorrentContext::files_to_download`.
    pub(crate) index: usize,
    /// Manifest-relative path, or `None` for `.pad/` alignment files.
    pub(crate) rel_path: Option<String>,
    /// Global byte offset where this file begins.
    pub(crate) offset: u64,
    /// File length in bytes.
    pub(crate) length: u64,
    /// Canonical store path (`<store>/models/<model>/<revision>/<rel_path>`).
    pub(crate) store_path: Option<PathBuf>,
    /// Isolated staging path (`<store>/p2p/<model>/<revision>/stage/<rel_path>`).
    pub(crate) stage_path: Option<PathBuf>,
}

#[cfg(feature = "p2p")]
struct CachedHandle {
    file: File,
    writable: bool,
}

#[cfg(feature = "p2p")]
#[derive(Default)]
struct HandleCache {
    entries: HashMap<PathBuf, CachedHandle>,
    lru: VecDeque<PathBuf>,
}

#[cfg(feature = "p2p")]
impl HandleCache {
    fn touch(&mut self, path: &Path) {
        if let Some(pos) = self.lru.iter().position(|p| p == path) {
            self.lru.remove(pos);
        }
        self.lru.push_back(path.to_path_buf());
    }

    fn get_or_open(&mut self, path: &Path, write: bool) -> io::Result<&mut File> {
        let need_open = !matches!(self.entries.get(path), Some(h) if !write || h.writable);
        if need_open {
            if let Ok(md) = std::fs::symlink_metadata(path)
                && md.file_type().is_symlink()
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing to open symlink {}", path.display()),
                ));
            }
            if !self.entries.contains_key(path)
                && self.entries.len() >= MAX_OPEN_HANDLES
                && let Some(oldest) = self.lru.pop_front()
            {
                self.entries.remove(&oldest);
            }
            let file = if write {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(path)?
            } else {
                File::open(path)?
            };
            self.entries.insert(
                path.to_path_buf(),
                CachedHandle {
                    file,
                    writable: write,
                },
            );
        }
        self.touch(path);
        self.entries
            .get_mut(path)
            .map(|h| &mut h.file)
            .ok_or_else(|| io::Error::other("handle cache entry missing"))
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.lru.clear();
    }

    fn flush_all(&mut self) -> io::Result<()> {
        for h in self.entries.values_mut() {
            if h.writable {
                h.file.flush()?;
            }
        }
        Ok(())
    }
}

/// Maps peer-to-peer global piece offsets onto `model-loader`'s store and
/// isolated staging directory.
#[cfg(feature = "p2p")]
pub(crate) struct StoreBlockStorage {
    files: Vec<MappedFile>,
    ends: Vec<u64>,
    by_rel_path: HashMap<String, usize>,
    total_capacity: u64,
    stage_dir: PathBuf,
    store_only: AtomicBool,
    manifest: Mutex<Option<Arc<Manifest>>>,
    state: Mutex<Option<Arc<RevisionState>>>,
    handles: Mutex<HandleCache>,
}

#[cfg(feature = "p2p")]
impl std::fmt::Debug for StoreBlockStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreBlockStorage")
            .field("files", &self.files.len())
            .field("total_capacity", &self.total_capacity)
            .field("store_only", &self.store_only.load(Ordering::Relaxed))
            .finish()
    }
}

#[cfg(feature = "p2p")]
impl StoreBlockStorage {
    /// Constructs mapped storage for `raw_files` belonging to `model@revision`.
    pub(crate) fn new(
        store: &Store,
        model: &str,
        revision: &str,
        root_name: &str,
        raw_files: &[FileDetails],
        stage_dir: PathBuf,
    ) -> Result<Self, String> {
        let multi = is_multi_file(raw_files, root_name);
        let mut files = Vec::with_capacity(raw_files.len());
        let mut ends = Vec::with_capacity(raw_files.len());
        let mut by_rel_path = HashMap::new();
        let mut acc = 0u64;

        for (index, fd) in raw_files.iter().enumerate() {
            let rel = if fd.is_pad_file() {
                None
            } else {
                let r = relative_file_path(fd, root_name, multi);
                if is_pad_path(&r) { None } else { Some(r) }
            };
            let (store_path, stage_path) = match &rel {
                Some(r) => {
                    if !Store::valid_rel_path(r) {
                        return Err(format!("unsafe peer-to-peer file path {r:?}"));
                    }
                    let sp = store.file_path(model, revision, r);
                    if sp.as_os_str().is_empty() {
                        return Err(format!("invalid store path for {r:?}"));
                    }
                    let stg = stage_dir.join(r);
                    by_rel_path.insert(r.clone(), index);
                    (Some(sp), Some(stg))
                }
                None => (None, None),
            };
            let offset = acc;
            acc = acc.saturating_add(fd.length);
            ends.push(acc);
            files.push(MappedFile {
                index,
                rel_path: rel,
                offset,
                length: fd.length,
                store_path,
                stage_path,
            });
        }

        Ok(Self {
            files,
            ends,
            by_rel_path,
            total_capacity: acc,
            stage_dir,
            store_only: AtomicBool::new(false),
            manifest: Mutex::new(None),
            state: Mutex::new(None),
            handles: Mutex::new(HandleCache::default()),
        })
    }

    /// Attaches the revision's manifest and state so reads serve held segments
    /// directly from `<store>/models/` whenever available.
    pub(crate) fn attach_state(&self, mf: Arc<Manifest>, rs: Arc<RevisionState>) {
        *self.manifest.lock().unwrap_or_else(|p| p.into_inner()) = Some(mf);
        *self.state.lock().unwrap_or_else(|p| p.into_inner()) = Some(rs);
    }

    /// Switches to reading directly from canonical `<store>/models/` files
    /// (for rechecking and seeding) and deletes the temporary staging directory.
    pub(crate) fn switch_to_store_only(&self) {
        self.store_only.store(true, Ordering::SeqCst);
        self.handles
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.cleanup_stage();
    }

    /// Closes open file handles and removes the temporary staging directory.
    pub(crate) fn cleanup_stage(&self) {
        self.handles
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        if self.stage_dir.exists() {
            let _ = std::fs::remove_dir_all(&self.stage_dir);
        }
    }

    /// Returns the mapped file for a manifest-relative `path`.
    pub(crate) fn file_by_path(&self, path: &str) -> Option<&MappedFile> {
        self.by_rel_path.get(path).map(|&i| &self.files[i])
    }

    /// Reads `[file_offset, file_offset + buf.len())` of a real file from the
    /// canonical store if held, otherwise from staging.
    fn read_file_slice(&self, mf: &MappedFile, file_offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let Some(rel) = mf.rel_path.as_deref() else {
            buf.fill(0);
            return Ok(());
        };
        let store_path = mf.store_path.as_deref();
        let stage_path = mf.stage_path.as_deref();

        let prefer_store = self.store_only.load(Ordering::SeqCst)
            || self.range_held_in_store(rel, file_offset, buf.len());

        let candidates: [Option<&Path>; 2] = if self.store_only.load(Ordering::SeqCst) {
            [store_path, None]
        } else if prefer_store {
            [store_path, stage_path]
        } else {
            [stage_path, store_path]
        };

        let mut last_err = None;
        for cand in candidates.into_iter().flatten() {
            if !cand.exists() {
                continue;
            }
            let mut cache = self.handles.lock().unwrap_or_else(|p| p.into_inner());
            match cache.get_or_open(cand, false) {
                Ok(f) => {
                    if let Err(e) = read_exact_at(f, file_offset, buf) {
                        last_err = Some(e);
                        continue;
                    }
                    return Ok(());
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("peer-to-peer file {rel:?} not yet present on disk"),
            )
        }))
    }

    fn range_held_in_store(&self, rel: &str, offset: u64, len: usize) -> bool {
        if len == 0 {
            return true;
        }
        let mf_guard = self.manifest.lock().unwrap_or_else(|p| p.into_inner());
        let rs_guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let (Some(mf), Some(rs)) = (mf_guard.as_ref(), rs_guard.as_ref()) else {
            return false;
        };
        let Some(fm) = mf.find(rel) else {
            return false;
        };
        let start = offset as i64;
        let end = start.saturating_add(len as i64);
        rs.range_ready(fm, start, end)
    }

    /// Reads an arbitrary byte slice `[offset, offset+len)` of `path` after its
    /// covering pieces have been verified.
    pub(crate) fn read_verified_range(
        &self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        let mf = self.file_by_path(path).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("path {path:?} not in peer-to-peer metadata"),
            )
        })?;
        let mut buf = vec![0u8; len];
        if len > 0 {
            self.read_file_slice(mf, offset, &mut buf)?;
        }
        Ok(buf)
    }
}

#[cfg(feature = "p2p")]
fn read_exact_at(f: &mut File, offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
    f.seek(SeekFrom::Start(offset))?;
    while !buf.is_empty() {
        match f.read(buf) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short read from peer-to-peer storage",
                ));
            }
            Ok(n) => buf = &mut buf[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(feature = "p2p")]
impl BlockReader for StoreBlockStorage {
    fn read_block(&self, offset: u64, buffer: &mut [u8]) -> Result<usize, BitTorrentError> {
        if buffer.is_empty() || offset >= self.total_capacity {
            return Ok(0);
        }
        let max_len = (self.total_capacity - offset).min(buffer.len() as u64) as usize;
        let mut idx = self.ends.partition_point(|&end| end <= offset);
        let mut cur_file_off = offset - if idx == 0 { 0 } else { self.ends[idx - 1] };
        let mut done = 0usize;

        while idx < self.files.len() && done < max_len {
            let mf = &self.files[idx];
            if mf.length == 0 {
                idx += 1;
                continue;
            }
            let take = ((mf.length - cur_file_off).min((max_len - done) as u64)) as usize;
            self.read_file_slice(mf, cur_file_off, &mut buffer[done..done + take])
                .map_err(BitTorrentError::Io)?;
            done += take;
            cur_file_off = 0;
            idx += 1;
        }
        Ok(done)
    }
}

#[cfg(feature = "p2p")]
impl BlockWriter for StoreBlockStorage {
    fn write_block(&self, offset: u64, data: &[u8]) -> Result<(), BitTorrentError> {
        if data.is_empty() || offset >= self.total_capacity {
            return Ok(());
        }
        let mut idx = self.ends.partition_point(|&end| end <= offset);
        let mut cur_file_off = offset - if idx == 0 { 0 } else { self.ends[idx - 1] };
        let mut done = 0usize;

        while idx < self.files.len() && done < data.len() {
            let mf = &self.files[idx];
            if mf.length == 0 {
                idx += 1;
                continue;
            }
            let take = ((mf.length - cur_file_off).min((data.len() - done) as u64)) as usize;
            if let Some(stage) = mf.stage_path.as_deref() {
                let mut cache = self.handles.lock().unwrap_or_else(|p| p.into_inner());
                let f = cache
                    .get_or_open(stage, true)
                    .map_err(BitTorrentError::Io)?;
                f.seek(SeekFrom::Start(cur_file_off))
                    .map_err(BitTorrentError::Io)?;
                f.write_all(&data[done..done + take])
                    .map_err(BitTorrentError::Io)?;
            }
            done += take;
            cur_file_off = 0;
            idx += 1;
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), BitTorrentError> {
        let mut cache = self.handles.lock().unwrap_or_else(|p| p.into_inner());
        cache.flush_all().map_err(BitTorrentError::Io)
    }
}
