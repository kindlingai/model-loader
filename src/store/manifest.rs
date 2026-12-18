//! Manifests: the files of a model revision, their sizes and SHA-256 digests,
//! and their segment layout.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read};
use std::sync::atomic::{AtomicI64, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::Store;
use super::json::{nil_if_empty, null_default, to_go_json};
use super::osx;
use super::uncache::uncache;

/// Default segment size for incremental verification and peer fan-out.
pub const DEFAULT_SEGMENT_SIZE: i64 = 64 << 20; // 64 MiB

static CHUNK_SIZE: AtomicI64 = AtomicI64::new(DEFAULT_SEGMENT_SIZE);

/// Bookkeeping chunk size for files with segments smaller than a chunk (see
/// [`FileManifest::small`]): tracks last-used timestamps, eviction units, and
/// transfer spans.
pub fn chunk_size() -> i64 {
    CHUNK_SIZE.load(Ordering::Relaxed)
}

/// Sets [`chunk_size`]. Process-wide; used by tests with small synthetic
/// segments.
pub fn set_chunk_size(n: i64) {
    CHUNK_SIZE.store(n, Ordering::Relaxed);
}

/// Smallest segment size a catalog rule may configure (one 4 KiB block).
pub const MIN_SEGMENT_SIZE: i64 = 4 << 10;
/// Largest segment size a catalog rule may configure.
pub const MAX_SEGMENT_SIZE: i64 = DEFAULT_SEGMENT_SIZE;

/// Upper bound on segments per file to prevent unbounded per-segment state
/// allocation from untrusted manifests. At 64 MiB segments this is 1 PiB.
pub(crate) const MAX_SEGMENTS_PER_FILE: usize = 1 << 24;

fn is_zero(v: &i64) -> bool {
    *v == 0
}

/// One file within a model revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileManifest {
    /// Slash-separated path within the revision.
    #[serde(deserialize_with = "null_default")]
    pub path: String,
    /// Size in bytes.
    #[serde(deserialize_with = "null_default")]
    pub size: i64,
    /// Whole-file SHA-256 digest, the final authority on correctness when present.
    #[serde(deserialize_with = "null_default")]
    pub sha256: String,
    /// Optional BEP 52 SHA-256 Merkle root (64 hex chars) from peer-to-peer metadata.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub pieces_root: String,
    /// One SHA-256 digest per segment (the last may be shorter), when present.
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    pub segment_sha256: Vec<String>,
    /// Segment size in bytes; 0 when unset.
    #[serde(skip_serializing_if = "is_zero", deserialize_with = "null_default")]
    pub segment_size: i64,
}

impl FileManifest {
    /// Number of segments the file is divided into. A zero-length file has none.
    pub fn num_segments(&self) -> usize {
        if self.segment_size <= 0 || self.size <= 0 {
            return self.segment_sha256.len();
        }
        (1 + (self.size - 1) / self.segment_size) as usize
    }

    /// Byte range `[start, end)` of segment `i`.
    pub fn segment_bounds(&self, i: usize) -> (i64, i64) {
        let size = if self.segment_size <= 0 {
            self.size
        } else {
            self.segment_size
        };
        let start = i64::try_from(i).ok().and_then(|i| i.checked_mul(size));
        match start {
            Some(start) if start >= 0 && start <= self.size => {
                (start, start + size.min(self.size - start))
            }
            _ => (self.size, self.size),
        }
    }

    /// Number of segments per chunk (see [`chunk_size`]): 1 for 64 MiB segments.
    pub fn chunk_segments(&self) -> usize {
        let chunk = chunk_size();
        if self.segment_size <= 0 || self.segment_size >= chunk {
            return 1;
        }
        (chunk / self.segment_size) as usize
    }

    /// Whether the segments are smaller than a chunk. Such files store segment
    /// hashes in a side file rather than in state JSON, and track use times per chunk.
    pub fn small(&self) -> bool {
        self.chunk_segments() > 1
    }

    /// Number of chunks in the file.
    pub fn num_chunks(&self) -> usize {
        self.num_segments().div_ceil(self.chunk_segments())
    }

    /// Chunk index containing segment `i`.
    pub fn chunk_of(&self, i: usize) -> usize {
        i / self.chunk_segments()
    }

    /// Half-open segment index range `[first, end)` for chunk `c`.
    pub fn chunk_bounds(&self, c: usize) -> (usize, usize) {
        let k = self.chunk_segments();
        (c * k, ((c + 1) * k).min(self.num_segments()))
    }

    /// Segment index containing byte offset `off`.
    pub fn segment_index(&self, off: i64) -> usize {
        if self.segment_size <= 0 || off <= 0 {
            return 0;
        }
        (off / self.segment_size) as usize
    }

    /// Whether the manifest lists a SHA-256 for every segment.
    pub fn hashed(&self) -> bool {
        self.segment_sha256.len() == self.num_segments()
    }
}

/// Every file in a model revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Manifest {
    /// Catalog entry name.
    #[serde(deserialize_with = "null_default")]
    pub model: String,
    /// Revision name (may contain slash segments such as `refs/pr/1`).
    #[serde(deserialize_with = "null_default")]
    pub revision: String,
    /// Resolved git commit hash, or empty for origins without commits.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub commit: String,
    /// Files belonging to this revision.
    #[serde(serialize_with = "nil_if_empty", deserialize_with = "null_default")]
    pub files: Vec<FileManifest>,
}

/// Input source for [`Manifest::build_segment_hashes`]. Files are dropped from
/// page cache segment by segment as they are hashed.
pub enum HashInput {
    /// An open file on disk.
    File(File),
    /// Any other byte stream.
    Reader(Box<dyn Read>),
}

impl From<File> for HashInput {
    fn from(f: File) -> Self {
        HashInput::File(f)
    }
}

impl Manifest {
    /// Checks that model, revision, commit, file paths, sizes, and segment
    /// hash counts are all valid and self-consistent.
    pub fn validate(&self) -> Result<(), String> {
        let (model, rev) = (&self.model, &self.revision);
        if !Store::valid_model(model) {
            return Err(format!(
                "manifest {model}@{rev}: invalid model {}",
                osx::quote(model)
            ));
        }
        if !Store::valid_revision(rev) {
            return Err(format!(
                "manifest {model}@{rev}: invalid revision {}",
                osx::quote(rev)
            ));
        }
        let c = &self.commit;
        let hex_ok = c.len().is_multiple_of(2) && c.bytes().all(|b| b.is_ascii_hexdigit());
        if !hex_ok || (!c.is_empty() && c.len() != 40 && c.len() != 64) {
            return Err(format!(
                "manifest {model}@{rev}: invalid commit {}",
                osx::quote(c)
            ));
        }
        let mut seen = HashSet::with_capacity(self.files.len());
        for f in &self.files {
            let p = f.path.as_str();
            if !Store::valid_rel_path(p) {
                return Err(format!(
                    "manifest {model}@{rev}: invalid path {}",
                    osx::quote(p)
                ));
            }
            if !seen.insert(p) {
                return Err(format!(
                    "manifest {model}@{rev}: duplicate path {}",
                    osx::quote(p)
                ));
            }
            if f.size < 0 {
                return Err(format!("manifest {model}@{rev}: {p}: negative size"));
            }
            if !f.pieces_root.is_empty()
                && (f.pieces_root.len() != 64
                    || !f.pieces_root.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err(format!(
                    "manifest {model}@{rev}: {p}: invalid pieces_root {}",
                    osx::quote(&f.pieces_root)
                ));
            }
            let mut want = 0;
            if f.size > 0 {
                if f.segment_size <= 0 {
                    return Err(format!("manifest {model}@{rev}: {p}: no segment size"));
                }
                want = f.num_segments();
                if want > MAX_SEGMENTS_PER_FILE {
                    return Err(format!(
                        "manifest {model}@{rev}: {p}: {want} segments, more than {MAX_SEGMENTS_PER_FILE}"
                    ));
                }
            }
            if f.segment_sha256.len() != want && !f.segment_sha256.is_empty() {
                return Err(format!(
                    "manifest {model}@{rev}: {p}: {} segment hashes, want {want}",
                    f.segment_sha256.len()
                ));
            }
        }
        Ok(())
    }

    /// Sums every file's size.
    pub fn total_size(&self) -> i64 {
        self.files.iter().map(|f| f.size).sum()
    }

    /// Looks up a file by its manifest-relative path.
    pub fn find(&self, path: &str) -> Option<&FileManifest> {
        self.files.iter().find(|f| f.path == path)
    }

    /// Computes segment hashes and whole-file hashes for every file via
    /// `open_file`, using each file's `segment_size` or [`DEFAULT_SEGMENT_SIZE`].
    pub fn build_segment_hashes(
        &mut self,
        mut open_file: impl FnMut(&str) -> io::Result<HashInput>,
    ) -> io::Result<()> {
        for f in &mut self.files {
            let input = open_file(&f.path).map_err(|e| osx::wrap(format!("open {}", f.path), e))?;
            if f.segment_size <= 0 {
                f.segment_size = DEFAULT_SEGMENT_SIZE;
            }
            let r = match input {
                HashInput::File(file) => {
                    let mut hashed = |off, n| uncache(&file, off, n);
                    hash_segments(&mut &file, f.size, f.segment_size, Some(&mut hashed))
                }
                HashInput::Reader(mut r) => hash_segments(&mut r, f.size, f.segment_size, None),
            };
            let (segments, whole) = r.map_err(|e| osx::wrap(format!("hash {}", f.path), e))?;
            f.segment_sha256 = segments;
            f.sha256 = whole;
        }
        Ok(())
    }
}

/// Computes segment hashes (`seg_size` bytes each, or 64 MiB if `<= 0`) and
/// the whole-file hash of `f`'s first `size` bytes, dropping each segment from
/// page cache and invoking `progress` with cumulative bytes hashed.
pub fn hash_file(
    f: &File,
    size: i64,
    seg_size: i64,
    progress: &mut dyn FnMut(i64),
) -> io::Result<(Vec<String>, String)> {
    let seg_size = if seg_size <= 0 {
        DEFAULT_SEGMENT_SIZE
    } else {
        seg_size
    };
    let mut hashed = |off: i64, n: i64| {
        progress(off + n);
        uncache(f, off, n)
    };
    let mut r = f;
    hash_segments(&mut r, size, seg_size, Some(&mut hashed))
}

/// Allocates a hashing read buffer capped at 1 MiB.
pub(crate) fn hash_buf(n: i64) -> Vec<u8> {
    vec![0u8; n.clamp(1, 1 << 20) as usize]
}

fn hash_segments(
    r: &mut dyn Read,
    size: i64,
    seg_size: i64,
    mut hashed: Option<&mut dyn FnMut(i64, i64) -> io::Result<()>>,
) -> io::Result<(Vec<String>, String)> {
    let mut whole = Sha256::new();
    let mut segments = Vec::new();
    let mut buf = hash_buf(seg_size.min(size));
    let mut off = 0i64;
    while off < size {
        let n = seg_size.min(size - off);
        let mut seg = Sha256::new();
        let mut copied = 0i64;
        while copied < n {
            let want = (n - copied).min(buf.len() as i64) as usize;
            let got = match r.read(&mut buf[..want]) {
                Ok(0) => break,
                Ok(got) => got,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            whole.update(&buf[..got]);
            seg.update(&buf[..got]);
            copied += got as i64;
        }
        if copied != n {
            return Err(osx::other(format!(
                "short read: wanted {n} bytes, got {copied}"
            )));
        }
        if let Some(h) = hashed.as_mut() {
            h(off, n).map_err(|e| osx::wrap("uncache", e))?;
        }
        segments.push(hex::encode(seg.finalize()));
        off += n;
    }
    Ok((segments, hex::encode(whole.finalize())))
}

/// Durably writes `v` as indented JSON to `path`.
pub(crate) fn marshal_json_atomic<T: Serialize + ?Sized>(path: &str, v: &T) -> io::Result<()> {
    write_json_atomic(path, v, true)
}

/// Durably writes `v` as JSON (indented or compact) to `path` via unique temp
/// file, `fsync`, rename, and parent-directory `fsync`.
pub(crate) fn write_json_atomic<T: Serialize + ?Sized>(
    path: &str,
    v: &T,
    indent: bool,
) -> io::Result<()> {
    let data = to_go_json(v, indent)?;
    osx::write_atomic(path, &data)
}

/// Reads and deserializes a JSON file from `path`.
pub(crate) fn unmarshal_json_file<T: for<'de> Deserialize<'de>>(path: &str) -> io::Result<T> {
    let data = std::fs::read(path).map_err(|e| osx::path_err("open", path, e))?;
    serde_json::from_slice(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}
