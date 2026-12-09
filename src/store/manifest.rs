//! Manifests: what files a model revision has, their sizes and sha256,
//! and how they are cut into segments. Port of `manifest.go`.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read};
use std::sync::atomic::{AtomicI64, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::json::{nil_if_empty, null_default, to_go_json};
use super::osx::{self, Flags};
use super::uncache::uncache;

/// The granularity at which a file's integrity is checked incrementally,
/// letting a partially-downloaded file be verified and re-served before it
/// completes.
pub const DEFAULT_SEGMENT_SIZE: i64 = 64 << 20; // 64 MiB

static CHUNK_SIZE: AtomicI64 = AtomicI64::new(DEFAULT_SEGMENT_SIZE);

/// The unit of a node's own bookkeeping for a file with segments smaller
/// than it (see [`FileManifest::small`]): when each was last used, what is
/// evicted together, what one transfer may span. Go's `store.ChunkSize`.
pub fn chunk_size() -> i64 {
    CHUNK_SIZE.load(Ordering::Relaxed)
}

/// Sets [`chunk_size`]. Tests set it to 1 to keep per-segment bookkeeping
/// with tiny segments; it is process-wide.
pub fn set_chunk_size(n: i64) {
    CHUNK_SIZE.store(n, Ordering::Relaxed);
}

/// The smallest segment size a catalog rule may set.
pub const MIN_SEGMENT_SIZE: i64 = 4 << 10;
/// The largest segment size a catalog rule may set.
pub const MAX_SEGMENT_SIZE: i64 = DEFAULT_SEGMENT_SIZE;

/// Bounds a file's segments, so a manifest from another node cannot make
/// this one allocate per-segment state without bound. At 64 MiB segments
/// it is 1 PiB per file.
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
    /// The whole-file digest, the final authority on correctness.
    #[serde(deserialize_with = "null_default")]
    pub sha256: String,
    /// One digest per segment (the last may be shorter), when present.
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    pub segment_sha256: Vec<String>,
    /// Segment size in bytes; 0 when not set.
    #[serde(skip_serializing_if = "is_zero", deserialize_with = "null_default")]
    pub segment_size: i64,
}

impl FileManifest {
    /// How many segments the file is divided into. A zero-length file has
    /// none.
    pub fn num_segments(&self) -> usize {
        if self.segment_size <= 0 || self.size <= 0 {
            return self.segment_sha256.len();
        }
        (1 + (self.size - 1) / self.segment_size) as usize // no overflow near i64::MAX
    }

    /// The byte range `[start, end)` of segment `i`.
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
            _ => (self.size, self.size), // past the end: no bytes, never an overflow
        }
    }

    /// How many segments make up one chunk (see [`chunk_size`]): one for a
    /// file of 64 MiB segments.
    pub fn chunk_segments(&self) -> usize {
        let chunk = chunk_size();
        if self.segment_size <= 0 || self.segment_size >= chunk {
            return 1;
        }
        (chunk / self.segment_size) as usize
    }

    /// Whether the segments are smaller than a chunk. Such a file keeps
    /// its segments' sha256 in a side file rather than in its state, and
    /// its use times per chunk.
    pub fn small(&self) -> bool {
        self.chunk_segments() > 1
    }

    /// How many chunks the file has.
    pub fn num_chunks(&self) -> usize {
        self.num_segments().div_ceil(self.chunk_segments())
    }

    /// The chunk segment `i` is in.
    pub fn chunk_of(&self, i: usize) -> usize {
        i / self.chunk_segments()
    }

    /// The first and one past the last segment of chunk `c`.
    pub fn chunk_bounds(&self, c: usize) -> (usize, usize) {
        let k = self.chunk_segments();
        (c * k, ((c + 1) * k).min(self.num_segments()))
    }

    /// The segment that holds byte `off`.
    pub fn segment_index(&self, off: i64) -> usize {
        if self.segment_size <= 0 || off <= 0 {
            return 0;
        }
        (off / self.segment_size) as usize
    }

    /// Whether the manifest lists a sha256 for every segment. A root
    /// publishes a manifest before it holds a file whole only for
    /// pull-through; that file has no segment hashes.
    pub fn hashed(&self) -> bool {
        self.segment_sha256.len() == self.num_segments()
    }
}

/// Every file in a model revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Manifest {
    /// The catalog entry's name.
    #[serde(deserialize_with = "null_default")]
    pub model: String,
    /// The revision as the catalog writes it; may contain a slash.
    #[serde(deserialize_with = "null_default")]
    pub revision: String,
    /// The commit the origin resolved the revision to; empty for an origin
    /// with no commits.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub commit: String,
    /// The files, held or not.
    #[serde(serialize_with = "nil_if_empty", deserialize_with = "null_default")]
    pub files: Vec<FileManifest>,
}

/// What [`Manifest::build_segment_hashes`] reads a file from. A file is
/// dropped from page cache as it is hashed.
pub enum HashInput {
    /// A file on disk.
    File(File),
    /// Any other reader.
    Reader(Box<dyn Read>),
}

impl From<File> for HashInput {
    fn from(f: File) -> Self {
        HashInput::File(f)
    }
}

impl Manifest {
    /// Checks that the manifest is self-consistent: every path is a clean,
    /// relative, slash-separated path inside the revision and appears once,
    /// every file has one segment hash per segment, and the commit, if
    /// any, is a hex git commit id.
    pub fn validate(&self) -> Result<(), String> {
        let (model, rev) = (&self.model, &self.revision);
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
            if p.is_empty()
                || osx::is_abs(p)
                || osx::clean(p) != p
                || p == ".."
                || p.starts_with("../")
                || p.contains('\\')
            {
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
            // No segment hashes at all is a root's manifest for a file it
            // does not hold whole yet (see hashed).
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

    /// Computes the segment hashes and whole-file hash of every file by
    /// reading it through `open_file`, in segments of each file's segment
    /// size, or [`DEFAULT_SEGMENT_SIZE`] where that is not set. A
    /// [`HashInput::File`] is dropped from page cache segment by segment.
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

/// Computes the segment hashes, `seg_size` bytes each (64 MiB if 0), and
/// the whole-file hash of `f`'s first `size` bytes, read from its current
/// offset, dropping each segment from page cache once hashed and calling
/// `progress` with the bytes hashed so far.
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

/// The read buffer for hashing: at most 1 MiB.
pub(crate) fn hash_buf(n: i64) -> Vec<u8> {
    vec![0u8; n.clamp(1, 1 << 20) as usize]
}

/// Reads `size` bytes from `r`, hashing each `seg_size` segment and the
/// whole. `hashed`, if set, runs after each segment with its byte range.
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

/// Writes `v` as indented JSON to `path`, replacing any existing file only
/// once the write is complete, so a reader never sees half of it.
pub(crate) fn marshal_json_atomic<T: Serialize + ?Sized>(path: &str, v: &T) -> io::Result<()> {
    write_json_atomic(path, v, true)
}

/// [`marshal_json_atomic`], indented or not. A state file with many held
/// extents is kept compact.
pub(crate) fn write_json_atomic<T: Serialize + ?Sized>(
    path: &str,
    v: &T,
    indent: bool,
) -> io::Result<()> {
    let data = to_go_json(v, indent)?;
    let tmp = format!("{path}.tmp");
    write_file(&tmp, &data)?;
    osx::rename(&tmp, path)
}

/// `os.WriteFile(path, data, 0o644)`.
fn write_file(path: &str, data: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let fl = Flags {
        write: true,
        create: true,
        truncate: true,
        ..Flags::default()
    };
    let mut f = osx::open_file(path, fl)?;
    f.write_all(data)
        .map_err(|e| osx::path_err("write", path, e))
}

/// Reads JSON Go wrote from `path`.
pub(crate) fn unmarshal_json_file<T: for<'de> Deserialize<'de>>(path: &str) -> io::Result<T> {
    let data = std::fs::read(path).map_err(|e| osx::path_err("open", path, e))?;
    serde_json::from_slice(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}
