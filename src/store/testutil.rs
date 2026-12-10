//! Shared test helpers for chunk-size locking and temporary directories.

use std::sync::{Mutex, MutexGuard};

use super::manifest::{DEFAULT_SEGMENT_SIZE, set_chunk_size};
use super::osx::lock;

/// One lock for the process-wide chunk size, shared by every module's tests.
pub(crate) static CHUNK_LOCK: Mutex<()> = Mutex::new(());

/// Holds the chunk size at a value for one test, as Go's `TestMain` (1)
/// and `withChunk` do; tests that hold one run one at a time even in one
/// process.
pub(crate) struct ChunkGuard {
    _g: MutexGuard<'static, ()>,
}

impl Drop for ChunkGuard {
    fn drop(&mut self) {
        set_chunk_size(DEFAULT_SEGMENT_SIZE);
    }
}

/// Sets the chunk size to `n` until the guard is dropped.
pub(crate) fn with_chunk(n: i64) -> ChunkGuard {
    let g = lock(&CHUNK_LOCK);
    set_chunk_size(n);
    ChunkGuard { _g: g }
}

/// A temporary directory removed when dropped.
pub(crate) fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("temp dir")
}
