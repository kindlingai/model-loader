//! Dropping file pages from the OS page cache.

use std::fs::File;
use std::io;

/// Advises the kernel to drop the byte range `[offset, offset+length)` of
/// `f` from page cache (after the caller has synced it). Large downloads
/// would otherwise leave the whole file resident in page cache; on
/// unified-memory hardware that competes directly with GPU-visible RAM.
#[cfg(target_os = "linux")]
pub fn uncache(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // On Linux, `posix_fadvise` interprets `len == 0` as "drop to EOF".
    if length <= 0 {
        return Ok(());
    }
    // SAFETY: posix_fadvise reads only its integer arguments; `f` stays open across the call.
    let rc =
        unsafe { libc::posix_fadvise(f.as_raw_fd(), offset, length, libc::POSIX_FADV_DONTNEED) };
    if rc != 0 {
        return Err(super::osx::errno(rc));
    }
    Ok(())
}

/// No-op on platforms without `posix_fadvise(DONTNEED)`.
#[cfg(not(target_os = "linux"))]
pub fn uncache(_f: &File, _offset: i64, _length: i64) -> io::Result<()> {
    Ok(())
}
