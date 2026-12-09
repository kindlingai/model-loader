//! Dropping file pages from page cache. Port of `uncache_{linux,other}.go`.

use std::fs::File;
use std::io;

/// Advises the kernel to drop the byte range `[offset, offset+length)` of
/// `f` from page cache (after the caller has synced it). Large downloads
/// would otherwise leave the whole file resident in page cache; on
/// unified-memory hardware that competes directly with GPU-visible RAM.
#[cfg(target_os = "linux")]
pub fn uncache(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: posix_fadvise only reads its integer arguments; the
    // descriptor is open for as long as `f` is borrowed.
    let rc =
        unsafe { libc::posix_fadvise(f.as_raw_fd(), offset, length, libc::POSIX_FADV_DONTNEED) };
    if rc != 0 {
        return Err(super::osx::errno(rc));
    }
    Ok(())
}

/// A no-op on platforms without `posix_fadvise(DONTNEED)` (notably macOS,
/// used for local development). Production targets are Linux.
#[cfg(not(target_os = "linux"))]
pub fn uncache(_f: &File, _offset: i64, _length: i64) -> io::Result<()> {
    Ok(())
}
