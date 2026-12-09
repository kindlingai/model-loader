//! Freeing a file's blocks while keeping its size. Port of
//! `punch_{linux,darwin,other}.go`.

use std::fs::File;
use std::io;

/// Frees the disk blocks under `[offset, offset+length)` of `f`, keeping
/// its size: the range then reads as zeros.
#[cfg(target_os = "linux")]
pub(crate) fn punch_hole(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: fallocate only reads its integer arguments; the descriptor
    // is open for as long as `f` is borrowed.
    let rc = unsafe {
        libc::fallocate(
            f.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            offset,
            length,
        )
    };
    if rc != 0 {
        return Err(super::osx::last_errno());
    }
    Ok(())
}

/// Frees the disk blocks under `[offset, offset+length)` of `f` with
/// `F_PUNCHHOLE` (APFS), keeping its size. The range is shrunk to whole
/// filesystem blocks, as `F_PUNCHHOLE` requires; a partial block at either
/// end stays allocated.
#[cfg(target_os = "macos")]
pub(crate) fn punch_hole(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    let md = f
        .metadata()
        .map_err(|e| super::osx::errno(e.raw_os_error().unwrap_or(libc::EIO)))?;
    let bs = match md.blksize() as i64 {
        b if b > 0 => b,
        _ => 4096,
    };
    let start = (offset + bs - 1) / bs * bs;
    let end = (offset + length) / bs * bs;
    if end <= start {
        return Ok(());
    }
    let arg = libc::fpunchhole_t {
        fp_flags: 0,
        reserved: 0,
        fp_offset: start,
        fp_length: end - start,
    };
    // SAFETY: F_PUNCHHOLE reads a struct fpunchhole that lives across the
    // call; the descriptor is open for as long as `f` is borrowed.
    let rc = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_PUNCHHOLE, &arg) };
    if rc == -1 {
        return Err(super::osx::last_errno());
    }
    Ok(())
}

/// Punching holes is not supported here: the space stays allocated, and
/// the store's accounting, which counts allocated blocks, still charges it.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn punch_hole(_f: &File, _offset: i64, _length: i64) -> io::Result<()> {
    Err(super::osx::other(
        "punching holes is not supported on this platform",
    ))
}
