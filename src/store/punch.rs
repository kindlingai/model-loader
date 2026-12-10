//! Reclaiming filesystem blocks inside sparse files while preserving file size.

use std::fs::File;
use std::io;

/// Frees the disk blocks under `[offset, offset+length)` of `f`, keeping
/// its size: the punched range subsequently reads as zeros.
#[cfg(target_os = "linux")]
pub(crate) fn punch_hole(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    if offset < 0 || length <= 0 {
        return Ok(());
    }
    loop {
        // SAFETY: fallocate reads only its integer arguments; `f` stays open across the call.
        let rc = unsafe {
            libc::fallocate(
                f.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                offset,
                length,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(super::osx::errno(err.raw_os_error().unwrap_or(libc::EIO)));
    }
}

/// Frees the disk blocks under `[offset, offset+length)` of `f` with
/// `F_PUNCHHOLE` (APFS), keeping its size. The range is shrunk to whole
/// filesystem blocks, as `F_PUNCHHOLE` requires; a partial block at either
/// end stays allocated.
#[cfg(target_os = "macos")]
pub(crate) fn punch_hole(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    if offset < 0 || length <= 0 {
        return Ok(());
    }
    let md = f
        .metadata()
        .map_err(|e| super::osx::errno(e.raw_os_error().unwrap_or(libc::EIO)))?;
    let bs = match md.blksize() as i64 {
        b if b > 0 => b,
        _ => 4096,
    };
    let end_raw = offset
        .checked_add(length)
        .ok_or_else(|| super::osx::errno(libc::EOVERFLOW))?;
    let start = offset
        .checked_add(bs - 1)
        .ok_or_else(|| super::osx::errno(libc::EOVERFLOW))?
        / bs
        * bs;
    let end = end_raw / bs * bs;
    if end <= start {
        return Ok(());
    }
    let arg = libc::fpunchhole_t {
        fp_flags: 0,
        reserved: 0,
        fp_offset: start,
        fp_length: end - start,
    };
    loop {
        // SAFETY: F_PUNCHHOLE reads a valid `fpunchhole_t` while `f` stays open.
        let rc = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_PUNCHHOLE, &arg) };
        if rc != -1 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(super::osx::errno(err.raw_os_error().unwrap_or(libc::EIO)));
    }
}

/// Hole punching is unsupported on this platform.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn punch_hole(_f: &File, _offset: i64, _length: i64) -> io::Result<()> {
    Err(super::osx::other(
        "punching holes is not supported on this platform",
    ))
}
