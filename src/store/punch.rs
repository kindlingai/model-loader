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

/// Marks `f` sparse on NTFS, so extending it with `set_len` allocates nothing
/// and the disk it uses is only the bytes written. `f` must be open for writing.
#[cfg(windows)]
pub(crate) fn set_sparse(f: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
    let mut returned = 0u32;
    // SAFETY: `f` stays open across the call, which takes no input or output buffer.
    let ok = unsafe {
        DeviceIoControl(
            f.as_raw_handle(),
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Frees the disk blocks under `[offset, offset+length)` of `f` on NTFS: marks
/// the file sparse, then zeroes the range, which deallocates whole clusters.
/// The size is kept and the range reads as zeros; `f` must be open for writing.
#[cfg(windows)]
pub(crate) fn punch_hole(f: &File, offset: i64, length: i64) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::{FILE_ZERO_DATA_INFORMATION, FSCTL_SET_ZERO_DATA};
    if offset < 0 || length <= 0 {
        return Ok(());
    }
    let end = offset
        .checked_add(length)
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    set_sparse(f)?;
    let zero = FILE_ZERO_DATA_INFORMATION {
        FileOffset: offset,
        BeyondFinalZero: end,
    };
    let mut returned = 0u32;
    // SAFETY: `f` stays open across the call, which reads one valid
    // `FILE_ZERO_DATA_INFORMATION` and has no output buffer.
    let ok = unsafe {
        DeviceIoControl(
            f.as_raw_handle(),
            FSCTL_SET_ZERO_DATA,
            (&raw const zero).cast(),
            std::mem::size_of::<FILE_ZERO_DATA_INFORMATION>() as u32,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Hole punching is unsupported on this platform.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(crate) fn punch_hole(_f: &File, _offset: i64, _length: i64) -> io::Result<()> {
    Err(super::osx::other(
        "punching holes is not supported on this platform",
    ))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;

    use super::super::disk::allocated_path;
    use super::*;

    const MIB: usize = 1 << 20;

    /// Punching the middle 4 MiB of an 8 MiB file keeps its size, reads back
    /// zeros there, and returns at least 2 MiB of blocks.
    #[test]
    fn punch_middle_frees_blocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("f");
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("open");
        f.write_all(&vec![0xAB; 8 * MIB]).expect("write");
        f.sync_all().expect("sync");
        let p = path.to_str().expect("utf8 path");
        let before = allocated_path(p);
        punch_hole(&f, (2 * MIB) as i64, (4 * MIB) as i64).expect("punch");
        f.sync_all().expect("sync");
        drop(f);
        let got = fs::read(&path).expect("read");
        assert_eq!(got.len(), 8 * MIB);
        assert!(got[..2 * MIB].iter().all(|b| *b == 0xAB));
        assert!(got[2 * MIB..6 * MIB].iter().all(|b| *b == 0));
        assert!(got[6 * MIB..].iter().all(|b| *b == 0xAB));
        let after = allocated_path(p);
        assert!(
            after <= before - (2 * MIB) as i64,
            "allocated {before} bytes before punching 4 MiB, {after} after"
        );
    }
}
