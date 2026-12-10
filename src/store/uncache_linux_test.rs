//! Linux page-cache eviction tests for [`uncache`].

use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;

use super::testutil::{temp_dir, with_chunk};
use super::*;

/// How many of path's pages are in page cache.
fn resident_pages(path: &Path) -> usize {
    let f = File::open(path).unwrap();
    let len = f.metadata().unwrap().len() as usize;
    // SAFETY: a read-only shared mapping of a file we hold open, unmapped
    // below; mincore writes one byte per page into a vector that big.
    unsafe {
        let data = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        assert_ne!(data, libc::MAP_FAILED, "mmap");
        let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
        let mut vec = vec![0u8; len.div_ceil(page)];
        let rc = libc::mincore(data, len, vec.as_mut_ptr());
        libc::munmap(data, len);
        assert_eq!(rc, 0, "mincore");
        vec.iter().filter(|v| **v & 1 == 1).count()
    }
}

/// Writes content to a durable file and reads it back, so every page
/// starts out resident the way it is right after a download. None if the
/// filesystem cannot show it (tmpfs, or no page cache).
fn cached_file(dir: &Path, content: &[u8]) -> Option<PathBuf> {
    let c = std::ffi::CString::new(dir.to_string_lossy().as_bytes()).unwrap();
    // SAFETY: statfs writes a struct we own for a NUL-terminated path.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    assert_eq!(unsafe { libc::statfs(c.as_ptr(), &mut st) }, 0);
    if st.f_type == libc::TMPFS_MAGIC {
        eprintln!("tmpfs pages are not page cache; fadvise cannot drop them: skipped");
        return None;
    }
    let path = dir.join("weights.bin");
    let mut f = File::create(&path).unwrap();
    f.write_all(content).unwrap();
    f.sync_all().unwrap();
    drop(f);
    let mut sink = Vec::new();
    File::open(&path).unwrap().read_to_end(&mut sink).unwrap();
    if resident_pages(&path) == 0 {
        eprintln!("filesystem does not keep this file in page cache: skipped");
        return None;
    }
    Some(path)
}

// Hashing a file to build or check a manifest must not leave it in page
// cache: on unified-memory hardware that cache competes with GPU-visible
// RAM.
#[test]
fn hash_reads_drop_page_cache() {
    let _c = with_chunk(1);
    let content = vec![b'w'; 4 << 20];
    let dir = temp_dir();
    let Some(path) = cached_file(dir.path(), &content) else {
        return;
    };
    let mut m = Manifest {
        model: "m".into(),
        revision: "r".into(),
        files: vec![FileManifest {
            path: "weights.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(|_| Ok(HashInput::File(File::open(&path)?)))
        .unwrap();
    assert_eq!(
        resident_pages(&path),
        0,
        "BuildSegmentHashes left pages resident"
    );

    type Verify = fn(&File, &FileManifest) -> io::Result<bool>;
    let checks: [(&str, Verify); 2] = [
        ("VerifySegment", |f, fm| verify_segment(f, fm, 0)),
        ("VerifyWholeFile", |f, fm| verify_whole_file(f, fm)),
    ];
    for (name, verify) in checks {
        let dir = temp_dir();
        let path = cached_file(dir.path(), &content).unwrap();
        let f = File::open(&path).unwrap();
        assert!(verify(&f, &m.files[0]).unwrap(), "{name} = false");
        drop(f);
        assert_eq!(resident_pages(&path), 0, "{name} left pages resident");
    }
    let _ = fs::remove_file(&path);
}
