//! Pure-Rust BEP 52 SHA-256 Merkle root calculation for whole-file verification.
//!
//! Files are hashed in 16 KiB leaf blocks and folded into a binary SHA-256
//! Merkle tree padded to the next power of two with zero hashes, dropping each
//! 64 MiB chunk from the OS page cache as it is read.

use std::fs::File;
use std::io;

use sha2::{Digest, Sha256};

use super::manifest::DEFAULT_SEGMENT_SIZE;
use super::osx;
use super::uncache::uncache;

/// Leaf block size for v2 Merkle trees (16 KiB).
pub const MERKLE_BLOCK_SIZE: usize = 16 * 1024;

/// Computes the 32-byte BEP 52 SHA-256 Merkle root of an in-memory byte slice.
/// Returns `None` for empty data (0-byte files have no Merkle root).
pub fn merkle_root_bytes(data: &[u8]) -> Option<[u8; 32]> {
    if data.is_empty() {
        return None;
    }
    let mut leaves: Vec<[u8; 32]> = data
        .chunks(MERKLE_BLOCK_SIZE)
        .map(|chunk| {
            let mut h = Sha256::new();
            h.update(chunk);
            h.finalize().into()
        })
        .collect();
    Some(fold_merkle_tree(&mut leaves))
}

/// Computes the lowercase hex BEP 52 SHA-256 Merkle root of `f`'s first `size`
/// bytes, uncaching each 64 MiB chunk after reading.
pub fn merkle_root_file(f: &File, size: i64) -> io::Result<String> {
    if size <= 0 {
        return Ok(String::new());
    }
    let leaf_count = (size as u64).div_ceil(MERKLE_BLOCK_SIZE as u64) as usize;
    let mut leaves = Vec::with_capacity(leaf_count);
    let mut buf = vec![0u8; MERKLE_BLOCK_SIZE];
    let mut off = 0i64;
    let mut uncache_from = 0i64;
    while off < size {
        let want = (size - off).min(MERKLE_BLOCK_SIZE as i64) as usize;
        let (got, err) = osx::read_full_at(f, &mut buf[..want], off as u64);
        if let Some(e) = err {
            return Err(osx::errno(e.raw_os_error().unwrap_or(libc::EIO)));
        }
        if got != want {
            return Err(osx::other(format!(
                "short read at offset {off}: wanted {want} bytes, got {got}"
            )));
        }
        let mut h = Sha256::new();
        h.update(&buf[..got]);
        leaves.push(h.finalize().into());
        off += got as i64;
        if off - uncache_from >= DEFAULT_SEGMENT_SIZE {
            uncache(f, uncache_from, off - uncache_from).map_err(|e| osx::wrap("uncache", e))?;
            uncache_from = off;
        }
    }
    if off > uncache_from {
        uncache(f, uncache_from, off - uncache_from).map_err(|e| osx::wrap("uncache", e))?;
    }
    Ok(hex::encode(fold_merkle_tree(&mut leaves)))
}

/// Folds `leaves` (non-empty) into a BEP 52 SHA-256 Merkle root, padding
/// incomplete levels with zero hashes.
pub fn fold_merkle_tree(leaves: &mut Vec<[u8; 32]>) -> [u8; 32] {
    debug_assert!(!leaves.is_empty());
    if leaves.len() == 1 {
        return leaves[0];
    }
    let target = leaves.len().next_power_of_two();
    let mut level = std::mem::take(leaves);
    let mut pad = [0u8; 32];
    let mut width = target;
    while width > 1 {
        let next_len = level.len().div_ceil(2);
        let mut next = Vec::with_capacity(next_len);
        let mut i = 0;
        while i < level.len() {
            let left = level[i];
            let right = if i + 1 < level.len() {
                level[i + 1]
            } else {
                pad
            };
            let mut h = Sha256::new();
            h.update(left);
            h.update(right);
            next.push(h.finalize().into());
            i += 2;
        }
        let mut ph = Sha256::new();
        ph.update(pad);
        ph.update(pad);
        pad = ph.finalize().into();
        level = next;
        width /= 2;
    }
    level[0]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_block_root_equals_sha256() {
        let data = b"hello kindling p2p";
        let root = merkle_root_bytes(data).expect("non-empty");
        let direct: [u8; 32] = Sha256::digest(data).into();
        assert_eq!(root, direct);
    }

    #[test]
    fn three_blocks_padded_to_four_matches_bep52() {
        let data = vec![0x42u8; MERKLE_BLOCK_SIZE * 2 + 17];
        let b0: [u8; 32] = Sha256::digest(&data[..MERKLE_BLOCK_SIZE]).into();
        let b1: [u8; 32] = Sha256::digest(&data[MERKLE_BLOCK_SIZE..MERKLE_BLOCK_SIZE * 2]).into();
        let b2: [u8; 32] = Sha256::digest(&data[MERKLE_BLOCK_SIZE * 2..]).into();
        let zero = [0u8; 32];
        let h01: [u8; 32] = Sha256::new()
            .chain_update(b0)
            .chain_update(b1)
            .finalize()
            .into();
        let h23: [u8; 32] = Sha256::new()
            .chain_update(b2)
            .chain_update(zero)
            .finalize()
            .into();
        let want: [u8; 32] = Sha256::new()
            .chain_update(h01)
            .chain_update(h23)
            .finalize()
            .into();
        assert_eq!(merkle_root_bytes(&data), Some(want));
    }

    #[test]
    fn file_root_matches_bytes_root() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sample.bin");
        let data: Vec<u8> = (0..(MERKLE_BLOCK_SIZE * 3 + 511))
            .map(|i| (i % 251) as u8)
            .collect();
        std::fs::write(&path, &data).expect("write");
        let f = File::open(&path).expect("open");
        let got = merkle_root_file(&f, data.len() as i64).expect("root");
        let want = hex::encode(merkle_root_bytes(&data).expect("non-empty"));
        assert_eq!(got, want);
    }
}
