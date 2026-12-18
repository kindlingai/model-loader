//! Converts peer-to-peer metadata (v2 / hybrid info dict) into a `model-loader`
//! [`Manifest`], omitting hybrid `.pad/` alignment files and applying catalog
//! `segment_sizes` rules.

#[cfg(feature = "p2p")]
use std::path::Path;

#[cfg(feature = "p2p")]
use bittorrent_rs::{FileDetails, MetaInfoFile};

#[cfg(feature = "p2p")]
use crate::catalog::{Model, parse_magnet_hashes};
#[cfg(feature = "p2p")]
use crate::store::{DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, Store};

/// SHA-256 of 0 bytes.
#[cfg(feature = "p2p")]
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Strips the multi-file root directory prefix from a `FileDetails::torrent_path`
/// and normalizes it to a manifest-relative path.
#[cfg(feature = "p2p")]
pub(crate) fn relative_file_path(
    details: &FileDetails,
    root_name: &str,
    multi_file: bool,
) -> String {
    let norm = details.torrent_path.replace('\\', "/");
    if multi_file {
        let prefix = format!("{}/", root_name.replace('\\', "/").trim_end_matches('/'));
        norm.strip_prefix(&prefix).unwrap_or(&norm).to_string()
    } else {
        norm
    }
}

/// Reports whether a path is a hybrid alignment pad file (`.pad/...`).
#[cfg(feature = "p2p")]
pub(crate) fn is_pad_path(rel_path: &str) -> bool {
    rel_path
        .split('/')
        .any(|seg| seg == ".pad" || seg.starts_with("_____padding_file_"))
}

/// Verifies that `meta`'s info-hashes match every hash pinned in `magnet`.
#[cfg(feature = "p2p")]
pub(crate) fn verify_metadata_matches_magnet(
    meta: &MetaInfoFile,
    magnet: &str,
) -> Result<(), String> {
    let want = parse_magnet_hashes(magnet)?;
    if let Some(want_v2) = &want.v2 {
        let got_v2 = meta
            .get_v2_info_hash()
            .map(hex::encode)
            .map_err(|e| format!("peer-to-peer metadata missing v2 info-hash: {e}"))?;
        if !got_v2.eq_ignore_ascii_case(want_v2) {
            return Err(format!(
                "peer-to-peer metadata v2 info-hash {got_v2} does not match pinned magnet {want_v2}"
            ));
        }
    }
    if let Some(want_v1) = &want.v1 {
        let got_v1 = meta
            .get_v1_info_hash()
            .map(hex::encode)
            .map_err(|e| format!("peer-to-peer metadata missing v1 info-hash: {e}"))?;
        if !got_v1.eq_ignore_ascii_case(want_v1) {
            return Err(format!(
                "peer-to-peer metadata v1 info-hash {got_v1} does not match pinned magnet {want_v1}"
            ));
        }
    }
    Ok(())
}

/// Builds a validated `model-loader` [`Manifest`] from parsed peer-to-peer
/// metadata bytes, omitting `.pad/` alignment files and applying `m`'s
/// `segment_sizes` rules.
#[cfg(feature = "p2p")]
pub fn manifest_from_metadata_bytes(
    m: &Model,
    metadata_bytes: &[u8],
    default_segment_size: i64,
) -> Result<Manifest, String> {
    let mut meta = MetaInfoFile::from_bytes(metadata_bytes);
    meta.parse()
        .map_err(|e| format!("parse peer-to-peer metadata: {e}"))?;
    if !m.source.magnet.is_empty() {
        verify_metadata_matches_magnet(&meta, &m.source.magnet)?;
    }
    manifest_from_metainfo(m, &meta, default_segment_size)
}

/// Builds a validated `model-loader` [`Manifest`] from a parsed [`MetaInfoFile`].
#[cfg(feature = "p2p")]
pub(crate) fn manifest_from_metainfo(
    m: &Model,
    meta: &MetaInfoFile,
    default_segment_size: i64,
) -> Result<Manifest, String> {
    let seg_default = if default_segment_size > 0 {
        default_segment_size
    } else {
        DEFAULT_SEGMENT_SIZE
    };
    let root_name = meta.get_name().unwrap_or_default();
    let (_, raw_files) = meta
        .local_files_to_download_list(Path::new("."))
        .map_err(|e| format!("read peer-to-peer file list: {e}"))?;
    let multi_file = is_multi_file(&raw_files, &root_name);
    let commit = meta
        .get_comment()
        .and_then(|c| extract_commit(&c))
        .unwrap_or_default();

    let mut files = Vec::with_capacity(raw_files.len());
    for fd in &raw_files {
        if fd.is_pad_file() {
            continue;
        }
        let rel = relative_file_path(fd, &root_name, multi_file);
        if is_pad_path(&rel) {
            continue;
        }
        if !Store::valid_rel_path(&rel) {
            return Err(format!(
                "peer-to-peer metadata contains unsafe relative path {rel:?}"
            ));
        }
        let size = i64::try_from(fd.length)
            .map_err(|_| format!("peer-to-peer file {rel:?} size overflows i64"))?;
        let rule_size = m.segment_size_for(&rel);
        let segment_size = if rule_size > 0 {
            rule_size
        } else {
            seg_default
        };
        let pieces_root = fd.pieces_root_hex().unwrap_or_default();
        let sha256 = if size == 0 {
            EMPTY_SHA256.to_string()
        } else {
            String::new()
        };
        files.push(FileManifest {
            path: rel,
            size,
            sha256,
            pieces_root,
            segment_sha256: Vec::new(),
            segment_size,
        });
    }
    if files.is_empty() {
        return Err(format!(
            "peer-to-peer metadata for {} contains no model files",
            m.name
        ));
    }
    let mf = Manifest {
        model: m.name.clone(),
        revision: m.revision.clone(),
        commit,
        files,
    };
    mf.validate()?;
    Ok(mf)
}

/// Determines whether `raw_files` came from a multi-file metadata tree.
#[cfg(feature = "p2p")]
pub(crate) fn is_multi_file(raw_files: &[FileDetails], root_name: &str) -> bool {
    if raw_files.len() > 1 {
        return true;
    }
    let prefix = format!("{}/", root_name.replace('\\', "/").trim_end_matches('/'));
    raw_files
        .first()
        .is_some_and(|f| f.torrent_path.replace('\\', "/").starts_with(&prefix))
}

/// Extracts an explicit hex git commit (`commit:<40-or-64-hex>`) from an optional
/// metadata comment, returning `None` otherwise.
#[cfg(feature = "p2p")]
fn extract_commit(comment: &str) -> Option<String> {
    for tok in comment.split_whitespace() {
        if let Some(hex) = tok.strip_prefix("commit:")
            && (hex.len() == 40 || hex.len() == 64)
            && hex.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Some(hex.to_ascii_lowercase());
        }
    }
    None
}
