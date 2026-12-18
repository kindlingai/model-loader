//! Streaming v2 hybrid peer-to-peer metadata publisher.
//!
//! Generates a standards-compliant v2 hybrid metadata file (BEP 52 + v1
//! compatibility with `.pad/` alignment) and its dual-hash `magnet:` URI in
//! bounded memory (`O(piece_length)`), suitable for multi-hundred-gigabyte
//! model revisions.

#[cfg(feature = "p2p")]
use std::collections::BTreeMap;
#[cfg(feature = "p2p")]
use std::fs::File;
#[cfg(feature = "p2p")]
use std::io::{self, Read};
#[cfg(feature = "p2p")]
use std::path::{Path, PathBuf};

#[cfg(feature = "p2p")]
use sha1::{Digest as Sha1Digest, Sha1};
#[cfg(feature = "p2p")]
use sha2::{Digest as Sha2Digest, Sha256};

#[cfg(feature = "p2p")]
use crate::store::{MERKLE_BLOCK_SIZE, Store, fold_merkle_tree};

/// Default piece length for published model revisions (4 MiB).
pub const DEFAULT_PIECE_LENGTH: usize = 4 << 20;
/// Minimum allowed v2 piece length (16 KiB).
pub const MIN_PIECE_LENGTH: usize = 16 << 10;
/// Maximum recommended piece length (16 MiB).
pub const MAX_PIECE_LENGTH: usize = 16 << 20;

/// Result of publishing a model directory into peer-to-peer metadata.
#[derive(Debug, Clone)]
pub struct PublishedMeta {
    /// Raw bencoded metadata bytes.
    pub bytes: Vec<u8>,
    /// 64-char lowercase hex v2 SHA-256 info-hash.
    pub v2_info_hash: String,
    /// 40-char lowercase hex v1 SHA-1 info-hash.
    pub v1_info_hash: String,
    /// Dual-hash `magnet:?xt=urn:btmh:1220...&xt=urn:btih:...` URI.
    pub magnet: String,
    /// Number of model files indexed.
    pub file_count: usize,
    /// Total model payload size in bytes (excluding alignment padding).
    pub total_bytes: u64,
}

/// Options for [`build_p2p_metadata`].
#[derive(Debug, Clone)]
pub struct PublishOptions {
    /// Root name recorded in the info dictionary (defaults to directory basename).
    pub name: String,
    /// Piece length in bytes (power of two, 16 KiB..=16 MiB).
    pub piece_length: usize,
    /// Optional tracker announce URLs.
    pub trackers: Vec<String>,
    /// Optional comment (e.g. `commit:<40-hex>`).
    pub comment: Option<String>,
}

impl Default for PublishOptions {
    fn default() -> Self {
        Self {
            name: String::new(),
            piece_length: DEFAULT_PIECE_LENGTH,
            trackers: Vec::new(),
            comment: None,
        }
    }
}

/// Builds v2 hybrid peer-to-peer metadata for all regular files under `dir`.
#[cfg(feature = "p2p")]
pub fn build_p2p_metadata(dir: &Path, opts: &PublishOptions) -> Result<PublishedMeta, String> {
    if opts.piece_length < MIN_PIECE_LENGTH
        || opts.piece_length > MAX_PIECE_LENGTH
        || !opts.piece_length.is_power_of_two()
    {
        return Err(format!(
            "piece length {} must be a power of two between {} and {}",
            opts.piece_length, MIN_PIECE_LENGTH, MAX_PIECE_LENGTH
        ));
    }
    let root_name = if opts.name.trim().is_empty() {
        dir.file_name()
            .and_then(|n| n.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("model")
            .to_string()
    } else {
        opts.name.trim().to_string()
    };
    if !Store::valid_model(&root_name) {
        return Err(format!("invalid metadata name {root_name:?}"));
    }

    let mut entries = Vec::new();
    collect_files(dir, dir, &mut entries).map_err(|e| format!("scan {}: {e}", dir.display()))?;
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    if entries.is_empty() {
        return Err(format!("directory {} contains no files", dir.display()));
    }

    let piece_len = opts.piece_length as u64;
    let blocks_per_piece = (opts.piece_length / MERKLE_BLOCK_SIZE).max(1);
    let mut v1_files: Vec<BVal> = Vec::new();
    let mut v1_pieces: Vec<u8> = Vec::new();
    let mut piece_layers: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut file_tree: BTreeMap<String, TreeNode> = BTreeMap::new();
    let mut total_bytes = 0u64;

    let mut buf = vec![0u8; MERKLE_BLOCK_SIZE];
    for (idx, (rel, disk_path)) in entries.iter().enumerate() {
        let md = std::fs::symlink_metadata(disk_path)
            .map_err(|e| format!("stat {}: {e}", disk_path.display()))?;
        if !md.file_type().is_file() {
            return Err(format!("{}: not a regular file", disk_path.display()));
        }
        let len = md.len();
        total_bytes = total_bytes
            .checked_add(len)
            .ok_or_else(|| "total revision size overflows u64".to_string())?;

        let mut f =
            File::open(disk_path).map_err(|e| format!("open {}: {e}", disk_path.display()))?;
        let mut all_leaves: Vec<[u8; 32]> = Vec::new();
        let mut piece_layer_hashes: Vec<[u8; 32]> = Vec::new();
        let mut current_piece_leaves: Vec<[u8; 32]> = Vec::with_capacity(blocks_per_piece);
        let mut v1_hasher = Sha1::new();
        let mut v1_in_piece = 0u64;

        let mut remaining = len;
        while remaining > 0 {
            let want = remaining.min(MERKLE_BLOCK_SIZE as u64) as usize;
            read_exact_retry(&mut f, &mut buf[..want])
                .map_err(|e| format!("read {}: {e}", disk_path.display()))?;
            let leaf: [u8; 32] = Sha256::digest(&buf[..want]).into();
            all_leaves.push(leaf);
            current_piece_leaves.push(leaf);
            v1_hasher.update(&buf[..want]);
            v1_in_piece += want as u64;
            remaining -= want as u64;

            if v1_in_piece == piece_len {
                v1_pieces.extend_from_slice(&v1_hasher.finalize_reset());
                v1_in_piece = 0;
                let mut chunk = std::mem::take(&mut current_piece_leaves);
                piece_layer_hashes.push(fold_merkle_tree(&mut chunk));
            }
        }

        // Pad tail of non-empty file to a piece boundary for v1 hybrid compatibility
        // whenever another file follows (or always when v1_in_piece > 0 and not last).
        let is_last = idx + 1 == entries.len();
        let pad_len = if v1_in_piece > 0 && !is_last {
            piece_len - v1_in_piece
        } else {
            0
        };
        if v1_in_piece > 0 {
            if pad_len > 0 {
                let zeros = [0u8; MERKLE_BLOCK_SIZE];
                let mut left = pad_len;
                while left > 0 {
                    let n = left.min(zeros.len() as u64) as usize;
                    v1_hasher.update(&zeros[..n]);
                    left -= n as u64;
                }
            }
            v1_pieces.extend_from_slice(&v1_hasher.finalize_reset());
            if !current_piece_leaves.is_empty() {
                // Pad partial tail piece leaves to blocks_per_piece with zero hashes per BEP 52
                // only when the file spans multiple pieces.
                if len > piece_len {
                    while current_piece_leaves.len() < blocks_per_piece {
                        current_piece_leaves.push([0u8; 32]);
                    }
                    let mut chunk = std::mem::take(&mut current_piece_leaves);
                    piece_layer_hashes.push(fold_merkle_tree(&mut chunk));
                }
            }
        }

        let pieces_root = if len == 0 {
            None
        } else {
            let root = if len > piece_len {
                let mut layer = piece_layer_hashes.clone();
                let root = fold_merkle_tree(&mut layer);
                let mut flat = Vec::with_capacity(piece_layer_hashes.len() * 32);
                for h in &piece_layer_hashes {
                    flat.extend_from_slice(h);
                }
                piece_layers.insert(root.to_vec(), flat);
                root
            } else {
                fold_merkle_tree(&mut all_leaves)
            };
            Some(root)
        };

        let path_parts: Vec<BVal> = rel
            .split('/')
            .map(|seg| BVal::Bytes(seg.as_bytes().to_vec()))
            .collect();
        let mut fdict = BTreeMap::new();
        fdict.insert(b"length".to_vec(), BVal::Int(len as i64));
        fdict.insert(b"path".to_vec(), BVal::List(path_parts));
        v1_files.push(BVal::Dict(fdict));

        if pad_len > 0 {
            let mut pdict = BTreeMap::new();
            pdict.insert(b"attr".to_vec(), BVal::Bytes(b"p".to_vec()));
            pdict.insert(b"length".to_vec(), BVal::Int(pad_len as i64));
            pdict.insert(
                b"path".to_vec(),
                BVal::List(vec![
                    BVal::Bytes(b".pad".to_vec()),
                    BVal::Bytes(pad_len.to_string().into_bytes()),
                ]),
            );
            v1_files.push(BVal::Dict(pdict));
        }

        insert_tree_file(&mut file_tree, rel, len, pieces_root);
    }

    let mut info = BTreeMap::new();
    info.insert(b"file tree".to_vec(), tree_to_bval(&file_tree));
    info.insert(b"files".to_vec(), BVal::List(v1_files));
    info.insert(b"meta version".to_vec(), BVal::Int(2));
    info.insert(b"name".to_vec(), BVal::Bytes(root_name.as_bytes().to_vec()));
    info.insert(b"piece length".to_vec(), BVal::Int(piece_len as i64));
    info.insert(b"pieces".to_vec(), BVal::Bytes(v1_pieces));

    let info_val = BVal::Dict(info);
    let mut info_encoded = Vec::new();
    encode_bval(&info_val, &mut info_encoded);

    let v2_hash: [u8; 32] = Sha256::digest(&info_encoded).into();
    let v1_hash: [u8; 20] = Sha1::digest(&info_encoded).into();
    let v2_hex = hex::encode(v2_hash);
    let v1_hex = hex::encode(v1_hash);

    let mut root = BTreeMap::new();
    let announce = opts.trackers.first().map(String::as_str).unwrap_or("");
    root.insert(
        b"announce".to_vec(),
        BVal::Bytes(announce.as_bytes().to_vec()),
    );
    if opts.trackers.len() > 1 {
        let tiers = opts
            .trackers
            .iter()
            .map(|t| BVal::List(vec![BVal::Bytes(t.as_bytes().to_vec())]))
            .collect();
        root.insert(b"announce-list".to_vec(), BVal::List(tiers));
    }
    if let Some(comment) = &opts.comment
        && !comment.is_empty()
    {
        root.insert(
            b"comment".to_vec(),
            BVal::Bytes(comment.as_bytes().to_vec()),
        );
    }
    root.insert(b"info".to_vec(), BVal::Raw(info_encoded));
    let mut pl_dict = BTreeMap::new();
    for (k, v) in piece_layers {
        pl_dict.insert(k, BVal::Bytes(v));
    }
    root.insert(b"piece layers".to_vec(), BVal::Dict(pl_dict));

    let mut bytes = Vec::new();
    encode_bval(&BVal::Dict(root), &mut bytes);

    let mut magnet = format!("magnet:?xt=urn:btmh:1220{v2_hex}&xt=urn:btih:{v1_hex}");
    magnet.push_str("&dn=");
    magnet.push_str(&percent_encode_param(&root_name));
    for tr in &opts.trackers {
        magnet.push_str("&tr=");
        magnet.push_str(&percent_encode_param(tr));
    }

    Ok(PublishedMeta {
        bytes,
        v2_info_hash: v2_hex,
        v1_info_hash: v1_hex,
        magnet,
        file_count: entries.len(),
        total_bytes,
    })
}

#[cfg(feature = "p2p")]
fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            let name = entry.file_name();
            if name == ".git" || name == ".pad" {
                continue;
            }
            collect_files(root, &path, out)?;
        } else if ft.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| io::Error::other(e.to_string()))?;
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            if !Store::valid_rel_path(&rel_str) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unsafe relative path {rel_str:?}"),
                ));
            }
            out.push((rel_str, path));
        }
    }
    Ok(())
}

#[cfg(feature = "p2p")]
fn read_exact_retry(f: &mut File, mut buf: &mut [u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match f.read(buf) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF",
                ));
            }
            Ok(n) => buf = &mut buf[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(feature = "p2p")]
enum TreeNode {
    Dir(BTreeMap<String, TreeNode>),
    File {
        length: u64,
        pieces_root: Option<[u8; 32]>,
    },
}

#[cfg(feature = "p2p")]
fn insert_tree_file(
    root: &mut BTreeMap<String, TreeNode>,
    rel: &str,
    length: u64,
    pieces_root: Option<[u8; 32]>,
) {
    let parts: Vec<&str> = rel.split('/').collect();
    let mut cur = root;
    for seg in &parts[..parts.len() - 1] {
        let node = cur
            .entry((*seg).to_string())
            .or_insert_with(|| TreeNode::Dir(BTreeMap::new()));
        let TreeNode::Dir(sub) = node else {
            return;
        };
        cur = sub;
    }
    if let Some(last) = parts.last() {
        cur.insert(
            (*last).to_string(),
            TreeNode::File {
                length,
                pieces_root,
            },
        );
    }
}

#[cfg(feature = "p2p")]
fn tree_to_bval(map: &BTreeMap<String, TreeNode>) -> BVal {
    let mut dict = BTreeMap::new();
    for (k, node) in map {
        let val = match node {
            TreeNode::Dir(sub) => tree_to_bval(sub),
            TreeNode::File {
                length,
                pieces_root,
            } => {
                let mut attrs = BTreeMap::new();
                attrs.insert(b"length".to_vec(), BVal::Int(*length as i64));
                if let Some(root) = pieces_root {
                    attrs.insert(b"pieces root".to_vec(), BVal::Bytes(root.to_vec()));
                }
                let mut file_entry = BTreeMap::new();
                file_entry.insert(Vec::new(), BVal::Dict(attrs));
                BVal::Dict(file_entry)
            }
        };
        dict.insert(k.as_bytes().to_vec(), val);
    }
    BVal::Dict(dict)
}

#[cfg(feature = "p2p")]
enum BVal {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<BVal>),
    Dict(BTreeMap<Vec<u8>, BVal>),
    Raw(Vec<u8>),
}

#[cfg(feature = "p2p")]
fn encode_bval(v: &BVal, out: &mut Vec<u8>) {
    match v {
        BVal::Int(n) => {
            out.push(b'i');
            out.extend_from_slice(n.to_string().as_bytes());
            out.push(b'e');
        }
        BVal::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        BVal::List(items) => {
            out.push(b'l');
            for item in items {
                encode_bval(item, out);
            }
            out.push(b'e');
        }
        BVal::Dict(map) => {
            out.push(b'd');
            for (k, val) in map {
                out.extend_from_slice(k.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(k);
                encode_bval(val, out);
            }
            out.push(b'e');
        }
        BVal::Raw(raw) => out.extend_from_slice(raw),
    }
}

#[cfg(feature = "p2p")]
fn percent_encode_param(s: &str) -> String {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    const SET: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    utf8_percent_encode(s, SET).to_string()
}
