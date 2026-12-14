//! Resolves a node's desired models (from its selection file and consumer
//! requests) into the concrete segments of each file it must fetch and keep.
//! A whole model needs every segment of every file; a partial selection needs
//! whole files and byte ranges rounded out to whole segments, so the
//! manifest's segment hashes still verify every byte held.

use std::collections::BTreeMap;
use std::fmt;

use crate::catalog::{Catalog, Model, Pieces, Selection, match_path};
use crate::store::{FileManifest, Manifest, RangeCheck, RevisionState};

/// An error from [`from_selection`] or [`resolve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

/// One catalog model revision a node must hold, whole or in part.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Want {
    /// The catalog model.
    pub model: Model,
    /// Every file of the revision.
    pub whole: bool,
    /// The parts of the revision wanted. When `whole` they add nothing to
    /// fetch, but their consumer checksums still apply.
    pub pieces: Vec<Pieces>,
    /// The highest priority of the requests that want it; models start in
    /// its order.
    pub priority: i64,
}

/// Identifies a model revision, as `name@revision`.
pub fn key(name: &str, revision: &str) -> String {
    format!("{name}@{revision}")
}

/// The wants `s` names, in catalog order. A model that `s.wanted` matches
/// is whole, whatever `s.partial` says about it. For a partial entry that
/// names no catalog model it returns an error alongside the wants for every
/// other entry (Go returns both).
pub fn from_selection(c: &Catalog, s: &Selection) -> (Vec<Want>, Option<Error>) {
    let mut out = Vec::new();
    let mut named = vec![false; s.partial.len()];
    for m in &c.models {
        let mut w = Want {
            model: m.clone(),
            whole: s.matches(&m.name),
            ..Want::default()
        };
        for (i, p) in s.partial.iter().enumerate() {
            if p.names(m) {
                named[i] = true;
                w.pieces.push(p.clone());
            }
        }
        if w.whole || !w.pieces.is_empty() {
            out.push(w);
        }
    }
    let err = named.iter().position(|ok| !ok).map(|i| {
        let p = &s.partial[i];
        Error(format!(
            "selection: partial entry {i}: no catalog model {}",
            key(&p.model, &p.revision)
        ))
    });
    (out, err)
}

/// The part of one revision a [`Want`] resolves to, against its manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Need {
    /// The Want named the whole revision.
    pub whole: bool,
    /// What is needed of each file, by manifest path. A file with no entry
    /// is not needed.
    pub files: BTreeMap<String, FileNeed>,
}

/// What is needed of one file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileNeed {
    /// The whole file, checked against its whole-file sha256.
    pub whole: bool,
    /// `segments[i]` is true when segment i is needed. Every segment is
    /// needed when `whole`.
    pub segments: Vec<bool>,
    /// The consumer's checksums for ranges of the file.
    pub checks: Vec<RangeCheck>,
}

/// Works out which segments of which files `w` needs, from manifest `m`.
/// Fails for a range that names a file `m` does not have, or that runs past
/// the end of its file.
pub fn resolve(m: &Manifest, w: &Want) -> Result<Need, Error> {
    m.validate().map_err(Error)?;
    let k = key(&m.model, &m.revision);
    let mut n = Need {
        whole: w.whole,
        files: BTreeMap::new(),
    };
    for fm in &m.files {
        if w.whole || whole_file(&w.pieces, &fm.path) {
            n.files.insert(fm.path.clone(), whole_need(fm));
        }
    }
    for p in &w.pieces {
        for fr in &p.ranges {
            let Some(fm) = m.find(&fr.path) else {
                return Err(Error(format!("{k}: no file {}", fr.path)));
            };
            let fn_ = n.files.entry(fm.path.clone()).or_insert_with(|| FileNeed {
                segments: vec![false; fm.num_segments()],
                ..FileNeed::default()
            });
            // A whole file needs every segment already; a range in it adds
            // only its checksum.
            for r in &fr.ranges {
                if r.offset < 0 || r.length <= 0 {
                    return Err(Error(format!(
                        "{k}: {}: range offset {} length {} is outside the file's segments",
                        fm.path, r.offset, r.length
                    )));
                }
                let Some(end) = r.offset.checked_add(r.length) else {
                    return Err(Error(format!(
                        "{k}: {}: range offset {} length {} runs past the file's {} bytes",
                        fm.path, r.offset, r.length, fm.size
                    )));
                };
                if end > fm.size {
                    return Err(Error(format!(
                        "{k}: {}: range offset {} length {} runs past the file's {} bytes",
                        fm.path, r.offset, r.length, fm.size
                    )));
                }
                let (first, last) = (segment_index(fm, r.offset), segment_index(fm, end - 1));
                let nsegs = fn_.segments.len() as i64;
                if first < 0 || last >= nsegs {
                    return Err(Error(format!(
                        "{k}: {}: range offset {} length {} is outside the file's segments",
                        fm.path, r.offset, r.length
                    )));
                }
                for i in first..=last {
                    fn_.segments[i as usize] = true;
                }
                if !r.xxh64.is_empty() {
                    let sum = r
                        .checksum()
                        .map_err(|e| Error(format!("{k}: {}: {e}", fm.path)))?;
                    fn_.checks.push(RangeCheck {
                        offset: r.offset,
                        length: r.length,
                        xxh64: sum,
                    });
                }
            }
        }
    }
    Ok(n)
}

/// Segment index for a non-negative byte offset.
fn segment_index(fm: &FileManifest, off: i64) -> i64 {
    if fm.segment_size <= 0 {
        return 0;
    }
    off / fm.segment_size
}

fn whole_need(fm: &FileManifest) -> FileNeed {
    FileNeed {
        whole: true,
        segments: vec![true; fm.num_segments()],
        checks: Vec::new(),
    }
}

/// Whether any of `ps` names the file at `path` whole.
fn whole_file(ps: &[Pieces], path: &str) -> bool {
    ps.iter()
        .any(|p| !matches_any(&p.exclude, path) && (p.all_files() || matches_any(&p.include, path)))
}

fn matches_any(globs: &[String], path: &str) -> bool {
    globs.iter().any(|g| match_path(g, path))
}

impl Need {
    /// The size of every needed segment.
    pub fn bytes(&self, m: &Manifest) -> i64 {
        let mut total = 0;
        for fm in &m.files {
            if let Some(fn_) = self.files.get(&fm.path) {
                for (i, &need) in fn_.segments.iter().enumerate() {
                    if need {
                        let (start, end) = fm.segment_bounds(i);
                        total += end - start;
                    }
                }
            }
        }
        total
    }

    /// The size of every needed segment `rs` holds.
    pub fn bytes_done(&self, m: &Manifest, rs: &RevisionState) -> i64 {
        let mut total = 0;
        for fm in &m.files {
            let Some(fn_) = self.files.get(&fm.path) else {
                continue;
            };
            total += rs.view(fm, |fs| {
                let mut sum = 0;
                for (i, &need) in fn_.segments.iter().enumerate() {
                    if need && fs.segments_done.get(i).copied().unwrap_or(false) {
                        let (start, end) = fm.segment_bounds(i);
                        sum += end - start;
                    }
                }
                sum
            });
        }
        total
    }

    /// Whether `rs` holds everything this needs: every needed segment
    /// verified, and every whole file checked against its sha256.
    pub fn satisfied(&self, m: &Manifest, rs: &RevisionState) -> bool {
        for fm in &m.files {
            let Some(fn_) = self.files.get(&fm.path) else {
                continue;
            };
            let ok = rs.view(fm, |fs| {
                if fs.complete {
                    return true;
                }
                if fn_.whole {
                    return false;
                }
                let mut all = fs.segments_done.len() == fm.num_segments();
                for (i, &need) in fn_.segments.iter().enumerate() {
                    let held = fs.segments_done.get(i).copied().unwrap_or(false);
                    if need && !held {
                        return false;
                    }
                    all = all && held;
                }
                // Every segment is held, so the file must pass its
                // whole-file check before it counts; a failed or unfinished
                // check is not hidden behind the segments that are held.
                !all
            });
            if !ok {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, MutexGuard, PoisonError};

    use super::*;
    use crate::catalog::{ByteRange, FileRanges};
    use crate::store::{DEFAULT_SEGMENT_SIZE, set_chunk_size};

    static CHUNK_LOCK: Mutex<()> = Mutex::new(());

    /// Go's `TestMain`: per-segment bookkeeping (a chunk of one segment)
    /// for the tiny segments these tests use, until dropped.
    struct ChunkOne(#[allow(dead_code)] MutexGuard<'static, ()>);

    impl Drop for ChunkOne {
        fn drop(&mut self) {
            set_chunk_size(DEFAULT_SEGMENT_SIZE);
        }
    }

    fn chunk_one() -> ChunkOne {
        let g = CHUNK_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        set_chunk_size(1);
        ChunkOne(g)
    }

    fn file(path: &str, size: i64, sums: &[&str]) -> FileManifest {
        FileManifest {
            path: path.into(),
            size,
            segment_size: 100,
            segment_sha256: sums.iter().map(|s| s.to_string()).collect(),
            ..FileManifest::default()
        }
    }

    fn test_manifest() -> Manifest {
        Manifest {
            model: "glm".into(),
            revision: "r1".into(),
            files: vec![
                file("config.json", 10, &["c"]),
                file("dense/a.safetensors", 250, &["a0", "a1", "a2"]),
                file("dense/vision-0.safetensors", 150, &["v0", "v1"]),
                file(
                    "experts/e.safetensors",
                    500,
                    &["e0", "e1", "e2", "e3", "e4"],
                ),
                file("empty.txt", 0, &[]),
            ],
            ..Manifest::default()
        }
    }

    fn strs(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn br(offset: i64, length: i64) -> ByteRange {
        ByteRange {
            offset,
            length,
            ..ByteRange::default()
        }
    }

    fn fr(path: &str, ranges: Vec<ByteRange>) -> FileRanges {
        FileRanges {
            path: path.into(),
            ranges,
        }
    }

    fn partial(p: Pieces) -> Want {
        Want {
            pieces: vec![p],
            ..Want::default()
        }
    }

    fn segments(n: &Need, path: &str) -> Vec<bool> {
        n.files
            .get(path)
            .map(|f| f.segments.clone())
            .unwrap_or_default()
    }

    #[test]
    fn resolve_whole() {
        let _c = chunk_one();
        let m = test_manifest();
        let n = resolve(
            &m,
            &Want {
                whole: true,
                ..Want::default()
            },
        )
        .unwrap();
        assert!(
            n.files.len() == m.files.len() && n.bytes(&m) == m.total_size(),
            "whole need = {} files, {} bytes; want every file",
            n.files.len(),
            n.bytes(&m)
        );
    }

    #[test]
    fn resolve_globs_and_ranges() {
        let _c = chunk_one();
        let m = test_manifest();
        let w = partial(Pieces {
            model: "glm".into(),
            include: strs(&["*.json", "dense/**"]),
            exclude: strs(&["dense/vision-*"]),
            ranges: vec![fr(
                "experts/e.safetensors",
                vec![
                    br(10, 5),   // inside segment 0
                    br(290, 20), // straddles segments 2 and 3
                ],
            )],
            ..Pieces::default()
        });
        let n = resolve(&m, &w).unwrap();
        assert!(
            n.files.get("config.json").is_some_and(|f| f.whole),
            "config.json: {:?}, want whole",
            n.files.get("config.json")
        );
        assert!(
            n.files.get("dense/a.safetensors").is_some_and(|f| f.whole),
            "dense/a.safetensors: {:?}, want whole",
            n.files.get("dense/a.safetensors")
        );
        assert!(
            !n.files.contains_key("dense/vision-0.safetensors"),
            "dense/vision-0.safetensors: want excluded"
        );
        assert!(
            !n.files.contains_key("empty.txt"),
            "empty.txt: matched no include glob, want not needed"
        );
        assert_eq!(
            segments(&n, "experts/e.safetensors"),
            vec![true, false, true, true, false],
            "ranges round out to whole segments"
        );
        assert!(
            !n.files["experts/e.safetensors"].whole,
            "experts/e.safetensors: want partial, not whole"
        );
        assert_eq!(n.bytes(&m), 10 + 250 + 300);
    }

    // With no include and no ranges, a partial entry names every file but
    // its excludes; a ranged file is never excluded.
    #[test]
    fn resolve_exclude_only() {
        let _c = chunk_one();
        let m = test_manifest();
        let n = resolve(
            &m,
            &partial(Pieces {
                model: "glm".into(),
                exclude: strs(&["dense/vision-*", "experts/**"]),
                ..Pieces::default()
            }),
        )
        .unwrap();
        let got: Vec<&str> = m
            .files
            .iter()
            .filter(|fm| n.files.contains_key(&fm.path))
            .map(|fm| fm.path.as_str())
            .collect();
        assert_eq!(got, ["config.json", "dense/a.safetensors", "empty.txt"]);

        let n = resolve(
            &m,
            &partial(Pieces {
                model: "glm".into(),
                include: strs(&["*.json"]),
                exclude: strs(&["experts/**"]),
                ranges: vec![fr("experts/e.safetensors", vec![br(0, 1)])],
                ..Pieces::default()
            }),
        )
        .unwrap();
        assert!(
            n.files.contains_key("experts/e.safetensors"),
            "a ranged file must not be excluded"
        );
    }

    #[test]
    fn resolve_rejects_bad_ranges() {
        let _c = chunk_one();
        let m = test_manifest();
        for (name, r) in [
            ("missing file", fr("nope", vec![br(0, 1)])),
            ("past the end", fr("config.json", vec![br(5, 6)])),
            ("zero-len file", fr("empty.txt", vec![br(0, 1)])),
            (
                "small negative offset",
                fr("experts/e.safetensors", vec![br(-50, 100)]),
            ),
            (
                "zero length on non-empty file",
                fr("experts/e.safetensors", vec![br(0, 0)]),
            ),
            (
                "negative length",
                fr("experts/e.safetensors", vec![br(10, -5)]),
            ),
            (
                "i64 overflow",
                fr("experts/e.safetensors", vec![br(i64::MAX, 10)]),
            ),
        ] {
            let res = resolve(
                &m,
                &partial(Pieces {
                    model: "glm".into(),
                    ranges: vec![r],
                    ..Pieces::default()
                }),
            );
            assert!(res.is_err(), "{name}: Resolve: want an error");
        }
    }

    #[test]
    fn need_satisfied() {
        let _c = chunk_one();
        let m = test_manifest();
        let w = partial(Pieces {
            model: "glm".into(),
            include: strs(&["config.json"]),
            ranges: vec![fr("experts/e.safetensors", vec![br(0, 1), br(450, 1)])],
            ..Pieces::default()
        });
        let n = resolve(&m, &w).unwrap();
        let rs = RevisionState::new(&m);
        assert!(!n.satisfied(&m, &rs), "Satisfied with nothing held");
        let mut e = rs.file_state(&m.files[3]);
        e.segments_done[0] = true;
        e.segments_done[4] = true;
        rs.set_file_state(e);
        assert!(
            !n.satisfied(&m, &rs),
            "Satisfied without the whole file config.json"
        );
        let mut c = rs.file_state(&m.files[0]);
        c.segments_done[0] = true;
        rs.set_file_state(c.clone());
        assert!(
            !n.satisfied(&m, &rs),
            "a whole file needs its whole-file check, not just its segments"
        );
        c.complete = true;
        rs.set_file_state(c);
        assert!(
            n.satisfied(&m, &rs),
            "not Satisfied with every needed piece held"
        );
        assert_eq!(n.bytes_done(&m, &rs), 10 + 100 + 100);
    }

    #[test]
    fn from_selection_wants() {
        let _c = chunk_one();
        let model = |name: &str, rev: &str| Model {
            name: name.into(),
            revision: rev.into(),
            ..Model::default()
        };
        let c = Catalog {
            models: vec![model("glm", "r1"), model("glm", "r2"), model("small", "r1")],
        };
        let mut s = Selection {
            wanted: strs(&["small"]),
            partial: vec![
                Pieces {
                    model: "glm".into(),
                    revision: "r2".into(),
                    include: strs(&["*.json"]),
                    ..Pieces::default()
                },
                Pieces {
                    model: "small".into(),
                    include: strs(&["*.json"]),
                    ..Pieces::default()
                },
            ],
            ..Selection::default()
        };
        let (ws, err) = from_selection(&c, &s);
        assert!(err.is_none(), "{err:?}");
        assert!(
            ws.len() == 2
                && ws[0].model.revision == "r2"
                && !ws[0].whole
                && ws[0].pieces.len() == 1
                && ws[1].whole
                && ws[1].pieces.len() == 1,
            "wants = {ws:?}"
        );

        s.partial.push(Pieces {
            model: "glm".into(),
            revision: "r9".into(),
            ..Pieces::default()
        });
        let (ws, err) = from_selection(&c, &s);
        assert!(
            err.as_ref()
                .is_some_and(|e| e.to_string().contains("glm@r9")),
            "err = {err:?}, want one naming glm@r9"
        );
        assert_eq!(
            ws.len(),
            2,
            "an unknown entry must not drop the others: {ws:?}"
        );
    }

    // A ranged file with every segment held but its whole-file check not
    // passed is not satisfied, so a failed check is not hidden on the next
    // pass.
    #[test]
    fn need_satisfied_ranged_file_all_held() {
        let _c = chunk_one();
        let m = test_manifest();
        let n = resolve(
            &m,
            &partial(Pieces {
                model: "glm".into(),
                ranges: vec![fr("dense/vision-0.safetensors", vec![br(0, 1)])],
                ..Pieces::default()
            }),
        )
        .unwrap();
        let rs = RevisionState::new(&m);
        let mut fs = rs.file_state(&m.files[2]);
        fs.segments_done[0] = true;
        rs.set_file_state(fs.clone());
        assert!(
            n.satisfied(&m, &rs),
            "not Satisfied with the one needed segment held"
        );
        fs.segments_done[1] = true;
        rs.set_file_state(fs.clone());
        assert!(
            !n.satisfied(&m, &rs),
            "Satisfied with every segment held but no whole-file check"
        );
        fs.complete = true;
        rs.set_file_state(fs);
        assert!(n.satisfied(&m, &rs), "not Satisfied once complete");
    }

    // Rust-only: Go's SegmentIndex goes negative for a negative offset, and
    // Resolve rejects it; the error texts are Go's.
    #[test]
    fn resolve_error_texts() {
        let _c = chunk_one();
        let m = test_manifest();
        let err = |r: FileRanges| {
            resolve(
                &m,
                &partial(Pieces {
                    model: "glm".into(),
                    ranges: vec![r],
                    ..Pieces::default()
                }),
            )
            .unwrap_err()
            .to_string()
        };
        assert_eq!(err(fr("nope", vec![br(0, 1)])), "glm@r1: no file nope");
        assert_eq!(
            err(fr("config.json", vec![br(5, 6)])),
            "glm@r1: config.json: range offset 5 length 6 runs past the file's 10 bytes"
        );
        assert_eq!(
            err(fr("experts/e.safetensors", vec![br(-150, 200)])),
            "glm@r1: experts/e.safetensors: range offset -150 length 200 is outside the file's segments"
        );
        assert_eq!(
            err(fr("empty.txt", vec![br(0, 0)])),
            "glm@r1: empty.txt: range offset 0 length 0 is outside the file's segments"
        );
        assert_eq!(key("glm", "r1"), "glm@r1");
    }
}
