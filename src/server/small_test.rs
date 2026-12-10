//! Port of `small_test.go`.

use std::os::unix::fs::FileExt;

use sha2::{Digest, Sha256};

use super::testutil::{fake, record, with_chunk};
use super::*;
use crate::store::{FileManifest, Manifest, RevisionState, Store, TRUST_ORIGIN, hash_segments};

/// A request of several whole small segments is answered with a sha256 and
/// a trust for each, from the side file; one not aligned to segments gets
/// none.
#[tokio::test]
async fn blob_claims_run() {
    let _c = with_chunk(1 << 20);
    let d = tempfile::tempdir().unwrap();
    let st = Store::open(d.path()).unwrap();
    const SEG: usize = 4 << 10;
    let content = "abcdefgh".repeat(8 * SEG / 8).into_bytes();
    let fm = FileManifest {
        path: "w".into(),
        size: content.len() as i64,
        segment_size: SEG as i64,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    st.save_manifest(&m).unwrap();
    let f = st.ensure_file("m", "r1", &fm).unwrap();
    f.write_all_at(&content, 0).unwrap();
    let sums = hash_segments(&f, &fm, 0, 8).unwrap();
    drop(f);
    st.write_segment_hashes("m", "r1", &fm, 0, &sums).unwrap();
    let rs = RevisionState::new(&m);
    for i in 0..8 {
        rs.mark_segment(&fm, i, "", TRUST_ORIGIN);
    }
    st.save_state(&rs).unwrap();
    let srv = Server::new(st, fake());

    let (code, h, _) = record(
        &srv,
        "GET",
        "/blob/m/r1/w",
        &[("Range", "bytes=8192-20479")],
    )
    .await; // segments 2-4
    assert_eq!(code, 206);
    let got: Vec<String> = h[HEADER_SEGMENT_SHA256]
        .to_str()
        .unwrap()
        .split(',')
        .map(str::to_string)
        .collect();
    assert!(
        got.len() == 3 && got[0] == hex::encode(sums[2]) && got[2] == hex::encode(sums[4]),
        "claims {got:?}"
    );
    assert_eq!(h[HEADER_SEGMENT_TRUST], "origin,origin,origin");

    let (_, h, _) = record(
        &srv,
        "GET",
        "/blob/m/r1/w",
        &[("Range", "bytes=8193-20479")],
    )
    .await;
    assert!(
        !h.contains_key(HEADER_SEGMENT_SHA256),
        "a range not aligned to segments got claims"
    );
    let want = Sha256::digest(&content[2 * SEG..3 * SEG]);
    assert_eq!(
        got[0],
        hex::encode(want),
        "claim is not the segment's sha256"
    );
}

// A bitmap decodes whether its base64 is plain, JSON-escaped or broken
// into lines, as Go's encoding/json reads a []byte.
#[test]
fn segments_bits_decode() {
    let want: Vec<u8> = (0..=255).collect();
    let plain = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &want);
    assert!(plain.contains('/'), "test needs a '/' to escape");
    let escaped = plain.replace('/', "\\/");
    let lines = format!("{}\\r\\n{}", &plain[..76], &plain[76..]);
    for b64 in [plain.clone(), escaped, lines] {
        let json = format!(r#"{{"segments":2048,"bits":"{b64}"}}"#);
        let fs: FileSegments = serde_json::from_str(&json).expect(&json);
        assert_eq!(fs.bits.as_deref(), Some(&want[..]), "{json}");
    }
    let fs: FileSegments = serde_json::from_str(r#"{"segments":1,"bits":null}"#).unwrap();
    assert_eq!(fs.bits, None);
}
