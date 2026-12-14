//! Port of `contract_test.go`: what a consumer reads of the store, with no
//! model-loader code and no network. The consumer helpers (Go's
//! `consumerRead`, `consumerComplete`, `consumerVerified`) are in
//! `testutil`, as `small_test` uses them too.

use crate::store::FileAt;
use std::collections::BTreeMap;

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::testutil::*;
use crate::catalog::{FileRanges, Model, Pieces, Selection, Source, SourceType};
use crate::server::{Reply, STATE_PARTIAL, STATE_READY};
use crate::source;
use crate::store::Store;

/// Go's `fakeHub`: a Hugging Face Hub with one commit per repo. Its tree
/// and files answer only at the commit, so a fetch by branch or tag fails.
pub(super) async fn fake_hub(
    commit: &str,
    repos: Vec<(&str, BTreeMap<String, Vec<u8>>)>,
) -> TestServer {
    let commit = commit.to_string();
    let repos: Vec<(String, BTreeMap<String, Vec<u8>>)> =
        repos.into_iter().map(|(r, f)| (r.to_string(), f)).collect();
    serve(handler(move |req| {
        let path = req.uri.path().to_string();
        let range = req.header("Range");
        let mut out = Reply::not_found();
        for (repo, files) in &repos {
            if let Some(rev) = path.strip_prefix(&format!("/api/models/{repo}/revision/"))
                && !rev.is_empty()
            {
                out = reply(200, format!("{{\"sha\":{}}}", serde_json::json!(commit)));
                break;
            }
            if path == format!("/api/models/{repo}/tree/{commit}") {
                let entries: Vec<serde_json::Value> = files
                    .iter()
                    .map(|(p, c)| {
                        serde_json::json!({
                            "type": "file", "path": p, "size": 1,
                            "lfs": {"oid": sha_hex(c), "size": c.len()},
                        })
                    })
                    .collect();
                out = reply(200, format!("{}\n", serde_json::Value::from(entries)));
                break;
            }
            let p = path.strip_prefix(&format!("/{repo}/resolve/{commit}/"));
            if let Some(content) = p.and_then(|p| files.get(p)) {
                let (mut start, mut end) = (0usize, content.len() - 1);
                let mut status = 200;
                if !range.is_empty() {
                    let spec = range.trim_start_matches("bytes=");
                    let (a, b) = spec.split_once('-').unwrap_or((spec, ""));
                    start = a.parse().unwrap_or(0);
                    if !b.is_empty() {
                        end = b.parse().unwrap_or(0);
                    }
                    status = 206;
                }
                let mut r = reply(status, content[start..=end].to_vec());
                if status == 206 {
                    r.set_header(
                        "Content-Range",
                        &format!("bytes {start}-{end}/{}", content.len()),
                    );
                }
                out = r;
                break;
            }
        }
        Box::pin(async move { out })
    }))
    .await
}

pub(super) fn hf_model(name: &str, revision: &str, repo: &str) -> Model {
    Model {
        name: name.into(),
        revision: revision.into(),
        source: Source {
            kind: SourceType::HuggingFace,
            repo: repo.into(),
            ..Source::default()
        },
        ..Model::default()
    }
}

/// A root fetches a whole model by branch and part of another by tag from
/// the Hub. With the Hub gone and only the store's files to read, a
/// consumer finds the commit each revision resolved to, that the whole
/// model is complete, and which ranges of the partial one are verified,
/// and reads them at their offsets.
#[tokio::test(flavor = "multi_thread")]
async fn store_contract_offline() {
    let _c = chunk1();
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
    let (weights, part) = (pattern(100, b'w'), pattern(100, b'p'));
    let hub = fake_hub(
        COMMIT,
        vec![
            (
                "org/full",
                BTreeMap::from([
                    ("config.json".to_string(), br#"{"a":1}"#.to_vec()),
                    ("w.bin".to_string(), weights.clone()),
                ]),
            ),
            (
                "org/part",
                BTreeMap::from([("experts.bin".to_string(), part.clone())]),
            ),
        ],
    )
    .await;
    let full = hf_model("full", "main", "org/full");
    let partial = hf_model("part", "v1", "org/part");

    let dir = temp_dir();
    let st = Store::open(dir.path()).expect("open store");
    let mut c = config(
        "nas",
        &["root"],
        &st,
        vec![full, partial],
        Selection {
            wanted: vec!["full".into()],
            partial: vec![Pieces {
                model: "part".into(),
                ranges: vec![FileRanges {
                    path: "experts.bin".into(),
                    ranges: vec![br(25, 10)],
                }],
                ..Pieces::default()
            }],
            ..Selection::default()
        },
        static_peers(&[]),
    );
    c.segment_size = 10;
    c.sources = source::Registry::routed_to(&hub.url);
    let d = Daemon::new(c);
    d.reconcile(&CancellationToken::new())
        .await
        .expect("Reconcile");
    for ms in d.status().models {
        let want = match ms.model.as_str() {
            "full" => STATE_READY,
            "part" => STATE_PARTIAL,
            _ => "",
        };
        assert_eq!(
            ms.state, want,
            "{}: state {:?}, want {want:?} ({})",
            ms.model, ms.state, ms.error
        );
    }
    hub.close();

    let (mf, files) = consumer_read(dir.path(), "full", "main");
    assert_eq!(mf.commit, COMMIT, "full@main commit");
    assert!(
        consumer_complete(&mf, &files),
        "full@main not complete: {files:?}"
    );
    let got = std::fs::read(dir.path().join("models/full/main/w.bin")).unwrap_or_default();
    assert!(got == weights, "full@main w.bin does not match the origin");

    let (mf, files) = consumer_read(dir.path(), "part", "v1");
    assert_eq!(mf.commit, COMMIT, "part@v1 commit");
    assert!(
        !consumer_complete(&mf, &files),
        "part@v1 complete, want only its range"
    );
    for (off, n, want) in [
        (25, 10, true),
        (20, 20, true),
        (0, 10, false),
        (35, 10, false),
        (80, 5, false),
    ] {
        assert_eq!(
            consumer_verified(&mf, &files, "experts.bin", off, n),
            want,
            "part@v1 experts.bin [{off}, +{n}) verified"
        );
    }
    let f = std::fs::File::open(dir.path().join("models/part/v1/experts.bin")).expect("open");
    let mut got = [0u8; 10];
    let r = f.read_exact_at(&mut got, 25);
    assert!(
        r.is_ok() && got[..] == part[25..35],
        "part@v1 experts.bin at 25 = {got:?}, {r:?}; want {:?}",
        &part[25..35]
    );
    let size = f.metadata().expect("stat").len();
    assert_eq!(
        size,
        part.len() as u64,
        "part@v1 experts.bin size, want its full size"
    );
}
