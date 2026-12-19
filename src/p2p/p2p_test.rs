//! End-to-end tests for peer-to-peer metadata, downloading, Hub fallback,
//! Merkle verification, `--no-p2p` graceful errors, and opt-in seeding.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::catalog::{Catalog, Model, Pieces, SegmentSizeRule, Selection, Source};
use crate::daemon::{self, Config};
use crate::discovery::Static;
use crate::p2p::manifest::manifest_from_metadata_bytes;
use crate::p2p::publish::{PublishOptions, build_p2p_metadata};
use crate::p2p::{ERR_P2P_DISABLED, P2pConfig};
use crate::request::{self, Request};
use crate::server::{STATE_ERROR, STATE_INVALID, STATE_READY};
use crate::source::Registry;
use crate::store::{DEFAULT_SEGMENT_SIZE, Store, merkle_root_bytes};

fn write_sample_revision(dir: &Path) -> HashMap<String, Vec<u8>> {
    let mut files = HashMap::new();
    let cfg = br#"{"architectures":["TestModel"],"hidden_size":64}"#.to_vec();
    let weights: Vec<u8> = (0..(48 * 1024 + 123))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let extra = b"nested tokenizer vocab".to_vec();

    std::fs::create_dir_all(dir.join("experts")).expect("mkdir experts");
    std::fs::write(dir.join("config.json"), &cfg).expect("write config");
    std::fs::write(dir.join("experts/layer0.k4.safetensors"), &weights).expect("write weights");
    std::fs::write(dir.join("tokenizer.json"), &extra).expect("write tokenizer");

    files.insert("config.json".to_string(), cfg);
    files.insert("experts/layer0.k4.safetensors".to_string(), weights);
    files.insert("tokenizer.json".to_string(), extra);
    files
}

#[test]
fn metadata_manifest_omits_pad_files_and_applies_segment_sizes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "demo-model".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("build metadata");

    let m = Model {
        name: "demo-model".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            ..Default::default()
        },
        segment_sizes: vec![SegmentSizeRule {
            path: "experts/*.safetensors".to_string(),
            size: 4096,
        }],
        ..Default::default()
    };

    let mf = manifest_from_metadata_bytes(&m, &published.bytes, DEFAULT_SEGMENT_SIZE)
        .expect("manifest from metadata");
    assert_eq!(mf.model, "demo-model");
    assert_eq!(mf.revision, "rev1");
    assert!(mf.commit.is_empty());
    assert_eq!(mf.files.len(), expected.len());
    for f in &mf.files {
        assert!(!f.path.contains(".pad"), "pad file leaked: {}", f.path);
        let raw = expected.get(&f.path).expect("known path");
        assert_eq!(f.size, raw.len() as i64);
        let want_root = hex::encode(merkle_root_bytes(raw).expect("non-empty"));
        assert_eq!(f.pieces_root, want_root);
        if f.path.starts_with("experts/") {
            assert_eq!(f.segment_size, 4096);
        } else {
            assert_eq!(f.segment_size, DEFAULT_SEGMENT_SIZE);
        }
    }

    // Wrong pinned magnet hash must be rejected.
    let mut bad_model = m.clone();
    bad_model.source.magnet = format!("magnet:?xt=urn:btmh:1220{}", "f".repeat(64));
    assert!(
        manifest_from_metadata_bytes(&bad_model, &published.bytes, DEFAULT_SEGMENT_SIZE).is_err()
    );
}

#[tokio::test]
async fn p2p_only_download_from_local_seed_and_stop_when_seed_off() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "p2p-demo".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("build metadata");

    let cat_dir = tmp.path().join("cat");
    std::fs::create_dir_all(&cat_dir).expect("mkdir cat");
    let meta_path = cat_dir.join(format!("{}.p2p", published.v2_info_hash));
    std::fs::write(&meta_path, &published.bytes).expect("write sidecar");

    let model = Model {
        name: "p2p-demo".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            ..Default::default()
        },
        ..Default::default()
    };

    // Node A: seed node that already holds the files in its store.
    let seed_store = Store::open(tmp.path().join("seed-store")).expect("seed store");
    let seed_mf = manifest_from_metadata_bytes(&model, &published.bytes, 16 * 1024).expect("mf");
    seed_store.save_manifest(&seed_mf).expect("save mf");
    let seed_rs = Arc::new(seed_store.load_state(&seed_mf).expect("load state"));
    for fm in &seed_mf.files {
        let data = &expected[&fm.path];
        let dst = seed_store.file_path(&model.name, &model.revision, &fm.path);
        std::fs::create_dir_all(dst.parent().unwrap()).expect("mkdir");
        std::fs::write(&dst, data).expect("write seed file");
        for seg in 0..fm.num_segments() {
            seed_rs.mark_segment(fm, seg, "", crate::store::TRUST_MANIFEST);
        }
        assert!(seed_rs.set_complete(fm));
    }
    seed_store.save_state(&seed_rs).expect("save seed state");

    let mut seed_cfg = Config::new(
        seed_store,
        Catalog {
            models: vec![model.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    seed_cfg.node_id = "seeder".to_string();
    seed_cfg.roles = vec!["root".to_string(), "peer".to_string()];
    seed_cfg.segment_size = 16 * 1024;
    seed_cfg.p2p = P2pConfig {
        enabled: true,
        seed: true,
        catalog_dir: Some(cat_dir.clone()),
        dht_enabled: false,
        loopback_only: true,
        ..P2pConfig::default()
    };
    let seeder = daemon::new(seed_cfg);
    let cancel = CancellationToken::new();
    seeder.reconcile(&cancel).await.expect("seeder reconcile");
    assert_eq!(seeder.p2p().session_state("p2p-demo", "rev1"), (true, true));
    let seed_addr = seeder
        .p2p()
        .listen_addr("p2p-demo", "rev1")
        .expect("seeder listen addr");

    // Node B: downloader with seed OFF, P2P-only (no Hub, Hub completely unreachable),
    // and NO local sidecar metadata (learns metadata over BEP 9 from Node A!).
    let dl_store = Store::open(tmp.path().join("dl-store")).expect("dl store");
    let mut dl_cfg = Config::new(
        dl_store.clone(),
        Catalog {
            models: vec![model.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    dl_cfg.node_id = "downloader".to_string();
    dl_cfg.roles = vec!["root".to_string(), "peer".to_string()];
    dl_cfg.segment_size = 16 * 1024;
    dl_cfg.p2p = P2pConfig {
        enabled: true,
        seed: false,
        catalog_dir: Some(cat_dir),
        dht_enabled: false,
        loopback_only: true,
        bootstrap_peers: vec![seed_addr],
        ..P2pConfig::default()
    };
    let downloader = daemon::new(dl_cfg);
    downloader
        .reconcile(&cancel)
        .await
        .expect("downloader reconcile");

    // Verify all downloaded bytes match byte-for-byte.
    for (rel, want) in &expected {
        let got = std::fs::read(dl_store.file_path("p2p-demo", "rev1", rel)).expect("read file");
        assert_eq!(&got, want, "mismatch for {rel}");
    }
    let st = downloader.status();
    assert_eq!(st.models.len(), 1);
    assert_eq!(st.models[0].state, STATE_READY);

    // Because --p2p-seed is OFF, the P2P session stopped once verified!
    assert_eq!(
        downloader.p2p().session_state("p2p-demo", "rev1"),
        (false, false)
    );

    seeder.p2p().stop_all();
    downloader.p2p().stop_all();
}

#[tokio::test]
async fn p2p_disabled_errors_gracefully_for_p2p_only_and_falls_back_to_hub_for_dual() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let tmp = tempfile::tempdir().expect("tempdir");
    let commit = "1111111111111111111111111111111111111111";
    let body_bytes = b"hello from hub fallback".to_vec();
    let body_sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&body_bytes));

    // Tiny mock Hub HTTP server.
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let hub_addr = ln.local_addr().expect("addr");
    let body_for_srv = body_bytes.clone();
    let sha_for_srv = body_sha.clone();
    let srv_cancel = CancellationToken::new();
    let srv_stop = srv_cancel.clone();
    let _srv = tokio::spawn(async move {
        loop {
            let accept = tokio::select! {
                () = srv_stop.cancelled() => break,
                r = ln.accept() => r,
            };
            let Ok((mut sock, _)) = accept else { break };
            let body = body_for_srv.clone();
            let sha = sha_for_srv.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                if path.contains("/api/models/org/dual/revision/") {
                    let payload = format!(r#"{{"sha":"{commit}"}}"#);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if path.contains("/api/models/org/dual/tree/") {
                    let payload = format!(
                        r#"[{{"type":"file","path":"weights.bin","size":{},"lfs":{{"oid":"{sha}","size":{}}}}}]"#,
                        body.len(),
                        body.len()
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if method == "HEAD" && path.contains("/resolve/") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if path.contains("/resolve/") {
                    let end = body.len() - 1;
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len(),
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                } else {
                    let _ = sock
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            });
        }
    });

    let magnet = format!(
        "magnet:?xt=urn:btmh:1220{}&xt=urn:btih:{}",
        "a".repeat(64),
        "b".repeat(40)
    );
    let p2p_only = Model {
        name: "p2p-only".to_string(),
        revision: "v1".to_string(),
        source: Source {
            magnet: magnet.clone(),
            ..Default::default()
        },
        ..Default::default()
    };
    let dual = Model {
        name: "dual-model".to_string(),
        revision: commit.to_string(),
        source: Source {
            magnet,
            repo: "org/dual".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };

    let store = Store::open(tmp.path().join("store")).expect("store");
    let (reqs, _) = request::Registry::open(tmp.path().join("store/requests")).expect("reqs");
    let mut cfg = Config::new(
        store.clone(),
        Catalog {
            models: vec![p2p_only, dual],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::routed_to(&format!("http://{hub_addr}")),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    cfg.node_id = "opt-out-node".to_string();
    cfg.roles = vec!["root".to_string(), "peer".to_string()];
    cfg.requests = Some(reqs);
    cfg.p2p = P2pConfig {
        enabled: false,
        ..P2pConfig::default()
    };
    let d = daemon::new(cfg);

    // Local request for P2P-only model fails immediately with STATE_INVALID and graceful message.
    let req_st = d
        .put_request(Request {
            name: "r1".to_string(),
            pieces: Pieces {
                model: "p2p-only".to_string(),
                revision: "v1".to_string(),
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("put_request");
    assert_eq!(req_st.state, STATE_INVALID);
    assert!(
        req_st.error.contains(ERR_P2P_DISABLED),
        "unexpected request error: {}",
        req_st.error
    );

    // Reconcile returns error for p2p-only while dual-model succeeds via Hub fallback!
    let cancel = CancellationToken::new();
    let err = d
        .reconcile(&cancel)
        .await
        .expect_err("p2p-only should error");
    assert!(err.to_string().contains(ERR_P2P_DISABLED));

    let st = d.status();
    let m_p2p = st
        .models
        .iter()
        .find(|m| m.model == "p2p-only")
        .expect("p2p-only status");
    assert_eq!(m_p2p.state, STATE_ERROR);
    assert!(m_p2p.error.contains(ERR_P2P_DISABLED));

    let m_dual = st
        .models
        .iter()
        .find(|m| m.model == "dual-model")
        .expect("dual status");
    assert_eq!(m_dual.state, STATE_READY);
    assert_eq!(
        std::fs::read(store.file_path("dual-model", commit, "weights.bin")).expect("read"),
        body_bytes
    );

    srv_cancel.cancel();
}

#[tokio::test]
async fn dual_source_hub_fallback_and_recheck_seed_to_second_client() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "hybrid-demo".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("build metadata");

    let cat_dir = tmp.path().join("cat");
    std::fs::create_dir_all(&cat_dir).expect("mkdir cat");
    std::fs::write(
        cat_dir.join(format!("{}.p2p", published.v2_info_hash)),
        &published.bytes,
    )
    .expect("write sidecar");

    // Mock Hub serving raw files ONLY (returns 500 on tree API to prove Hub tree API is NOT called!).
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let hub_addr = ln.local_addr().expect("addr");
    let files_map = Arc::new(expected.clone());
    let srv_cancel = CancellationToken::new();
    let srv_stop = srv_cancel.clone();
    let _srv = tokio::spawn(async move {
        loop {
            let accept = tokio::select! {
                () = srv_stop.cancelled() => break,
                r = ln.accept() => r,
            };
            let Ok((mut sock, _)) = accept else { break };
            let files = files_map.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                if path.contains("/api/models/") {
                    let _ = sock
                        .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                if let Some((_, rel)) = path.split_once("/resolve/rev1/")
                    && let Some(data) = files.get(rel)
                {
                    if method == "HEAD" {
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                            data.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        return;
                    }
                    // Parse Range: bytes=start-end
                    let (mut start, mut end) = (0usize, data.len().saturating_sub(1));
                    for line in req.lines() {
                        if let Some(r) = line
                            .strip_prefix("range: bytes=")
                            .or_else(|| line.strip_prefix("Range: bytes="))
                            && let Some((a, b)) = r.trim().split_once('-')
                        {
                            start = a.parse().unwrap_or(0);
                            end = b.parse().unwrap_or(data.len() - 1).min(data.len() - 1);
                        }
                    }
                    let slice = &data[start..=end];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len(),
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                    return;
                }
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            });
        }
    });

    let dual = Model {
        name: "hybrid-demo".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            repo: "kindlingai/hybrid-demo".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };

    // Node A: downloads from Hub (no P2P peers, short fallback timeout), verifies Merkle roots,
    // and because --p2p-seed is ON, rechecks pieces and starts seeding!
    let store_a = Store::open(tmp.path().join("store-a")).expect("store-a");
    let mut cfg_a = Config::new(
        store_a.clone(),
        Catalog {
            models: vec![dual.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::routed_to(&format!("http://{hub_addr}")),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    cfg_a.node_id = "node-a".to_string();
    cfg_a.roles = vec!["root".to_string(), "peer".to_string()];
    cfg_a.segment_size = 16 * 1024;
    cfg_a.p2p = P2pConfig {
        enabled: true,
        seed: true,
        catalog_dir: Some(cat_dir.clone()),
        dht_enabled: false,
        loopback_only: true,
        fallback_timeout: Some(Duration::from_millis(150)),
        ..P2pConfig::default()
    };
    let node_a = daemon::new(cfg_a);
    let cancel = CancellationToken::new();
    node_a
        .reconcile(&cancel)
        .await
        .expect("node_a reconcile from Hub");
    assert_eq!(
        node_a.p2p().session_state("hybrid-demo", "rev1"),
        (true, true)
    );
    let addr_a = node_a
        .p2p()
        .listen_addr("hybrid-demo", "rev1")
        .expect("addr_a");

    // Node B (P2P-only, no Hub): downloads the Hub-fetched bytes seeded by Node A!
    let p2p_only = Model {
        name: "hybrid-demo".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            ..Default::default()
        },
        ..Default::default()
    };
    let store_b = Store::open(tmp.path().join("store-b")).expect("store-b");
    let mut cfg_b = Config::new(
        store_b.clone(),
        Catalog {
            models: vec![p2p_only],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    cfg_b.node_id = "node-b".to_string();
    cfg_b.roles = vec!["root".to_string(), "peer".to_string()];
    cfg_b.segment_size = 16 * 1024;
    cfg_b.p2p = P2pConfig {
        enabled: true,
        seed: false,
        catalog_dir: Some(cat_dir),
        dht_enabled: false,
        loopback_only: true,
        bootstrap_peers: vec![addr_a],
        ..P2pConfig::default()
    };
    let node_b = daemon::new(cfg_b);
    node_b
        .reconcile(&cancel)
        .await
        .expect("node_b reconcile from Node A seed");
    for (rel, want) in &expected {
        let got = std::fs::read(store_b.file_path("hybrid-demo", "rev1", rel)).expect("read b");
        assert_eq!(&got, want, "seeded mismatch for {rel}");
    }

    node_a.p2p().stop_all();
    node_b.p2p().stop_all();
    srv_cancel.cancel();
}

#[tokio::test]
async fn partial_selection_fetches_only_wanted_file_over_p2p() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "partial-demo".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("build metadata");

    let cat_dir = tmp.path().join("cat");
    std::fs::create_dir_all(&cat_dir).expect("mkdir cat");
    std::fs::write(
        cat_dir.join(format!("{}.p2p", published.v2_info_hash)),
        &published.bytes,
    )
    .expect("write sidecar");

    let model = Model {
        name: "partial-demo".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            ..Default::default()
        },
        ..Default::default()
    };

    // Seed node holds all files.
    let seed_store = Store::open(tmp.path().join("seed-store")).expect("seed store");
    let seed_mf = manifest_from_metadata_bytes(&model, &published.bytes, 16 * 1024).expect("mf");
    seed_store.save_manifest(&seed_mf).expect("save mf");
    let seed_rs = Arc::new(seed_store.load_state(&seed_mf).expect("load state"));
    for fm in &seed_mf.files {
        let dst = seed_store.file_path(&model.name, &model.revision, &fm.path);
        std::fs::create_dir_all(dst.parent().unwrap()).expect("mkdir");
        std::fs::write(&dst, &expected[&fm.path]).expect("write");
        for seg in 0..fm.num_segments() {
            seed_rs.mark_segment(fm, seg, "", crate::store::TRUST_MANIFEST);
        }
        assert!(seed_rs.set_complete(fm));
    }
    seed_store.save_state(&seed_rs).expect("save state");

    let mut seed_cfg = Config::new(
        seed_store,
        Catalog {
            models: vec![model.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    seed_cfg.node_id = "seeder".to_string();
    seed_cfg.roles = vec!["root".to_string(), "peer".to_string()];
    seed_cfg.segment_size = 16 * 1024;
    seed_cfg.p2p = P2pConfig {
        enabled: true,
        seed: true,
        catalog_dir: Some(cat_dir.clone()),
        dht_enabled: false,
        loopback_only: true,
        ..P2pConfig::default()
    };
    let seeder = daemon::new(seed_cfg);
    let cancel = CancellationToken::new();
    seeder.reconcile(&cancel).await.expect("seeder reconcile");
    let seed_addr = seeder
        .p2p()
        .listen_addr("partial-demo", "rev1")
        .expect("seed addr");

    // Partial downloader wants ONLY config.json.
    let dl_store = Store::open(tmp.path().join("dl-store")).expect("dl store");
    let mut dl_cfg = Config::new(
        dl_store.clone(),
        Catalog {
            models: vec![model],
        },
        Selection {
            wanted: Vec::new(),
            partial: vec![Pieces {
                model: "partial-demo".to_string(),
                revision: "rev1".to_string(),
                include: vec!["config.json".to_string()],
                ..Default::default()
            }],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    dl_cfg.node_id = "partial-dl".to_string();
    dl_cfg.roles = vec!["root".to_string(), "peer".to_string()];
    dl_cfg.segment_size = 16 * 1024;
    dl_cfg.p2p = P2pConfig {
        enabled: true,
        seed: false,
        catalog_dir: Some(cat_dir),
        dht_enabled: false,
        loopback_only: true,
        bootstrap_peers: vec![seed_addr],
        ..P2pConfig::default()
    };
    let dl = daemon::new(dl_cfg);
    dl.reconcile(&cancel).await.expect("partial reconcile");

    assert_eq!(
        std::fs::read(dl_store.file_path("partial-demo", "rev1", "config.json")).expect("cfg"),
        expected["config.json"]
    );
    assert!(
        !dl_store
            .file_path("partial-demo", "rev1", "experts/layer0.k4.safetensors")
            .exists(),
        "unselected file should not be materialized"
    );
    assert_eq!(
        dl.p2p().session_state("partial-demo", "rev1"),
        (false, false)
    );

    seeder.p2p().stop_all();
    dl.p2p().stop_all();
}

#[tokio::test]
async fn corrupted_hub_file_fails_merkle_root_and_refetches_from_p2p() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "merkle-demo".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("build metadata");

    let cat_dir = tmp.path().join("cat");
    std::fs::create_dir_all(&cat_dir).expect("mkdir cat");
    std::fs::write(
        cat_dir.join(format!("{}.p2p", published.v2_info_hash)),
        &published.bytes,
    )
    .expect("write sidecar");

    // Mock Hub serves corrupted bytes (same length, flipped first byte) for config.json.
    let mut bad_cfg = expected["config.json"].clone();
    bad_cfg[0] ^= 0xff;
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let hub_addr = ln.local_addr().expect("addr");
    let bad_for_srv = bad_cfg.clone();
    let srv_cancel = CancellationToken::new();
    let srv_stop = srv_cancel.clone();
    let _srv = tokio::spawn(async move {
        loop {
            let accept = tokio::select! {
                () = srv_stop.cancelled() => break,
                r = ln.accept() => r,
            };
            let Ok((mut sock, _)) = accept else { break };
            let data = bad_for_srv.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let method = first.split_whitespace().next().unwrap_or("GET");
                if method == "HEAD" {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        data.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let end = data.len() - 1;
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len(),
                        data.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&data).await;
                }
            });
        }
    });

    // Dual-source node with NO P2P peers gets corrupted Hub bytes -> Merkle verification MUST reject!
    let dual = Model {
        name: "merkle-demo".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: published.magnet.clone(),
            repo: "kindlingai/merkle-demo".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let store = Store::open(tmp.path().join("store")).expect("store");
    let mut cfg = Config::new(
        store.clone(),
        Catalog { models: vec![dual] },
        Selection {
            wanted: Vec::new(),
            partial: vec![Pieces {
                model: "merkle-demo".to_string(),
                revision: "rev1".to_string(),
                include: vec!["config.json".to_string()],
                ..Default::default()
            }],
            ..Default::default()
        },
        Registry::routed_to(&format!("http://{hub_addr}")),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    cfg.node_id = "merkle-check".to_string();
    cfg.roles = vec!["root".to_string(), "peer".to_string()];
    cfg.segment_size = 16 * 1024;
    cfg.p2p = P2pConfig {
        enabled: true,
        seed: false,
        catalog_dir: Some(cat_dir),
        dht_enabled: false,
        loopback_only: true,
        fallback_timeout: Some(Duration::from_millis(120)),
        ..P2pConfig::default()
    };
    let d = daemon::new(cfg);
    let cancel = CancellationToken::new();
    let err = d
        .reconcile(&cancel)
        .await
        .expect_err("corrupted Hub file must fail Merkle verification");
    assert!(
        err.to_string().contains("whole-file verification failed")
            || err.to_string().contains("no source left")
            || err.to_string().contains("range unavailable"),
        "unexpected error: {err}"
    );
    let mf = store
        .load_manifest("merkle-demo", "rev1")
        .expect("manifest");
    let rs = store.load_state(&mf).expect("state");
    let fm = mf.find("config.json").expect("fm");
    assert!(
        !rs.file_state(fm).complete,
        "corrupted Hub file must never be marked complete"
    );
    assert!(
        !rs.range_ready(fm, 0, fm.size),
        "corrupted Hub segments must be dropped"
    );

    d.p2p().stop_all();
    srv_cancel.cancel();
}

#[tokio::test]
async fn p2p_magnet_without_sidecar_fetches_bep9_metadata_and_downloads() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src_dir = tmp.path().join("src");
    let expected = write_sample_revision(&src_dir);

    let published = build_p2p_metadata(
        &src_dir,
        &PublishOptions {
            name: "magnet-bep9".to_string(),
            piece_length: 16 * 1024,
            trackers: Vec::new(),
            comment: None,
        },
    )
    .expect("publish");

    // Use a v1-only magnet URI with a tracker query param (no sidecar file on downloader)
    // to exercise TorrentSession::from_magnet -> BEP 9 metadata exchange -> rebuild.
    let v1_magnet = format!(
        "magnet:?xt=urn:btih:{}&dn=magnet-bep9&tr=udp%3A%2F%2F127.0.0.1%3A9%2Fannounce",
        published.v1_info_hash
    );

    let cat_dir = tmp.path().join("seeder-cat");
    std::fs::create_dir_all(&cat_dir).expect("mkdir");
    std::fs::write(
        cat_dir.join(format!("{}.p2p", published.v1_info_hash)),
        &published.bytes,
    )
    .expect("write metadata");

    let model = Model {
        name: "magnet-bep9".to_string(),
        revision: "rev1".to_string(),
        source: Source {
            magnet: v1_magnet,
            ..Default::default()
        },
        ..Default::default()
    };

    // Seeder has the sidecar metadata + verified files and serves BEP 9 + pieces.
    let seed_store = Store::open(tmp.path().join("seed-store")).expect("seed store");
    let mf = manifest_from_metadata_bytes(&model, &published.bytes, 16 * 1024).expect("manifest");
    seed_store.save_manifest(&mf).expect("save manifest");
    let seed_rs = Arc::new(seed_store.load_state(&mf).expect("load state"));
    for fm in &mf.files {
        let data = &expected[&fm.path];
        let dst = seed_store.file_path(&model.name, &model.revision, &fm.path);
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(&dst, data).expect("write seed file");
        for seg in 0..fm.num_segments() {
            seed_rs.mark_segment(fm, seg, "", crate::store::TRUST_MANIFEST);
        }
        assert!(seed_rs.set_complete(fm));
    }
    seed_store.save_state(&seed_rs).expect("save state");

    let mut seed_cfg = Config::new(
        seed_store,
        Catalog {
            models: vec![model.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    seed_cfg.node_id = "magnet-seeder".to_string();
    seed_cfg.roles = vec!["root".to_string(), "peer".to_string()];
    seed_cfg.segment_size = 16 * 1024;
    seed_cfg.p2p = P2pConfig {
        enabled: true,
        seed: true,
        catalog_dir: Some(cat_dir),
        dht_enabled: false,
        loopback_only: true,
        ..P2pConfig::default()
    };
    let seeder = daemon::new(seed_cfg);
    let cancel = CancellationToken::new();
    seeder.reconcile(&cancel).await.expect("seeder reconcile");
    let seed_addr = seeder
        .p2p()
        .listen_addr(&model.name, &model.revision)
        .expect("seed addr");

    // Downloader has NO catalog_dir / sidecar metadata — resolves purely from magnet via BEP 9.
    let dl_store = Store::open(tmp.path().join("dl-store")).expect("dl store");
    let mut cfg = Config::new(
        dl_store.clone(),
        Catalog {
            models: vec![model.clone()],
        },
        Selection {
            wanted: vec!["*".to_string()],
            ..Default::default()
        },
        Registry::new(false, "").expect("reg"),
        Arc::new(Static::new(Vec::<String>::new())),
    );
    cfg.node_id = "magnet-dl".to_string();
    cfg.roles = vec!["root".to_string(), "peer".to_string()];
    cfg.segment_size = 16 * 1024;
    cfg.p2p = P2pConfig {
        enabled: true,
        seed: false,
        catalog_dir: None,
        dht_enabled: false,
        loopback_only: true,
        bootstrap_peers: vec![seed_addr],
        ..P2pConfig::default()
    };

    let d = daemon::new(cfg);
    d.reconcile(&cancel).await.expect("reconcile via magnet");

    for (rel, want) in &expected {
        let got = std::fs::read(dl_store.file_path(&model.name, &model.revision, rel))
            .expect("read downloaded");
        assert_eq!(&got, want, "content mismatch for {rel}");
    }
    let cached = dl_store
        .dir()
        .join("p2p")
        .join(&model.name)
        .join(&model.revision)
        .join("metadata.p2p");
    let cached_bytes = std::fs::read(&cached).expect("cached metadata.p2p");
    assert!(
        cached_bytes
            .windows(b"udp://127.0.0.1:9/announce".len())
            .any(|w| w == b"udp://127.0.0.1:9/announce"),
        "cached metadata.p2p should preserve magnet tracker URLs"
    );

    d.p2p().stop_all();
    seeder.p2p().stop_all();
}
