//! CLI parsing, discoverer construction, and end-to-end `serve` lifecycle tests.

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use clap::error::ErrorKind as ClapErrorKind;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use http::StatusCode;
use model_loader::server::{self, Handler, ModelStatus, Reply, Request, StatusResponse};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::cmd::local::check_local_with_token;
use super::*;

pub(crate) fn parse_serve_with_token(argv: &[&str], token: &str) -> Result<ValidatedServe, String> {
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Command::Serve(args) = cli.command else {
        return Err("expected serve subcommand".to_string());
    };
    validate_serve(*args, token)
}

/// Windows defaults the local API to loopback TCP, which needs a token.
fn parse_serve(argv: &[&str]) -> Result<ValidatedServe, String> {
    parse_serve_with_token(argv, if cfg!(windows) { "test-token" } else { "" })
}

/// Fixed HTTP handler for local test servers.
pub(crate) struct Fixed {
    pub path: Option<&'static str>,
    pub status: AtomicU16,
    pub body: &'static str,
}

impl Fixed {
    pub fn new(path: Option<&'static str>, body: &'static str) -> Arc<Fixed> {
        Arc::new(Fixed {
            path,
            status: AtomicU16::new(200),
            body,
        })
    }
}

impl Handler for Fixed {
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply> {
        let reply = match self.path {
            Some(p) if req.uri.path() != p => Reply::not_found(),
            _ => {
                let code = StatusCode::from_u16(self.status.load(Ordering::SeqCst))
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                Reply::with_body(code, self.body)
            }
        };
        async move { reply }.boxed()
    }
}

pub(crate) async fn test_server(h: Arc<dyn Handler>) -> (String, JoinHandle<()>) {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let addr = ln.local_addr().expect("addr").to_string();
    let task = tokio::spawn(async move {
        let _ = server::serve_tcp(ln, h, CancellationToken::new()).await;
    });
    (addr, task)
}

pub(crate) async fn close_server(task: JoinHandle<()>) {
    task.abort();
    let _ = task.await;
}

#[test]
fn version_flag_prints_name_and_version() {
    for flag in ["--version", "-V"] {
        let err = Cli::try_parse_from(["model-loader", flag]).unwrap_err();
        assert_eq!(err.kind(), ClapErrorKind::DisplayVersion);
        assert_eq!(err.exit_code(), 0);
        assert_eq!(err.to_string(), format!("model-loader {VERSION}\n"));
    }
}

#[test]
fn mode_roles() {
    assert_eq!(Mode::Root.roles(), vec!["root"]);
    assert_eq!(Mode::Peer.roles(), vec!["peer"]);
    assert_eq!(Mode::Both.roles(), vec!["root", "peer"]);
}

#[test]
fn parse_serve_requires_mode_and_catalog() {
    assert!(parse_serve(&["model-loader", "serve"]).is_err());
    assert!(parse_serve(&["model-loader", "serve", "--mode", "root"]).is_err());
    assert!(parse_serve(&["model-loader", "serve", "--catalog", "/tmp/catalog.toml"]).is_err());
    assert!(
        parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "bogus",
            "--catalog",
            "/tmp/catalog.toml"
        ])
        .is_err()
    );
    assert!(
        parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "root",
            "--catalog",
            "/tmp/catalog.toml",
            "--dedup",
            "link"
        ])
        .is_err()
    );
}

#[test]
fn parse_serve_k8s_and_port_validation() {
    assert!(
        parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "root",
            "--catalog",
            "/tmp/catalog.toml",
            "--discovery",
            "k8s",
        ])
        .is_err(),
        "--discovery k8s without --k8s-service"
    );
    for bad in ["0", "65536", "-1", "abc"] {
        assert!(
            parse_serve(&[
                "model-loader",
                "serve",
                "--mode",
                "root",
                "--catalog",
                "/tmp/catalog.toml",
                "--k8s-port",
                bad,
            ])
            .is_err(),
            "--k8s-port {bad} should fail"
        );
        assert!(
            parse_serve(&[
                "model-loader",
                "serve",
                "--mode",
                "root",
                "--catalog",
                "/tmp/catalog.toml",
                "--mentat-port",
                bad,
            ])
            .is_err(),
            "--mentat-port {bad} should fail"
        );
    }
}

#[test]
fn parse_serve_rejects_non_positive_interval() {
    for v in ["0s", "-1s", "0"] {
        assert!(
            parse_serve(&[
                "model-loader",
                "serve",
                "--mode",
                "root",
                "--catalog",
                "/tmp/catalog.toml",
                "--reconcile-interval",
                v,
            ])
            .is_err(),
            "interval {v} should be rejected"
        );
    }
}

#[test]
fn parse_serve_defaults() {
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
    ])
    .expect("parse_serve");
    let a = &cfg.args;
    assert_eq!(a.mode, Mode::Peer);
    assert_eq!(a.catalog, "c.toml");
    assert_eq!(a.store, "/var/lib/model-loader");
    assert_eq!(a.listen, ":7762");
    assert_eq!(a.discovery, DiscoveryKind::Static);
    assert_eq!(a.mentat_url, "http://127.0.0.1:6380");
    assert_eq!((a.k8s_port, a.mentat_port), (7762, 7762));
    assert_eq!(a.reconcile_interval, Duration::from_secs(30));
    assert_eq!((a.max_concurrent_transfers, a.pull_workers), (2, 4));
    assert_eq!(a.local_listen, DEFAULT_LOCAL_LISTEN);
    assert_eq!(a.dedup, DedupMode::Off);
    assert!(!a.origin_http2 && !a.verify_on_start);
}

#[test]
fn build_discoverer_static_and_k8s() {
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
        "--peers",
        "10.0.0.1:7762, 10.0.0.2:7762",
    ])
    .expect("parse");
    let (d, _) = build_discoverer(&cfg.args).expect("build_discoverer");
    assert!(matches!(d, Disc::Static(_)));

    assert!(
        parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            "c.toml",
            "--peers",
            "not-a-host-port",
        ])
        .is_err()
    );

    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
        "--discovery",
        "k8s",
        "--k8s-service",
        "model-loader-headless",
    ])
    .expect("parse k8s");
    let (d, _) = build_discoverer(&cfg.args).expect("build_discoverer");
    assert!(matches!(d, Disc::K8s(_)));
}

async fn peer_addrs(d: Disc) -> Vec<String> {
    let d = d.into_arc();
    let got = d.peers(&CancellationToken::new()).await.expect("peers");
    got.into_iter().map(|p| p.addr).collect()
}

#[tokio::test]
async fn build_discoverer_mentat() {
    let (addr, mentatd) = test_server(Fixed::new(
        None,
        r#"{"node_id": "a", "peers": {"b": {"node_ip": "10.0.0.2", "alive": true}}}"#,
    ))
    .await;
    let url = format!("http://{addr}");
    let mut cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
        "--discovery",
        "mentat",
        "--mentat-url",
        &url,
    ])
    .expect("parse");
    for (peers, want) in [
        ("", vec!["10.0.0.2:7762"]),
        ("nas.lan:7762", vec!["10.0.0.2:7762", "nas.lan:7762"]),
        ("10.0.0.2:7762", vec!["10.0.0.2:7762"]),
    ] {
        cfg.args.peers = peers.to_string();
        let (d, mentat) = build_discoverer(&cfg.args).expect("build_discoverer");
        assert!(mentat.is_some());
        assert_eq!(peer_addrs(d).await, want, "--peers {peers:?}");
    }
    for bad in [
        ["--mentat-port", "0"],
        ["--mentat-url", "http://"],
        ["--mentat-url", ""],
        ["--mentat-url", "127.0.0.1:6380"],
    ] {
        let mut a = vec![
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            "c.toml",
            "--discovery",
            "mentat",
            "--peers",
            "nas.lan:7762",
        ];
        a.extend_from_slice(&bad);
        assert!(parse_serve(&a).is_err(), "{bad:?} accepted");
    }
    close_server(mentatd).await;
}

#[tokio::test]
async fn build_discoverer_mentat_prefer_tags() {
    let (addr, mentatd) = test_server(Fixed::new(
        None,
        r#"{"node_id": "a", "peers": {"b": {"node_ip": "127.0.0.1", "link_ip": "127.0.0.1", "alive": true,
          "addrs": ["::1", "127.0.0.1"], "addr_tags": {"::1": ["connectx"]},
          "probes": {"::1": {"::1": {"ok": true, "direct": true}}}}}}"#,
    ))
    .await;
    let url = format!("http://{addr}");
    let port = {
        let ln = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        ln.local_addr().expect("addr").port().to_string()
    };
    for (tags, want) in [
        ("", format!("127.0.0.1:{port}")),
        (" rdma, ,connectx ", format!("[::1]:{port}")),
    ] {
        let cfg = parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            "c.toml",
            "--discovery",
            "mentat",
            "--mentat-url",
            &url,
            "--mentat-port",
            &port,
            "--mentat-prefer-tags",
            tags,
        ])
        .expect("parse");
        let (d, _) = build_discoverer(&cfg.args).expect("build_discoverer");
        assert_eq!(
            peer_addrs(d).await,
            vec![want],
            "--mentat-prefer-tags {tags:?}"
        );
    }
    close_server(mentatd).await;
}

#[tokio::test]
async fn build_discoverer_k8s_peers() {
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
        "--discovery",
        "k8s",
        "--k8s-service",
        "model-loader-headless.invalid",
        "--peers",
        "nas.lan:7762",
    ])
    .expect("parse");
    let (d, _) = build_discoverer(&cfg.args).expect("build_discoverer");
    assert!(matches!(d, Disc::Multi(_)));
    assert_eq!(peer_addrs(d).await, vec!["nas.lan:7762"]);
}

#[test]
fn mentat_record_holdings() {
    let ms = |model: &str, state: &str| ModelStatus {
        model: model.into(),
        revision: "1".into(),
        state: state.into(),
        ..Default::default()
    };
    let st = StatusResponse {
        roles: vec!["peer".into()],
        models: vec![
            ms("a", server::STATE_READY),
            ms("b", server::STATE_PARTIAL),
            ms("c", server::STATE_DOWNLOADING),
            ms("d", server::STATE_ERROR),
        ],
        ..Default::default()
    };
    let holding = |model: &str, state: &str| MentatHolding {
        model: model.into(),
        revision: "1".into(),
        state: state.into(),
    };
    let want = MentatRecord {
        port: 7762,
        roles: Some(vec!["peer".into()]),
        holdings: vec![holding("a", "ready"), holding("b", "partial")],
        truncated: false,
    };
    assert_eq!(mentat_record(&st, 7762), want);
    let empty = mentat_record(&StatusResponse::default(), 1);
    assert_eq!(
        serde_json::to_string(&empty).expect("json"),
        r#"{"port":1,"roles":[],"holdings":[]}"#
    );
}

#[test]
fn parse_serve_relay_and_rates() {
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        "c.toml",
        "--relay",
        " s.lan:7762, 10.0.0.9:7762 ,",
        "--origin-rate",
        "50M",
        "--peer-rate",
        "1.5MiB",
    ])
    .expect("parse");
    assert_eq!(
        daemon::parse_relay_for(&cfg.args.relay),
        vec!["s.lan:7762", "10.0.0.9:7762"]
    );
    assert_eq!((cfg.origin_bps, cfg.peer_bps), (50 << 20, 3 << 19));

    assert!(
        parse_serve(&[
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            "c.toml",
            "--relay",
            "s.lan",
        ])
        .is_err()
    );
    for (flag, val) in [("--origin-rate", "fast"), ("--peer-rate", "-5M")] {
        assert!(
            parse_serve(&[
                "model-loader",
                "serve",
                "--mode",
                "root",
                "--catalog",
                "c.toml",
                flag,
                val,
            ])
            .is_err()
        );
    }
}

#[test]
fn rate_labels() {
    assert_eq!(rate_label(0), "uncapped");
    assert_eq!(rate_label(-1), "uncapped");
    assert_eq!(rate_label(10 << 20), "10.0 MiB/s");
    assert_eq!(rate_label(3 << 19), "1.5 MiB/s");
}

fn write_catalog(dir: &Path) -> String {
    let path = dir.join("catalog.toml");
    std::fs::write(
        &path,
        "[[models]]\nname = \"tiny\"\nrevision = \"v1\"\n\n[models.source]\ntype = \"http\"\nurl = \"http://127.0.0.1:1/tiny\"\n",
    )
    .expect("write catalog");
    path.to_string_lossy().into_owned()
}

fn free_port() -> u16 {
    let ln = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
    ln.local_addr().expect("addr").port()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_until_stopped() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = write_catalog(dir.path());
    let store = dir.path().join("st").to_string_lossy().into_owned();
    let sel = dir.path().join("nosel.toml").to_string_lossy().into_owned();
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "peer",
        "--catalog",
        &catalog,
        "--store",
        &store,
        "--selection",
        &sel,
        "--listen",
        &listen,
        "--node-id",
        "n1",
        "--local-listen",
        "unix:s.sock",
    ])
    .expect("parse");
    let stop = CancellationToken::new();
    let running = tokio::spawn(serve(cfg.clone(), Some(stop.clone())));

    let mut up = Err(String::new());
    for _ in 0..200 {
        up = check_local_with_token("unix:s.sock", &store, "").await;
        if up.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    up.expect("local API never answered");
    let body = reqwest::get(format!("http://{listen}/status"))
        .await
        .expect("GET /status")
        .bytes()
        .await
        .expect("status body");
    let status: StatusResponse = serde_json::from_slice(&body).expect("status JSON");
    assert_eq!(
        (status.node_id.as_str(), status.roles.clone()),
        ("n1", vec!["peer".to_string()])
    );
    let sock = format!("{store}/s.sock");
    let mode = std::fs::metadata(&sock)
        .expect("socket")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o660);
    for sub in ["manifests", "models", "state", "requests"] {
        assert!(Path::new(&store).join(sub).is_dir(), "{sub} missing");
    }

    // A second node on the same socket stops at the lock.
    let mut cfg2 = cfg;
    cfg2.args.listen = "127.0.0.1:0".into();
    let err = serve(cfg2, Some(CancellationToken::new()))
        .await
        .expect_err("second node on the socket");
    assert_eq!(
        err,
        format!("local api: {sock} is in use by another process")
    );

    stop.cancel();
    let r = tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .expect("serve did not stop")
        .expect("join");
    assert_eq!(r, Ok(()));
    assert!(!Path::new(&sock).exists(), "socket left behind");
    let lock = std::fs::metadata(format!("{sock}.lock")).expect("lock file");
    assert_eq!(lock.permissions().mode() & 0o777, 0o600);
    assert!(
        check_local_with_token("unix:s.sock", &store, "")
            .await
            .is_err()
    );
}

/// The local API over loopback TCP with a bearer token: the transport Windows uses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_local_tcp() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = write_catalog(dir.path());
    let store = dir.path().join("st").to_string_lossy().into_owned();
    let (port, local_port) = (free_port(), free_port());
    let (listen, local) = (
        format!("127.0.0.1:{port}"),
        format!("127.0.0.1:{local_port}"),
    );
    let cfg = parse_serve_with_token(
        &[
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            &catalog,
            "--store",
            &store,
            "--listen",
            &listen,
            "--node-id",
            "n1",
            "--local-listen",
            &local,
        ],
        "secret",
    )
    .expect("parse");
    let stop = CancellationToken::new();
    let running = tokio::spawn(serve(cfg, Some(stop.clone())));

    let mut up = Err(String::new());
    for _ in 0..200 {
        up = check_local_with_token(&local, &store, "secret").await;
        if up.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    up.expect("local API never answered");
    assert!(
        check_local_with_token(&local, &store, "wrong")
            .await
            .is_err(),
        "a wrong token was accepted"
    );

    stop.cancel();
    let r = tokio::time::timeout(Duration::from_secs(15), running)
        .await
        .expect("serve did not stop")
        .expect("join");
    assert_eq!(r, Ok(()));
}

#[tokio::test]
async fn serve_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = write_catalog(dir.path());
    let store = dir.path().join("st").to_string_lossy().into_owned();
    let run_with = |extra: &[&str]| {
        let mut a = vec![
            "model-loader",
            "serve",
            "--mode",
            "peer",
            "--catalog",
            &catalog,
            "--store",
            &store,
        ];
        if !extra.contains(&"--listen") {
            a.extend_from_slice(&["--listen", "127.0.0.1:0"]);
        }
        a.extend_from_slice(extra);
        serve(
            parse_serve(&a).expect("parse"),
            Some(CancellationToken::new()),
        )
    };

    std::fs::create_dir_all(&store).expect("mkdir");
    #[cfg(unix)]
    {
        std::fs::write(format!("{store}/notsock"), "keep").expect("write");
        assert_eq!(
            run_with(&["--local-listen", "unix:notsock"]).await,
            Err(format!(
                "local api: {store}/notsock exists and is not a socket"
            ))
        );
    }
    assert_eq!(
        run_with(&["--listen", "127.0.0.1:99999"]).await,
        Err("http server: listen tcp: address 99999: invalid port".to_string())
    );
    let cfg = parse_serve(&[
        "model-loader",
        "serve",
        "--mode",
        "root",
        "--catalog",
        "/nonexistent/catalog.toml",
        "--listen",
        "127.0.0.1:0",
    ])
    .expect("parse");
    assert_eq!(
        serve(cfg, Some(CancellationToken::new())).await,
        Err(format!(
            "load catalog: open /nonexistent/catalog.toml: {}",
            if cfg!(windows) {
                "the system cannot find the path specified."
            } else {
                "no such file or directory"
            }
        ))
    );
    let sel = dir.path().join("sel.toml");
    std::fs::write(&sel, "wanted = [\n").expect("write");
    let err = run_with(&["--selection", &sel.to_string_lossy()])
        .await
        .expect_err("bad selection");
    assert!(err.starts_with("parse selection: "), "{err}");
}
