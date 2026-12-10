//! Go `cmd/model-loader/main_test.go`, plus the usage golden test and the
//! command run end to end with the daemon it is built with.

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use http::StatusCode;
use model_loader::server::{self, Handler, ModelStatus, Reply, Request, StatusResponse};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::*;

/// Serializes tests that set or read the process environment.
pub(crate) static ENV: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Sets an environment variable. Callers hold [`ENV`].
pub(crate) fn set_env(key: &str, value: &str) {
    // SAFETY: every test that reads or writes the variables this sets holds
    // ENV, and nextest runs each test in a process of its own.
    unsafe { std::env::set_var(key, value) }
}

pub(crate) fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

/// Answers every request with a status and a body, or 404 for a path other
/// than `path` (when set).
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

/// An HTTP server on loopback (Go's httptest.Server): its host:port, and
/// the task to abort to close it.
pub(crate) async fn test_server(h: Arc<dyn Handler>) -> (String, JoinHandle<()>) {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let addr = ln.local_addr().expect("addr").to_string();
    let task = tokio::spawn(async move {
        let _ = server::serve_tcp(ln, h, CancellationToken::new()).await;
    });
    (addr, task)
}

/// Closes a test server: its listener is gone on return.
pub(crate) async fn close_server(task: JoinHandle<()>) {
    task.abort();
    let _ = task.await;
}

#[test]
fn parse_roles_cases() {
    let cases: [(&str, Option<&[&str]>); 5] = [
        ("root", Some(&["root"])),
        ("peer", Some(&["peer"])),
        ("both", Some(&["root", "peer"])),
        ("", None),
        ("bogus", None),
    ];
    for (mode, want) in cases {
        let got = parse_roles(mode);
        match want {
            Some(w) => assert_eq!(got, Ok(args(w)), "parse_roles({mode:?})"),
            None => assert!(
                got.is_err(),
                "parse_roles({mode:?}) = {got:?}, want an error"
            ),
        }
    }
}

#[test]
fn parse_flags_requires_mode_and_catalog() {
    assert!(
        parse_flags(&[]).is_err(),
        "expected an error when -mode and -catalog are both missing"
    );
    assert!(
        parse_flags(&args(&["-mode=root"])).is_err(),
        "expected an error when -catalog is missing"
    );
    assert!(
        parse_flags(&args(&["-catalog=/tmp/catalog.yaml"])).is_err(),
        "expected an error when -mode is missing"
    );
    assert!(
        parse_flags(&args(&["-mode=bogus", "-catalog=/tmp/catalog.yaml"])).is_err(),
        "expected an error for an invalid -mode"
    );
    assert!(
        parse_flags(&args(&[
            "-mode=root",
            "-catalog=/tmp/catalog.yaml",
            "-dedup=link"
        ]))
        .is_err(),
        "expected an error for an unknown -dedup"
    );
    // Every problem is reported, one per line, as Go's errors.Join.
    assert_eq!(
        parse_flags(&[]).expect_err("no flags"),
        "-mode: must be root, peer, or both (got \"\")\n-catalog is required"
    );
}

#[test]
fn parse_flags_k8s_requires_service() {
    let err = parse_flags(&args(&[
        "-mode=root",
        "-catalog=/tmp/catalog.yaml",
        "-discovery=k8s",
    ]));
    assert!(
        err.is_err(),
        "expected an error when -discovery=k8s is set without -k8s-service"
    );
}

#[test]
fn parse_flags_rejects_non_positive_interval() {
    // Go's ticker panics on these (review M1): refused at parse.
    for (v, shown) in [("0s", "0s"), ("-1s", "-1s")] {
        let err = parse_flags(&args(&[
            "-mode=root",
            "-catalog=/tmp/catalog.yaml",
            &format!("-reconcile-interval={v}"),
        ]))
        .expect_err(v);
        assert_eq!(
            err,
            format!("-reconcile-interval: must be positive (got {shown})")
        );
    }
}

#[test]
fn parse_flags_version_skips_required_flags() {
    let cfg = parse_flags(&args(&["-version"]))
        .expect("-version alone should parse without -mode/-catalog");
    assert!(cfg.show_version, "show_version = false, want true");
}

#[test]
fn parse_flags_valid() {
    let cfg = parse_flags(&args(&[
        "-mode=both",
        "-catalog=/tmp/catalog.yaml",
        "-store=/tmp/store",
    ]))
    .expect("parse_flags");
    assert_eq!(
        (
            cfg.mode.as_str(),
            cfg.catalog_path.as_str(),
            cfg.store_dir.as_str()
        ),
        ("both", "/tmp/catalog.yaml", "/tmp/store"),
        "cfg = {cfg:?}"
    );
}

#[test]
fn parse_flags_defaults() {
    let cfg = parse_flags(&args(&["-mode=peer", "-catalog=c.yaml"])).expect("parse_flags");
    assert_eq!(cfg.store_dir, "/var/lib/model-loader");
    assert_eq!(cfg.listen, ":7762");
    assert_eq!(cfg.discovery_kind, "static");
    assert_eq!(cfg.mentat_url, "http://127.0.0.1:6380");
    assert_eq!((cfg.k8s_port, cfg.mentat_port), (7762, 7762));
    assert_eq!(cfg.reconcile_interval, 30_000_000_000);
    assert_eq!((cfg.max_concurrent, cfg.pull_workers), (2, 4));
    assert_eq!(cfg.local_listen, "unix:model-loader.sock");
    assert_eq!(cfg.dedup, "off");
    assert!(!cfg.origin_http2 && !cfg.verify_on_start && !cfg.show_version);
}

#[test]
fn build_discoverer_static() {
    let cfg = Config {
        discovery_kind: "static".into(),
        static_peers: "10.0.0.1:7762, 10.0.0.2:7762".into(),
        ..Default::default()
    };
    let (d, _) = build_discoverer(&cfg).expect("build_discoverer");
    assert!(matches!(d, Disc::Static(_)), "want a Static discoverer");
}

#[test]
fn build_discoverer_static_rejects_bad_addr() {
    let cfg = Config {
        discovery_kind: "static".into(),
        static_peers: "not-a-host-port".into(),
        ..Default::default()
    };
    let err = build_discoverer(&cfg)
        .err()
        .expect("expected an error for a malformed peer address");
    assert_eq!(
        err,
        "-peers: invalid address \"not-a-host-port\": address not-a-host-port: missing port in address"
    );
}

#[test]
fn build_discoverer_k8s() {
    let cfg = Config {
        discovery_kind: "k8s".into(),
        k8s_service: "model-loader-headless".into(),
        k8s_port: 7762,
        ..Default::default()
    };
    let (d, _) = build_discoverer(&cfg).expect("build_discoverer");
    assert!(matches!(d, Disc::K8s(_)), "want a K8sDns discoverer");
}

async fn peer_addrs(d: Disc) -> Vec<String> {
    let d = d.into_arc();
    let got = d.peers(&CancellationToken::new()).await.expect("peers");
    got.into_iter().map(|p| p.addr).collect()
}

/// On kindling-spark-os, peers come from the local mentatd with no static
/// list; -peers adds more, such as a NAS with no mentatd.
#[tokio::test]
async fn build_discoverer_mentat() {
    let (addr, mentatd) = test_server(Fixed::new(
        None,
        r#"{"node_id": "a", "peers": {"b": {"node_ip": "10.0.0.2", "alive": true}}}"#,
    ))
    .await;
    let url = format!("http://{addr}");
    let mut cfg = parse_flags(&args(&[
        "-mode",
        "peer",
        "-catalog",
        "c.yaml",
        "-discovery",
        "mentat",
        "-mentat-url",
        &url,
    ]))
    .expect("parse_flags");
    for (peers, want) in [
        ("", vec!["10.0.0.2:7762"]),
        ("nas.lan:7762", vec!["10.0.0.2:7762", "nas.lan:7762"]),
        ("10.0.0.2:7762", vec!["10.0.0.2:7762"]),
    ] {
        cfg.static_peers = peers.to_string();
        let (d, mentat) = build_discoverer(&cfg).expect("build_discoverer");
        assert!(mentat.is_some(), "no Mentat to publish through");
        assert_eq!(peer_addrs(d).await, want, "-peers {peers:?}");
    }
    for bad in [
        ["-mentat-port", "0"],
        ["-mentat-url", "http://"],
        ["-mentat-url", ""],
        ["-mentat-url", "127.0.0.1:6380"],
    ] {
        let mut a = args(&[
            "-mode",
            "peer",
            "-catalog",
            "c.yaml",
            "-discovery",
            "mentat",
            "-peers",
            "nas.lan:7762",
        ]);
        a.extend(args(&bad));
        assert!(parse_flags(&a).is_err(), "{bad:?} accepted");
    }
    close_server(mentatd).await;
}

/// With -mentat-prefer-tags, Peers gives a box at its tagged address when
/// the local mentatd has a direct probe to that address.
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
    // Nothing listens on this port, so each dial fails at once and the box
    // is at its first candidate.
    let port = {
        let ln = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        ln.local_addr().expect("addr").port().to_string()
    };
    for (tags, want) in [
        ("", format!("127.0.0.1:{port}")),
        (" rdma, ,connectx ", format!("[::1]:{port}")),
    ] {
        let cfg = parse_flags(&args(&[
            "-mode",
            "peer",
            "-catalog",
            "c.yaml",
            "-discovery",
            "mentat",
            "-mentat-url",
            &url,
            "-mentat-port",
            &port,
            "-mentat-prefer-tags",
            tags,
        ]))
        .expect("parse_flags");
        let (d, _) = build_discoverer(&cfg).expect("build_discoverer");
        assert_eq!(
            peer_addrs(d).await,
            vec![want],
            "-mentat-prefer-tags {tags:?}"
        );
    }
    close_server(mentatd).await;
}

/// -peers adds boxes with -discovery=k8s too (a NAS root outside the
/// cluster), and they stay listed when the backend fails.
#[tokio::test]
async fn build_discoverer_k8s_peers() {
    let mut cfg = parse_flags(&args(&[
        "-mode",
        "peer",
        "-catalog",
        "c.yaml",
        "-discovery",
        "k8s",
        "-k8s-service",
        "model-loader-headless.invalid",
        "-peers",
        "nas.lan:7762",
    ]))
    .expect("parse_flags");
    let (d, _) = build_discoverer(&cfg).expect("build_discoverer");
    assert!(matches!(d, Disc::Multi(_)));
    assert_eq!(peer_addrs(d).await, vec!["nas.lan:7762"]);
    cfg.static_peers = "nas.lan".into();
    assert!(
        build_discoverer(&cfg).is_err(),
        "-peers with no port accepted"
    );
}

/// The record holds what the box serves: revisions ready or partial, not
/// ones still pending, downloading or failed.
#[test]
fn mentat_record_holdings() {
    let ms = |model: &str, state: &str| ModelStatus {
        model: model.into(),
        revision: "1".into(),
        state: state.into(),
        ..Default::default()
    };
    let st = StatusResponse {
        roles: args(&["peer"]),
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
        roles: Some(args(&["peer"])),
        holdings: vec![holding("a", "ready"), holding("b", "partial")],
        truncated: false,
    };
    assert_eq!(mentat_record(&st, 7762), want);
    // Nothing held is an empty list, not null.
    let empty = mentat_record(&StatusResponse::default(), 1);
    assert_eq!(
        serde_json::to_string(&empty).expect("json"),
        r#"{"port":1,"roles":[],"holdings":[]}"#
    );
}

/// -relay takes a host:port list, and rejects anything else.
#[test]
fn parse_flags_relay() {
    let cfg = parse_flags(&args(&[
        "-mode",
        "peer",
        "-catalog",
        "c.yaml",
        "-relay",
        " s.lan:7762, 10.0.0.9:7762 ,",
    ]))
    .expect("parse_flags");
    assert_eq!(
        daemon::parse_relay_for(&cfg.relay),
        args(&["s.lan:7762", "10.0.0.9:7762"])
    );
    assert!(
        parse_flags(&args(&[
            "-mode", "peer", "-catalog", "c.yaml", "-relay", "s.lan"
        ]))
        .is_err(),
        "-relay s.lan accepted"
    );
}

#[test]
fn parse_flags_rates() {
    let base = ["-mode=root", "-catalog=/tmp/catalog.yaml"];
    let cfg = parse_flags(&args(&[
        base[0],
        base[1],
        "-origin-rate=50M",
        "-peer-rate=1.5MiB",
    ]))
    .expect("parse_flags");
    assert_eq!((cfg.origin_bps, cfg.peer_bps), (50 << 20, 3 << 19));
    let cfg = parse_flags(&args(&base)).expect("parse_flags");
    assert_eq!(
        (cfg.origin_bps, cfg.peer_bps),
        (0, 0),
        "default rates, want no cap"
    );
    for bad in ["-origin-rate=fast", "-peer-rate=-5M"] {
        assert!(
            parse_flags(&args(&[base[0], base[1], bad])).is_err(),
            "{bad}: expected an error"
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

/// The Go binary's `model-loader -h` stderr: the usage, then main's line
/// for flag.ErrHelp.
const GO_HELP: &str = include_str!("testdata/go-help.txt");

/// The usage text is the Go binary's, byte for byte.
#[test]
fn usage_matches_go_binary() {
    let usage = flag_set(&mut Config::default()).usage();
    let want = GO_HELP
        .strip_suffix("model-loader: flag: help requested\n")
        .expect("golden ends with the help line");
    assert_eq!(usage, want);
    assert_eq!(usage.matches("\n  -").count(), 26, "26 flags");
    assert_eq!(
        parse_flags(&args(&["-h"])).expect_err("-h"),
        "flag: help requested"
    );
}

/// Every Go flag error, in Go's words.
#[test]
fn parse_flags_errors_like_go() {
    for (a, want) in [
        (vec!["-bogus"], "flag provided but not defined: -bogus"),
        (vec!["-mode"], "flag needs an argument: -mode"),
        (
            vec!["-k8s-port=x"],
            "invalid value \"x\" for flag -k8s-port: parse error",
        ),
        (
            vec!["-k8s-port=99999999999999999999"],
            "invalid value \"99999999999999999999\" for flag -k8s-port: value out of range",
        ),
        (
            vec!["-reconcile-interval=5"],
            "invalid value \"5\" for flag -reconcile-interval: parse error",
        ),
        (
            vec!["-origin-http2=maybe"],
            "invalid boolean value \"maybe\" for -origin-http2: parse error",
        ),
        (vec!["---mode=root"], "bad flag syntax: ---mode=root"),
        (
            vec![
                "-mode=root",
                "-catalog=c",
                "-discovery=foo",
                "-dedup=z",
                "-origin-rate=fast",
                "-peer-rate=-5M",
                "-relay=a,b:1",
            ],
            "-discovery: unknown backend \"foo\" (want static, k8s or mentat)\n\
             -origin-rate: \"fast\" is not a byte count (such as 500G)\n\
             -peer-rate: \"-5M\" is not a byte count (such as 500G)\n\
             -dedup: must be off or copy (got \"z\")\n\
             -relay: invalid address \"a\": address a: missing port in address",
        ),
    ] {
        assert_eq!(
            parse_flags(&args(&a)).expect_err("bad flags"),
            want,
            "{a:?}"
        );
    }
    // Go flag syntax: --x=v, -x v, the first non-flag ends the flags.
    let cfg = parse_flags(&args(&[
        "--mode=peer",
        "-catalog",
        "c",
        "--reconcile-interval",
        "1h2m",
        "-version=false",
        "x",
        "-bogus",
    ]))
    .expect("parse_flags");
    assert_eq!(cfg.reconcile_interval, 3_720_000_000_000);
    let cfg = parse_flags(&args(&["-version", "-k8s-port=0x10"])).expect("parse_flags");
    assert_eq!(cfg.k8s_port, 16);
}

/// A catalog for a node that selects nothing.
fn write_catalog(dir: &Path) -> String {
    let path = dir.join("c.yaml");
    std::fs::write(
        &path,
        "models:\n  - name: tiny\n    source:\n      type: http\n      url: http://127.0.0.1:1/tiny\n    revision: v1\n",
    )
    .expect("write catalog");
    path.to_string_lossy().into_owned()
}

fn free_port() -> u16 {
    let ln = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
    ln.local_addr().expect("addr").port()
}

/// The command serves the LAN API and the local API, refuses a second
/// process on the same socket, and on stop shuts down, removing the socket
/// but not its lock file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_until_stopped() {
    let _env = ENV.lock().await;
    let dir = tempfile::Builder::new()
        .prefix("ml")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let catalog = write_catalog(dir.path());
    let store = dir.path().join("st").to_string_lossy().into_owned();
    let sel = dir.path().join("nosel.yaml").to_string_lossy().into_owned();
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let a = args(&[
        "-mode",
        "peer",
        "-catalog",
        &catalog,
        "-store",
        &store,
        "-selection",
        &sel,
        "-listen",
        &listen,
        "-node-id",
        "n1",
        "-local-listen",
        "unix:s.sock",
    ]);
    let stop = CancellationToken::new();
    let running = tokio::spawn(serve(
        parse_flags(&a).expect("parse_flags"),
        Some(stop.clone()),
    ));

    let mut up = Err(String::new());
    for _ in 0..200 {
        up = check_local("unix:s.sock", &store).await;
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
        ("n1", args(&["peer"]))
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
    let mut a2 = a.clone();
    let i = a2.iter().position(|x| x == "-listen").expect("-listen");
    a2[i + 1] = "127.0.0.1:0".into();
    let err = serve(
        parse_flags(&a2).expect("parse_flags"),
        Some(CancellationToken::new()),
    )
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
    assert!(check_local("unix:s.sock", &store).await.is_err());
}

/// Errors that stop the command before or as it starts serving, in Go's
/// words.
#[tokio::test]
async fn serve_errors() {
    let _env = ENV.lock().await;
    let dir = tempfile::Builder::new()
        .prefix("ml")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let catalog = write_catalog(dir.path());
    let store = dir.path().join("st").to_string_lossy().into_owned();
    let run_with = |extra: &[&str]| {
        let mut a = args(&[
            "-mode",
            "peer",
            "-catalog",
            &catalog,
            "-store",
            &store,
            "-listen",
            "127.0.0.1:0",
        ]);
        a.extend(args(extra));
        serve(
            parse_flags(&a).expect("parse_flags"),
            Some(CancellationToken::new()),
        )
    };

    std::fs::create_dir_all(&store).expect("mkdir");
    std::fs::write(format!("{store}/notsock"), "keep").expect("write");
    assert_eq!(
        run_with(&["-local-listen", "unix:notsock"]).await,
        Err(format!(
            "local api: {store}/notsock exists and is not a socket"
        ))
    );
    assert_eq!(
        run_with(&["-listen", "127.0.0.1:99999"]).await,
        Err("http server: listen tcp: address 99999: invalid port".to_string())
    );
    let a = args(&[
        "-mode",
        "root",
        "-catalog",
        "/nonexistent/c.yaml",
        "-listen",
        "127.0.0.1:0",
    ]);
    assert_eq!(
        serve(parse_flags(&a).expect("parse_flags"), None).await,
        Err("load catalog: open /nonexistent/c.yaml: no such file or directory".to_string())
    );
    let sel = dir.path().join("sel.yaml");
    std::fs::write(&sel, "wanted: [\n").expect("write");
    let err = run_with(&["-selection", &sel.to_string_lossy()])
        .await
        .expect_err("bad selection");
    assert!(err.starts_with("parse selection: "), "{err}");
}
