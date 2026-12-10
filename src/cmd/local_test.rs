//! Local request API listener and `check` probe unit tests.

use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::Ordering;

use model_loader::server;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::cmd::local::{LocalListener, check_local_with_token};
use super::main_test::{Fixed, close_server, parse_serve_with_token, test_server};
use super::*;

/// Short temporary directory so Unix socket paths stay within `sun_path` limits.
fn short_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("ml")
        .tempdir_in("/tmp")
        .expect("tempdir")
}

/// Closes a Unix listener without unlinking its path, leaving a stale socket.
fn leave_stale(ln: LocalListener) {
    match ln {
        LocalListener::Unix(mut l) => {
            assert!(l.listener().is_some());
            l.set_unlink_on_close(false);
        }
        LocalListener::Tcp(_) => panic!("want a unix listener"),
    }
}

fn stale_socket(path: &Path) {
    let l = std::os::unix::net::UnixListener::bind(path).expect("bind");
    drop(l);
    assert!(path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn listen_local_socket() {
    let dir = short_dir();
    let d = dir.path().to_string_lossy().into_owned();

    let file = dir.path().join("file");
    std::fs::write(&file, "keep").expect("write");
    assert!(
        listen_local("unix:file", &d).await.is_err(),
        "listened over a regular file"
    );
    assert_eq!(
        std::fs::read_to_string(&file).expect("read"),
        "keep",
        "regular file removed"
    );

    let ln = listen_local("unix:s.sock", &d).await.expect("listen");
    let mode = std::fs::metadata(dir.path().join("s.sock"))
        .expect("stat")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o660, "socket mode {mode:o}, want 0660");
    let err = listen_local("unix:s.sock", &d)
        .await
        .err()
        .expect("took over a live socket");
    assert_eq!(
        err,
        format!("local api: {d}/s.sock is in use by another process")
    );
    leave_stale(ln);
    assert!(dir.path().join("s.sock").exists());
    let ln2 = listen_local("unix:s.sock", &d)
        .await
        .expect("stale socket not replaced");
    drop(ln2);
    assert!(
        !dir.path().join("s.sock").exists(),
        "socket not removed on close"
    );
    assert!(dir.path().join("s.sock.lock").exists());

    // Live socket without a lock file is not taken over.
    let old = std::os::unix::net::UnixListener::bind(dir.path().join("old.sock")).expect("bind");
    let err = listen_local("unix:old.sock", &d)
        .await
        .err()
        .expect("took over an unlocked live socket");
    assert_eq!(
        err,
        format!("local api: {d}/old.sock is in use by another process")
    );
    drop(old);

    // Concurrent starts racing over one stale socket: exactly one wins.
    stale_socket(&dir.path().join("r.sock"));
    for round in 0..20 {
        let mut set = JoinSet::new();
        for _ in 0..8 {
            let d = d.clone();
            set.spawn(async move { listen_local("unix:r.sock", &d).await.ok() });
        }
        let won: Vec<LocalListener> = set.join_all().await.into_iter().flatten().collect();
        assert_eq!(
            won.len(),
            1,
            "round {round}: {} listeners won, want 1",
            won.len()
        );
        for ln in won {
            leave_stale(ln);
        }
    }
}

/// A socket whose connect probe fails with `PermissionDenied` (not
/// `ConnectionRefused`) must NOT be unlinked.
#[tokio::test]
async fn listen_local_does_not_unlink_on_permission_denied() {
    let dir = short_dir();
    let d = dir.path().to_string_lossy().into_owned();
    let sock = dir.path().join("denied.sock");
    let live = std::os::unix::net::UnixListener::bind(&sock).expect("bind");
    std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o000)).expect("chmod");

    // If running as root, connect ignores mode 0000 and succeeds (also refusing to unlink).
    let res = listen_local("unix:denied.sock", &d).await;
    assert!(res.is_err(), "expected error probing mode-0000 socket");
    assert!(sock.exists(), "socket must not be unlinked on probe error");

    std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    drop(live);
}

#[tokio::test]
async fn check_local_socket() {
    let dir = short_dir();
    let d = dir.path().to_string_lossy().into_owned();
    let err = check_local_with_token("unix:s.sock", &d, "")
        .await
        .expect_err("check passed with no socket");
    assert_eq!(
        err,
        format!(
            "check unix:s.sock: Get \"http://local/requests\": dial unix {d}/s.sock: connect: \
             no such file or directory"
        )
    );

    let ln = listen_local("unix:s.sock", &d).await.expect("listen");
    let h = Fixed::new(Some("/requests"), "");
    let stop = CancellationToken::new();
    let srv = tokio::spawn(ln.serve(h.clone(), stop.clone()));
    check_local_with_token("unix:s.sock", &d, "")
        .await
        .expect("check of a served socket");
    check_local_with_token(&format!("unix:{d}/s.sock"), "/nowhere", "")
        .await
        .expect("check by absolute path");
    h.status.store(500, Ordering::SeqCst);
    let err = check_local_with_token("unix:s.sock", &d, "")
        .await
        .expect_err("check passed on a 500");
    assert_eq!(err, "check unix:s.sock: 500 Internal Server Error");

    stale_socket(&dir.path().join("stale.sock"));
    let err = check_local_with_token("unix:stale.sock", &d, "")
        .await
        .expect_err("check passed on a stale socket");
    assert!(
        err.ends_with("stale.sock: connect: connection refused"),
        "{err}"
    );
    stop.cancel();
    let _ = srv.await;
}

#[tokio::test]
async fn check_subcommand() {
    let cli = Cli::try_parse_from(["model-loader", "check", "unix:/run/x.sock"]).expect("parse");
    let Command::Check(c) = cli.command else {
        panic!("expected check subcommand");
    };
    assert_eq!(c.addr, "unix:/run/x.sock");

    let (addr, ts) = test_server(Fixed::new(Some("/requests"), "")).await;
    check_local_with_token(&addr, "/var/lib/model-loader", "")
        .await
        .expect("check of a served API");
    close_server(ts).await;
    let err = check_local_with_token(&addr, "/var/lib/model-loader", "")
        .await
        .expect_err("check with nothing listening");
    assert_eq!(
        err,
        format!(
            "check {addr}: Get \"http://local/requests\": dial tcp {addr}: connect: connection refused"
        )
    );
}

#[tokio::test]
async fn local_token_tcp() {
    let base = [
        "model-loader",
        "serve",
        "--mode",
        "both",
        "--catalog",
        "/tmp/catalog.toml",
        "--local-listen",
        "127.0.0.1:0",
    ];
    let err = parse_serve_with_token(&base, "").expect_err("TCP --local-listen with no token");
    assert!(
        err.contains(LOCAL_TOKEN_ENV),
        "{err}, want an error naming {LOCAL_TOKEN_ENV}"
    );
    parse_serve_with_token(
        &[
            "model-loader",
            "serve",
            "--mode",
            "both",
            "--catalog",
            "/tmp/catalog.toml",
            "--local-listen",
            "unix:s.sock",
        ],
        "",
    )
    .expect("unix --local-listen with no token");
    parse_serve_with_token(&base, "s3cret").expect("TCP --local-listen with token");

    let h = server::with_token(Fixed::new(None, ""), "s3cret");
    let (addr, ts) = test_server(h).await;
    check_local_with_token(&addr, "", "s3cret")
        .await
        .expect("check with the token");
    for tok in ["", "wrong", "s3cret2"] {
        let err = check_local_with_token(&addr, "", tok)
            .await
            .expect_err("check with a wrong token");
        assert_eq!(
            err,
            format!("check {addr}: 401 Unauthorized"),
            "token {tok:?}"
        );
    }
    close_server(ts).await;
}

#[tokio::test]
async fn listen_local_tcp() {
    let ln = listen_local("127.0.0.1:0", "/nowhere")
        .await
        .expect("listen");
    let addr = ln.addr();
    assert!(addr.starts_with("127.0.0.1:"), "{addr}");
    let err = listen_local(&addr, "").await.err().expect("second bind");
    assert_eq!(
        err,
        format!("listen tcp {addr}: bind: address already in use")
    );
}
