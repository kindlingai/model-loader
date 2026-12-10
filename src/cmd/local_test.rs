//! Go `cmd/model-loader/local_test.go`.

use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::Ordering;

use model_loader::server;
use tokio::task::JoinSet;

use super::cmd::local::LocalListener;
use super::main_test::{ENV, Fixed, args, close_server, set_env, test_server};
use super::*;

/// A short temporary directory: unix socket paths are limited.
fn short_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("ml")
        .tempdir_in("/tmp")
        .expect("tempdir")
}

/// The unix listener inside `ln`, which a test closes without removing the
/// socket, so it is stale.
fn leave_stale(ln: LocalListener) {
    match ln {
        LocalListener::Unix(mut l) => {
            assert!(l.listener().is_some());
            l.set_unlink_on_close(false);
        }
        LocalListener::Tcp(_) => panic!("want a unix listener"),
    }
}

/// A socket left behind: the file is there, nothing serves it.
fn stale_socket(path: &Path) {
    let l = std::os::unix::net::UnixListener::bind(path).expect("bind");
    drop(l); // std does not remove the path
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
    leave_stale(ln); // stale now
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

    // A live socket of an older model-loader, which takes no lock, is not
    // taken over either.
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

    // Many starting at once over one stale socket: exactly one wins.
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

/// -check passes only for a local API that answers: not a missing socket,
/// a stale one no process serves, or a server that answers an error.
#[tokio::test]
async fn check_local_socket() {
    let _env = ENV.lock().await;
    let dir = short_dir();
    let d = dir.path().to_string_lossy().into_owned();
    let err = check_local("unix:s.sock", &d)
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
    let srv = tokio::spawn(ln.serve(h.clone()));
    check_local("unix:s.sock", &d)
        .await
        .expect("check of a served socket");
    check_local(&format!("unix:{d}/s.sock"), "/nowhere")
        .await
        .expect("check by absolute path");
    h.status.store(500, Ordering::SeqCst);
    let err = check_local("unix:s.sock", &d)
        .await
        .expect_err("check passed on a 500");
    assert_eq!(err, "check unix:s.sock: 500 Internal Server Error");

    stale_socket(&dir.path().join("stale.sock"));
    let err = check_local("unix:stale.sock", &d)
        .await
        .expect_err("check passed on a stale socket");
    assert!(
        err.ends_with("stale.sock: connect: connection refused"),
        "{err}"
    );
    srv.abort();
    let _ = srv.await;
}

/// -check needs no other flags, as a probe has none of the daemon's.
#[tokio::test]
async fn check_flag() {
    let _env = ENV.lock().await;
    let cfg = parse_flags(&args(&["-check", "unix:/run/x.sock"])).expect("parse_flags");
    assert_eq!(cfg.check, "unix:/run/x.sock");
    let (addr, ts) = test_server(Fixed::new(Some("/requests"), "")).await;
    run(&args(&["-check", &addr]))
        .await
        .expect("run -check of a served API");
    close_server(ts).await;
    let err = run(&args(&["-check", &addr]))
        .await
        .expect_err("run -check with nothing listening");
    assert_eq!(
        err,
        format!(
            "check {addr}: Get \"http://local/requests\": dial tcp {addr}: connect: connection refused"
        )
    );
}

/// A TCP local API needs a token, and then answers only requests that
/// carry it; -check sends it.
#[tokio::test]
async fn local_token_tcp() {
    let _env = ENV.lock().await;
    set_env(LOCAL_TOKEN_ENV, "");
    let a = args(&[
        "-mode=both",
        "-catalog=/tmp/catalog.yaml",
        "-local-listen=127.0.0.1:0",
    ]);
    let err = parse_flags(&a).expect_err("TCP -local-listen with no token");
    assert!(
        err.contains(LOCAL_TOKEN_ENV),
        "{err}, want an error naming {LOCAL_TOKEN_ENV}"
    );
    let mut unix = a.clone();
    unix.push("-local-listen=unix:s.sock".into());
    parse_flags(&unix).expect("unix -local-listen with no token");
    set_env(LOCAL_TOKEN_ENV, " s3cret\n");
    parse_flags(&a).expect("TCP -local-listen with a token");

    let h = server::with_token(Fixed::new(None, ""), "s3cret");
    let (addr, ts) = test_server(h).await;
    check_local(&addr, "").await.expect("check with the token");
    for tok in ["", "wrong", "s3cret2"] {
        set_env(LOCAL_TOKEN_ENV, tok);
        let err = check_local(&addr, "")
            .await
            .expect_err("check with a wrong token");
        assert_eq!(
            err,
            format!("check {addr}: 401 Unauthorized"),
            "token {tok:?}"
        );
    }
    set_env(LOCAL_TOKEN_ENV, "");
    close_server(ts).await;
}

/// The local API on TCP: listen_local's TCP side, and its address.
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
