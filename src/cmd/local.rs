//! The local request API's listener (`-local-listen`) and its health check
//! (`-check`): a unix socket guarded by a lock file, or TCP with a token.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Empty;
use hyper_util::rt::TokioIo;
use model_loader::server::{self, Handler};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

use super::gofmt::{errno_text, join};
use super::gonet;

/// Names the environment variable holding the local API's token. It is
/// read from the environment, like HF_TOKEN, to keep it out of argv.
/// Unset: the local API has no authentication.
pub const LOCAL_TOKEN_ENV: &str = "MODEL_LOADER_LOCAL_TOKEN";

/// The local API's token, trimmed; empty if unset.
pub fn local_token() -> String {
    std::env::var_os(LOCAL_TOKEN_ENV)
        .map(|v| v.to_string_lossy().trim().to_string())
        .unwrap_or_default()
}

/// Bounds `-check`, so a wedged daemon fails a health check rather than
/// hanging it.
const CHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// The URL `-check` asks for, as Go's client errors quote it.
const CHECK_URL: &str = "http://local/requests";

/// `addr` as `-local-listen` takes it: `Some(path)` for `unix:PATH`, PATH
/// relative to `store_dir` unless absolute; `None` for TCP.
fn unix_path(addr: &str, store_dir: &str) -> Option<String> {
    let path = addr.strip_prefix("unix:")?;
    Some(if path.starts_with('/') {
        path.to_string()
    } else {
        join(store_dir, path)
    })
}

/// Asks the local request API at `addr` (as `-local-listen` takes it, a
/// relative unix path being under `store_dir`) for its request list, with
/// the token if one is set, and returns Ok if it answers 200. It proves
/// more than a TCP check of `-listen` can: that the socket a consumer uses
/// is there, is not stale, and is served.
pub async fn check_local(addr: &str, store_dir: &str) -> Result<(), String> {
    let token = local_token();
    let path = unix_path(addr, store_dir);
    let get = async {
        match &path {
            Some(path) => {
                let c = UnixStream::connect(path)
                    .await
                    .map_err(|e| format!("dial unix {path}: connect: {}", errno_text(&e)))?;
                get_requests(c, &token).await
            }
            None => get_requests(gonet::dial_tcp(addr).await?, &token).await,
        }
    };
    let status = match tokio::time::timeout(CHECK_TIMEOUT, get).await {
        Err(_) => {
            return Err(format!(
                "check {addr}: Get \"{CHECK_URL}\": context deadline exceeded \
                 (Client.Timeout exceeded while awaiting headers)"
            ));
        }
        Ok(Err(e)) => return Err(format!("check {addr}: Get \"{CHECK_URL}\": {e}")),
        Ok(Ok(status)) => status,
    };
    if status.0 != 200 {
        return Err(format!("check {addr}: {}", status.1));
    }
    Ok(())
}

/// Sends `GET /requests` on `io` and returns the response's status code
/// and Go's `resp.Status` text ("401 Unauthorized").
async fn get_requests<S>(io: S, token: &str) -> Result<(u16, String), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let hyper_err = |e: hyper::Error| {
        if e.is_incomplete_message() || e.is_closed() || e.is_canceled() {
            "EOF".to_string()
        } else {
            e.to_string()
        }
    };
    let (mut send, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
        .await
        .map_err(hyper_err)?;
    let conn = tokio::spawn(conn);
    let mut req = http::Request::get("/requests").header(http::header::HOST, "local");
    if !token.is_empty() {
        req = req.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let req = req.body(Empty::<Bytes>::new()).map_err(|e| e.to_string())?;
    let resp = send.send_request(req).await.map_err(hyper_err);
    conn.abort();
    let resp = resp?;
    let code = resp.status();
    let reason = resp
        .extensions()
        .get::<hyper::ext::ReasonPhrase>()
        .map(|r| String::from_utf8_lossy(r.as_bytes()).into_owned())
        .or_else(|| code.canonical_reason().map(str::to_string))
        .unwrap_or_default();
    Ok((code.as_u16(), format!("{} {reason}", code.as_u16())))
}

/// Where the local request API listens.
pub enum LocalListener {
    /// A TCP host:port.
    Tcp(TcpListener),
    /// A unix socket and the lock on it.
    Unix(LockedListener),
}

impl LocalListener {
    /// The address as Go's `ln.Addr()` prints it: the socket's path, or
    /// ip:port.
    pub fn addr(&self) -> String {
        match self {
            LocalListener::Tcp(ln) => ln.local_addr().map(|a| a.to_string()).unwrap_or_default(),
            LocalListener::Unix(l) => l.path.clone(),
        }
    }

    /// Serves `h` until the future is dropped (Go's `Serve`, then `Close`).
    /// A socket is removed and its lock released when serving ends.
    pub async fn serve(self, h: Arc<dyn Handler>) -> std::io::Result<()> {
        match self {
            LocalListener::Tcp(ln) => server::serve_tcp(ln, h, CancellationToken::new()).await,
            LocalListener::Unix(mut l) => {
                let Some(ln) = l.ln.take() else {
                    return Ok(());
                };
                // l (the unlink and the lock) is dropped after the serving
                // future, which owns the listener.
                server::serve_unix(ln, h, CancellationToken::new()).await
            }
        }
    }
}

/// A unix socket listener that holds an exclusive lock on `PATH.lock`
/// while it is open. Dropping it closes the socket, removes its path (as
/// Go's `UnixListener.Close`), then releases the lock.
pub struct LockedListener {
    ln: Option<UnixListener>,
    path: String,
    unlink: bool,
    lock: Option<File>,
}

impl LockedListener {
    /// The listener, while it has not been handed to [`LocalListener::serve`].
    #[cfg(test)]
    pub fn listener(&self) -> Option<&UnixListener> {
        self.ln.as_ref()
    }

    /// Go's `SetUnlinkOnClose`: whether dropping it removes the socket.
    #[cfg(test)]
    pub fn set_unlink_on_close(&mut self, unlink: bool) {
        self.unlink = unlink;
    }
}

impl Drop for LockedListener {
    fn drop(&mut self) {
        drop(self.ln.take());
        if self.unlink {
            let _ = std::fs::remove_file(&self.path);
        }
        drop(self.lock.take());
    }
}

/// Listens on `addr` for the local request API: `unix:PATH` is a unix
/// socket, PATH relative to `store_dir` unless absolute; anything else is a
/// TCP host:port.
///
/// For a socket, an exclusive lock on PATH.lock is taken first and held
/// until the listener closes, so two processes starting at once cannot both
/// remove and bind the path. With the lock held, a socket left by an
/// earlier run is removed, but only a socket that nothing answers on: a
/// path that is not a socket, or one an older model-loader without the
/// lock is serving, is an error. The socket is mode 0660, so the owner and
/// its group (the consumer's, in a deployment) can use it.
pub async fn listen_local(addr: &str, store_dir: &str) -> Result<LocalListener, String> {
    let Some(path) = unix_path(addr, store_dir) else {
        return gonet::listen_tcp(addr).await.map(LocalListener::Tcp);
    };
    let lock_path = format!("{path}.lock");
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(|e| format!("local api: open {lock_path}: {}", errno_text(&e)))?;
    // SAFETY: flock on a file descriptor this function owns.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(format!("local api: {path} is in use by another process"));
    }
    let ln = listen_socket(&path).await?;
    Ok(LocalListener::Unix(LockedListener {
        ln: Some(ln),
        path,
        unlink: true,
        lock: Some(lock),
    }))
}

/// Removes a stale socket at `path` and listens there, mode 0660.
async fn listen_socket(path: &str) -> Result<UnixListener, String> {
    if let Ok(info) = std::fs::symlink_metadata(path) {
        if !info.file_type().is_socket() {
            return Err(format!("local api: {path} exists and is not a socket"));
        }
        let dial = tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(path)).await;
        if let Ok(Ok(c)) = dial {
            drop(c);
            return Err(format!("local api: {path} is in use by another process"));
        }
        std::fs::remove_file(path).map_err(|e| {
            format!(
                "local api: remove stale socket: remove {path}: {}",
                errno_text(&e)
            )
        })?;
    }
    // The mode is set before anything is served on it. (The umask is not
    // changed for this: it is the whole process's, and stays 022.)
    let ln = UnixListener::bind(path)
        .map_err(|e| format!("local api: listen unix {path}: bind: {}", errno_text(&e)))?;
    if let Err(e) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660)) {
        drop(ln);
        let _ = std::fs::remove_file(path);
        return Err(format!("local api: chmod {path}: {}", errno_text(&e)));
    }
    Ok(ln)
}
