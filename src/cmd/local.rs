//! Local request API listener (`--local-listen`) and health probe (`check`):
//! either a Unix domain socket guarded by a lock file, or TCP with a bearer token.

#[cfg(unix)]
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt};
#[cfg(unix)]
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Empty;
use hyper_util::rt::TokioIo;
use model_loader::env::local_token;
use model_loader::server::{self, Handler};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
use super::net::errno_text;
use super::net::{self};

/// Timeout for `model-loader check`.
const CHECK_TIMEOUT: Duration = Duration::from_secs(3);

/// Request URL label reported in probe errors.
const CHECK_URL: &str = "http://local/requests";

/// Aborts a spawned task if dropped before completion.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Resolves `unix:PATH` relative to `store_dir` unless absolute; returns `None` for TCP.
#[cfg(unix)]
fn unix_path(addr: &str, store_dir: &str) -> Option<String> {
    let path = addr.strip_prefix("unix:")?;
    if path.starts_with('/') || store_dir.is_empty() {
        Some(path.to_string())
    } else {
        Some(
            Path::new(store_dir)
                .join(path)
                .to_string_lossy()
                .into_owned(),
        )
    }
}

/// Probes the local request API at `addr` using `MODEL_LOADER_LOCAL_TOKEN` if set.
pub async fn check_local(addr: &str, store_dir: &str) -> Result<(), String> {
    let token = local_token();
    check_local_with_token(addr, store_dir, &token).await
}

/// Probes the local request API at `addr` with an explicit bearer `token`
/// (empty for unauthenticated probes), returning `Ok(())` on HTTP 200.
#[cfg_attr(windows, allow(unused_variables))]
pub async fn check_local_with_token(
    addr: &str,
    store_dir: &str,
    token: &str,
) -> Result<(), String> {
    let get = async {
        #[cfg(unix)]
        if let Some(path) = unix_path(addr, store_dir) {
            let c = UnixStream::connect(&path)
                .await
                .map_err(|e| format!("dial unix {path}: connect: {}", errno_text(&e)))?;
            return get_requests(c, token).await;
        }
        get_requests(net::dial_tcp(addr).await?, token).await
    };
    let status = match tokio::time::timeout(CHECK_TIMEOUT, get).await {
        Err(_) => {
            return Err(format!(
                "check {addr}: Get \"{CHECK_URL}\": context deadline exceeded"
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

/// Issues `GET /requests` over `io` and returns `(status_code, status_line)`.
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
    let _conn = AbortOnDrop(tokio::spawn(conn));
    let mut req = http::Request::get("/requests").header(http::header::HOST, "local");
    if !token.is_empty() {
        req = req.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let req = req.body(Empty::<Bytes>::new()).map_err(|e| e.to_string())?;
    let resp = send.send_request(req).await.map_err(hyper_err)?;
    let code = resp.status();
    let reason = resp
        .extensions()
        .get::<hyper::ext::ReasonPhrase>()
        .map(|r| String::from_utf8_lossy(r.as_bytes()).into_owned())
        .or_else(|| code.canonical_reason().map(str::to_string))
        .unwrap_or_default();
    Ok((code.as_u16(), format!("{} {reason}", code.as_u16())))
}

/// Listener for the local request API.
pub enum LocalListener {
    /// TCP `host:port`.
    Tcp(TcpListener),
    /// Unix socket with its exclusive lock file.
    #[cfg(unix)]
    Unix(LockedListener),
}

impl LocalListener {
    /// Human-readable bound address (socket path or `ip:port`).
    pub fn addr(&self) -> String {
        match self {
            LocalListener::Tcp(ln) => ln.local_addr().map(|a| a.to_string()).unwrap_or_default(),
            #[cfg(unix)]
            LocalListener::Unix(l) => l.path.clone(),
        }
    }

    /// Serves `h` until `stop` is cancelled. For Unix sockets, unlinks the
    /// socket and releases the lock file when serving finishes.
    pub async fn serve(self, h: Arc<dyn Handler>, stop: CancellationToken) -> io::Result<()> {
        match self {
            LocalListener::Tcp(ln) => server::serve_tcp(ln, h, stop).await,
            #[cfg(unix)]
            LocalListener::Unix(mut l) => {
                let Some(ln) = l.ln.take() else {
                    return Ok(());
                };
                server::serve_unix(ln, h, stop).await
            }
        }
    }
}

/// Unix socket listener holding an exclusive `flock` on `PATH.lock` until dropped.
#[cfg(unix)]
pub struct LockedListener {
    ln: Option<UnixListener>,
    path: String,
    unlink: bool,
    lock: Option<File>,
}

#[cfg(unix)]
impl LockedListener {
    #[cfg(test)]
    pub fn listener(&self) -> Option<&UnixListener> {
        self.ln.as_ref()
    }

    #[cfg(test)]
    pub fn set_unlink_on_close(&mut self, unlink: bool) {
        self.unlink = unlink;
    }
}

#[cfg(unix)]
impl Drop for LockedListener {
    fn drop(&mut self) {
        drop(self.ln.take());
        if self.unlink {
            let _ = std::fs::remove_file(&self.path);
        }
        drop(self.lock.take());
    }
}

/// Acquires a non-blocking exclusive `flock` on `fd`, retrying on `EINTR`.
#[cfg(unix)]
fn flock_exclusive_nb(fd: i32) -> io::Result<()> {
    loop {
        // SAFETY: `fd` is owned by the caller's open `File`.
        let rc = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(err);
    }
}

/// Binds the local request API on `addr`: `unix:PATH` (relative to `store_dir`
/// unless absolute) or TCP `host:port`.
#[cfg_attr(windows, allow(unused_variables))]
pub async fn listen_local(addr: &str, store_dir: &str) -> Result<LocalListener, String> {
    #[cfg(unix)]
    if let Some(path) = unix_path(addr, store_dir) {
        return listen_unix(path).await;
    }
    net::listen_tcp(addr).await.map(LocalListener::Tcp)
}

/// Binds the Unix socket at `path` under an exclusive lock on `PATH.lock`.
#[cfg(unix)]
async fn listen_unix(path: String) -> Result<LocalListener, String> {
    let lock_path = format!("{path}.lock");
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(|e| format!("local api: open {lock_path}: {}", errno_text(&e)))?;
    if let Err(e) = flock_exclusive_nb(lock.as_raw_fd()) {
        if e.kind() == io::ErrorKind::WouldBlock
            || e.raw_os_error() == Some(libc::EWOULDBLOCK)
            || e.raw_os_error() == Some(libc::EAGAIN)
        {
            return Err(format!("local api: {path} is in use by another process"));
        }
        return Err(format!("local api: lock {lock_path}: {}", errno_text(&e)));
    }
    let ln = listen_socket(&path).await?;
    Ok(LocalListener::Unix(LockedListener {
        ln: Some(ln),
        path,
        unlink: true,
        lock: Some(lock),
    }))
}

/// Binds a mode-0660 Unix socket at `path`, unlinking a stale socket only when
/// connecting to it fails with `ConnectionRefused`.
#[cfg(unix)]
async fn listen_socket(path: &str) -> Result<UnixListener, String> {
    if let Ok(info) = std::fs::symlink_metadata(path) {
        if !info.file_type().is_socket() {
            return Err(format!("local api: {path} exists and is not a socket"));
        }
        match tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
            Ok(Ok(c)) => {
                drop(c);
                return Err(format!("local api: {path} is in use by another process"));
            }
            Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path).map_err(|e| {
                    format!(
                        "local api: remove stale socket: remove {path}: {}",
                        errno_text(&e)
                    )
                })?;
            }
            Ok(Err(e)) => {
                return Err(format!("local api: probe {path}: {}", errno_text(&e)));
            }
            Err(_) => {
                return Err(format!(
                    "local api: probe {path}: timed out; refusing to remove socket"
                ));
            }
        }
    }
    let ln = UnixListener::bind(path)
        .map_err(|e| format!("local api: listen unix {path}: bind: {}", errno_text(&e)))?;
    if let Err(e) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660)) {
        drop(ln);
        let _ = std::fs::remove_file(path);
        return Err(format!("local api: chmod {path}: {}", errno_text(&e)));
    }
    Ok(ln)
}
