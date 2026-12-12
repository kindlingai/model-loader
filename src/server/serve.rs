//! Hardened HTTP/1.1 TCP and unix socket server loop built over `hyper` 1.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::{TokioIo, TokioTimer};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::http::{Handler, serve_request};

/// Bounds how long a client may take to send HTTP request headers.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Bounds graceful drain of active connections after shutdown is signaled.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(8);
/// Maximum simultaneous HTTP connections accepted by one listener.
const MAX_CONNS: usize = 1024;

#[cfg(unix)]
fn setsockopt_int(fd: libc::c_int, level: libc::c_int, opt: libc::c_int, val: libc::c_int) {
    // SAFETY: `fd` is an open socket owned by the caller and `val` is a valid `c_int`.
    unsafe {
        let len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        libc::setsockopt(fd, level, opt, (&raw const val).cast(), len);
    }
}

/// Configures TCP keepalive (and `TCP_USER_TIMEOUT` on Linux) on accepted
/// connections so dead peers time out instead of pinning server tasks.
fn configure_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    #[cfg(unix)]
    configure_keepalive(stream);
}

#[cfg(unix)]
fn configure_keepalive(stream: &TcpStream) {
    use std::os::fd::AsRawFd;
    let fd = stream.as_raw_fd();
    setsockopt_int(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
    #[cfg(target_os = "linux")]
    {
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 15);
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 5);
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3);
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, 30_000);
    }
    #[cfg(target_os = "macos")]
    {
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPALIVE, 15);
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 5);
        setsockopt_int(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3);
    }
}

/// Serves HTTP/1.1 on `ln` with `h` until `shutdown` is cancelled, then drains
/// active connections within [`SHUTDOWN_DRAIN_TIMEOUT`].
pub async fn serve_tcp(
    ln: TcpListener,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()> {
    serve(
        || async {
            let (s, _) = ln.accept().await?;
            configure_tcp(&s);
            Ok(s)
        },
        h,
        shutdown,
    )
    .await
}

/// Serves HTTP/1.1 on unix socket listener `ln` until `shutdown` is cancelled.
#[cfg(unix)]
pub async fn serve_unix(
    ln: UnixListener,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()> {
    serve(|| async { ln.accept().await.map(|(s, _)| s) }, h, shutdown).await
}

async fn serve<S, A, F>(
    mut accept: A,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    A: FnMut() -> F,
    F: std::future::Future<Output = io::Result<S>>,
{
    let mut conns = JoinSet::new();
    let mut delay = Duration::ZERO;
    loop {
        if conns.len() >= MAX_CONNS {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = conns.join_next() => continue,
            }
        }
        let stream = tokio::select! {
            _ = shutdown.cancelled() => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => continue,
            r = accept() => r,
        };
        let stream = match stream {
            Ok(s) => {
                delay = Duration::ZERO;
                s
            }
            Err(e) if temporary(&e) => {
                delay = if delay.is_zero() {
                    Duration::from_millis(5)
                } else {
                    (delay * 2).min(Duration::from_secs(1))
                };
                crate::logf!("http: Accept error: {e}; retrying in {delay:?}");
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(e) => return Err(e),
        };
        let (h, stop) = (h.clone(), shutdown.clone());
        conns.spawn(async move {
            let svc =
                hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let h = h.clone();
                    async move { Ok::<_, std::convert::Infallible>(serve_request(&*h, req).await) }
                });
            let conn = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT)
                .title_case_headers(true)
                .serve_connection(TokioIo::new(stream), svc);
            tokio::pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                _ = stop.cancelled() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                }
            }
        });
    }
    let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    conns.abort_all();
    while conns.join_next().await.is_some() {}
    Ok(())
}

fn temporary(e: &io::Error) -> bool {
    #[cfg(unix)]
    if matches!(
        e.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM | libc::ECONNABORTED)
    ) {
        return true;
    }
    e.kind() == io::ErrorKind::ConnectionAborted
}
