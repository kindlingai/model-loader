//! Test helpers: Go's `TestMain` (chunk size 1), the fakes and store the
//! Go tests share, and a raw HTTP/1.1 client to see responses as they are
//! on the wire.

use std::io::Cursor;
use std::net::SocketAddr;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use http_body_util::Full;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use super::gohttp::{Handler, serve_request, serve_tcp};
use super::{StatusProvider, StatusResponse};
use crate::store::{
    DEFAULT_SEGMENT_SIZE, FileManifest, HashInput, Manifest, Store, set_chunk_size,
};

static CHUNK_LOCK: Mutex<()> = Mutex::new(());

/// Holds the process-wide chunk size at a value for one test (Go's
/// `TestMain` sets it to 1 for the package).
pub(crate) struct ChunkGuard {
    _g: MutexGuard<'static, ()>,
}

impl Drop for ChunkGuard {
    fn drop(&mut self) {
        set_chunk_size(DEFAULT_SEGMENT_SIZE);
    }
}

/// Sets the chunk size to `n` until the guard is dropped.
pub(crate) fn with_chunk(n: i64) -> ChunkGuard {
    let g = CHUNK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    set_chunk_size(n);
    ChunkGuard { _g: g }
}

/// Go's `fakeStatus`.
#[derive(Default)]
pub(crate) struct FakeStatus(pub StatusResponse);

impl StatusProvider for FakeStatus {
    fn status(&self) -> StatusResponse {
        self.0.clone()
    }
}

/// A fake status provider with no status.
pub(crate) fn fake() -> Arc<dyn StatusProvider> {
    Arc::new(FakeStatus::default())
}

/// The content of `a.txt` in [`setup_store`].
pub(crate) const CONTENT: &[u8] = b"hello world, this is a test file";

/// Go's `setupStore`: a store holding m@r1 with one verified file `a.txt`.
pub(crate) fn setup_store(dir: &std::path::Path) -> (Store, Manifest) {
    let st = Store::open(dir).unwrap();
    let mut m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a.txt".into(),
            size: CONTENT.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(|_| Ok(HashInput::Reader(Box::new(Cursor::new(CONTENT)))))
        .unwrap();
    st.save_manifest(&m).unwrap();
    let f = st.ensure_file("m", "r1", &m.files[0]).unwrap();
    f.write_all_at(CONTENT, 0).unwrap();
    drop(f);
    let rs = st.load_state(&m).unwrap();
    let mut fs = rs.file_state(&m.files[0]);
    fs.segments_done.iter_mut().for_each(|d| *d = true);
    fs.complete = true;
    rs.set_file_state(fs);
    st.save_state(&rs).unwrap();
    (st, m)
}

/// Serves `h` on a local port until the token is cancelled (Go's
/// `httptest.NewServer`).
pub(crate) async fn start(h: Arc<dyn Handler>) -> (SocketAddr, CancellationToken) {
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    let stop = CancellationToken::new();
    tokio::spawn(serve_tcp(ln, h, stop.clone()));
    (addr, stop)
}

/// A response as read off the wire.
#[derive(Debug)]
pub(crate) struct Resp {
    pub status: u16,
    /// Header lines in order, names as sent.
    pub headers: Vec<(String, String)>,
    /// The body, de-chunked.
    pub body: Vec<u8>,
    /// Whether the body was chunked.
    pub chunked: bool,
}

impl Resp {
    /// The first value of header `name` (any case), or "".
    pub fn header(&self, name: &str) -> &str {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// Sends `method target` with `headers` and `body` on a new connection
/// (with `Connection: close`) and reads the response to the end.
pub(crate) async fn send(
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Resp {
    let mut c = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {target} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if !body.is_empty() || method == "PUT" {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    req.push_str("\r\n");
    let mut raw = req.into_bytes();
    raw.extend_from_slice(body);
    c.write_all(&raw).await.unwrap();
    let mut out = Vec::new();
    c.read_to_end(&mut out).await.unwrap();
    parse(&out)
}

/// `GET target`.
pub(crate) async fn get(addr: SocketAddr, target: &str) -> Resp {
    send(addr, "GET", target, &[], b"").await
}

/// Parses a raw HTTP/1.1 response read to the end of the connection.
pub(crate) fn parse(raw: &[u8]) -> Resp {
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("end of headers");
    let head = String::from_utf8_lossy(&raw[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap();
    let status = status_line.split(' ').nth(1).unwrap().parse().unwrap();
    let headers: Vec<(String, String)> = lines
        .map(|l| {
            let (k, v) = l.split_once(':').unwrap();
            (k.to_string(), v.trim().to_string())
        })
        .collect();
    let mut rest = &raw[end + 4..];
    let chunked = headers
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && v == "chunked");
    let body = if chunked {
        let mut body = Vec::new();
        loop {
            let i = rest.windows(2).position(|w| w == b"\r\n").unwrap();
            let n = usize::from_str_radix(std::str::from_utf8(&rest[..i]).unwrap(), 16).unwrap();
            rest = &rest[i + 2..];
            if n == 0 {
                break;
            }
            body.extend_from_slice(&rest[..n]);
            rest = &rest[n + 2..];
        }
        body
    } else {
        rest.to_vec()
    };
    Resp {
        status,
        headers,
        body,
        chunked,
    }
}

/// Answers a request through `h` in process, as Go's
/// `httptest.NewRecorder` with `ServeHTTP`: status, headers, whole body.
pub(crate) async fn record(
    h: &dyn Handler,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
) -> (u16, http::HeaderMap, Vec<u8>) {
    use http_body_util::BodyExt;
    let mut b = http::Request::builder().method(method).uri(target);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let req = b.body(Full::new(Bytes::new())).unwrap();
    let resp = serve_request(h, req).await;
    let (parts, body) = resp.into_parts();
    let body = body.collect().await.unwrap().to_bytes().to_vec();
    (parts.status.as_u16(), parts.headers, body)
}
