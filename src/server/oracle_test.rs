//! The Rust server answers as the Go one does, on the wire: every request
//! in `testdata/oracle.json` gets the status, headers (all but Date) and
//! body the Go package gave it. `testdata/oracle/main.go` recorded them
//! (see its header to run it again); the fixtures here are its own.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt};
use serde::Deserialize;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use super::testutil::{send, start, with_chunk};
use super::*;
use crate::catalog::Pieces;
use crate::request::{self, Request as NamedRequest};
use crate::store::{
    ERR_CHECK_FAILED, FileManifest, HashInput, Manifest, RangeCheck, Store, format_checks,
};

const T0: OffsetDateTime = time::macros::datetime!(2026-10-24 15:00:00.123456 UTC);

#[derive(Deserialize)]
struct Case {
    api: String,
    method: String,
    target: String,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    body: String,
    status: u16,
    header: Vec<String>,
    chunked: bool,
    resp: String,
}

/// Go's `addFile`.
fn add_file(st: &Store, model: &str, revision: &str, files: &[(&str, &[u8])], held: bool) {
    let mut files = files.to_vec();
    files.sort_by_key(|(p, _)| *p);
    let mut m = Manifest {
        model: model.into(),
        revision: revision.into(),
        files: files
            .iter()
            .map(|(p, b)| FileManifest {
                path: p.to_string(),
                size: b.len() as i64,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    m.build_segment_hashes(|p| {
        let b = files.iter().find(|(q, _)| *q == p).unwrap().1.to_vec();
        Ok(HashInput::Reader(Box::new(Cursor::new(b))))
    })
    .unwrap();
    st.save_manifest(&m).unwrap();
    for fm in &m.files {
        let f = st.ensure_file(model, revision, fm).unwrap();
        let b = files.iter().find(|(q, _)| *q == fm.path).unwrap().1;
        f.write_all_at(b, 0).unwrap();
    }
    if !held {
        return;
    }
    let rs = st.load_state(&m).unwrap();
    for fm in &m.files {
        let mut fs = rs.file_state(fm);
        fs.segments_done.iter_mut().for_each(|d| *d = true);
        fs.complete = true;
        rs.set_file_state(fs);
    }
    st.save_state(&rs).unwrap();
}

fn binary(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i * 7) as u8).collect()
}

struct Status;

impl StatusProvider for Status {
    fn status(&self) -> StatusResponse {
        StatusResponse {
            node_id: "n1".into(),
            roles: vec!["peer".into()],
            models: vec![ModelStatus {
                model: "m".into(),
                revision: "r1".into(),
                state: STATE_READY.into(),
                bytes_total: 32,
                bytes_done: 32,
                source: "peer:<nas>&".into(),
                updated_at: T0,
                ..Default::default()
            }],
            disk: Some(DiskStatus {
                budget_bytes: 1,
                used_bytes: 2,
                evictable_bytes: 3,
            }),
        }
    }

    fn as_cataloger(&self) -> Option<&dyn Cataloger> {
        Some(self)
    }
}

impl Cataloger for Status {
    fn cataloged(&self, model: &str, revision: &str) -> bool {
        model == "m" && revision == "r1"
    }
}

struct Reqs;

fn status(name: &str, state: &str) -> RequestStatus {
    RequestStatus {
        state: state.into(),
        bytes_total: 100,
        bytes_done: 50,
        dir: "/store/models/m/r1".into(),
        ..RequestStatus::new(NamedRequest {
            name: name.into(),
            pieces: Pieces {
                model: "m".into(),
                revision: "r1".into(),
                include: vec!["*.json".into()],
                ..Default::default()
            },
            priority: 10,
            created: T0,
            updated: T0,
        })
    }
}

impl Requests for Reqs {
    fn put_request(&self, mut r: NamedRequest) -> Result<RequestStatus, request::Error> {
        match r.name.as_str() {
            "bad" => {
                return Err(request::Error::Invalid(format!(
                    "no catalog model {}",
                    r.pieces.model
                )));
            }
            "fail" => return Err(request::Error::Other("disk full".into())),
            _ => {}
        }
        r.created = T0;
        r.updated = T0;
        Ok(RequestStatus {
            state: STATE_PENDING.into(),
            dir: "/d".into(),
            ..RequestStatus::new(r)
        })
    }

    fn request_status(&self, name: &str) -> Option<RequestStatus> {
        (name == "x").then(|| status("x", STATE_DOWNLOADING))
    }

    fn wait_request<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        name: &'a str,
    ) -> BoxFuture<'a, Option<RequestStatus>> {
        async move {
            match name {
                "ready" => Some(status(name, STATE_READY)),
                "inv" => {
                    let mut st = status(name, STATE_INVALID);
                    st.error = "no file nope".into();
                    Some(st)
                }
                "slow" => {
                    cancel.cancelled().await;
                    Some(status(name, STATE_DOWNLOADING))
                }
                _ => None,
            }
        }
        .boxed()
    }

    fn delete_request(&self, name: &str) -> Result<bool, request::Error> {
        match name {
            "x" => Ok(true),
            "err" => Err(request::Error::Other("boom".into())),
            _ => Ok(false),
        }
    }

    fn list_requests(&self) -> Vec<RequestStatus> {
        (0..20)
            .map(|i| status(&format!("r{i}"), STATE_PENDING))
            .collect()
    }

    fn catalog_models(&self) -> Vec<CatalogModel> {
        vec![
            CatalogModel {
                name: "glm".into(),
                revision: "main".into(),
                source: CatalogSource {
                    kind: "huggingface".into(),
                    repo: "org/glm".into(),
                    ..Default::default()
                },
            },
            CatalogModel {
                name: "small".into(),
                revision: "v1".into(),
                source: CatalogSource {
                    kind: "http".into(),
                    url: "https://files.example/small/".into(),
                    ..Default::default()
                },
            },
        ]
    }
}

struct Pull;

impl Puller for Pull {
    fn manifest<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<Manifest, Error>> {
        async move {
            match model {
                "pm" => Ok(Manifest {
                    model: model.into(),
                    revision: revision.into(),
                    files: vec![FileManifest {
                        path: "f".into(),
                        size: 10,
                        segment_size: 4,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                "err" => Err(Error::other("origin down")),
                _ => Err(Error::not_pullable()),
            }
        }
        .boxed()
    }

    fn pull<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        revision: &'a str,
        path: &'a str,
        start: i64,
        end: i64,
        checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<(), Error>> {
        async move {
            if !checks.is_empty() {
                return Err(Error::check_failed(format!(
                    "{}: {ERR_CHECK_FAILED}",
                    format_checks(checks)
                )));
            }
            if revision == "r3" {
                return Err(Error::not_pullable());
            }
            Err(Error::other(format!(
                "origin: {path} [{start}, {end}) priority {}",
                priority()
            )))
        }
        .boxed()
    }
}

struct Relay;

fn relayed(status: u16, body: &'static [u8], kv: &[(&str, &str)]) -> RelayResponse {
    let mut headers = http::HeaderMap::new();
    for (k, v) in kv {
        headers.insert(
            http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
            v.parse().unwrap(),
        );
    }
    RelayResponse {
        status: http::StatusCode::from_u16(status).unwrap(),
        headers,
        body: futures_util::stream::once(async move { Ok(bytes::Bytes::from_static(body)) })
            .boxed(),
    }
}

impl Relayer for Relay {
    fn relayed_segments<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        _model: &'a str,
        _revision: &'a str,
    ) -> BoxFuture<'a, Vec<RelayedHolder>> {
        let h = RelayedHolder {
            node_id: "nas".into(),
            files: BTreeMap::from([(
                "w.bin".to_string(),
                FileSegments {
                    segments: 12,
                    held: vec![[0, 12]],
                    bits: None,
                },
            )]),
        };
        async move { vec![h] }.boxed()
    }

    fn relay<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
        model: &'a str,
        _revision: &'a str,
        path: &'a str,
        req: &'a Request,
    ) -> BoxFuture<'a, Result<(RelayResponse, DoneFn), Error>> {
        async move {
            let done: DoneFn = Box::new(|| {});
            let resp = match path {
                "relayed.bin" => relayed(
                    206,
                    b"hello",
                    &[
                        ("Content-Length", "5"),
                        ("Content-Range", "bytes 0-4/100"),
                        ("Accept-Ranges", "bytes"),
                        ("X-Segment-SHA256", "abc"),
                        ("X-Segment-Trust", "origin"),
                        ("X-Other", "dropped"),
                    ],
                ),
                "ct.bin" => relayed(
                    200,
                    b"\x00\x01",
                    &[
                        ("Content-Type", "application/x-test"),
                        ("Content-Length", "2"),
                    ],
                ),
                "check.bin" => {
                    return Err(Error::check_failed(format!("peer p: {ERR_CHECK_FAILED}")));
                }
                "fail.bin" => return Err(Error::other("peer p: boom")),
                _ if model == "nomf" || path == "a.bin" => {
                    let body = format!(
                        "relayed {} {}",
                        req.header("Range"),
                        req.header(HEADER_PRIORITY)
                    );
                    RelayResponse {
                        body: futures_util::stream::once(
                            async move { Ok(bytes::Bytes::from(body)) },
                        )
                        .boxed(),
                        ..relayed(200, b"", &[])
                    }
                }
                _ => return Err(Error::not_relayed()),
            };
            Ok((resp, done))
        }
        .boxed()
    }
}

#[tokio::test]
async fn answers_as_go() {
    let _c = with_chunk(1);
    let d = tempfile::tempdir().unwrap();
    let st = Store::open(d.path()).unwrap();
    let text: &[u8] = b"hello world, this is a test file";
    let bin = binary(3000);
    add_file(
        &st,
        "m",
        "r1",
        &[
            ("a.txt", text),
            ("d/b.bin", &bin),
            ("e.json", b"{\"a\": 1}\n"),
        ],
        true,
    );
    add_file(&st, "m", "rev/x", &[("a.txt", text)], true);
    add_file(&st, "m", "r2", &[("a.bin", b"0123456789")], false);
    add_file(&st, "m", "r3", &[("a.bin", b"0123456789")], false);

    let (lan, _s1) = start(Arc::new(Server::new(st.clone(), Arc::new(Status)))).await;
    let (local, _s2) = start(with_token(new_local(Arc::new(Reqs)), "tok")).await;
    let mut ps = Server::new(st.clone(), Arc::new(Status));
    ps.set_puller(Arc::new(Pull));
    let (pull, _s3) = start(Arc::new(ps)).await;
    let mut rs = Server::new(st, Arc::new(Status));
    rs.set_relayer(Arc::new(Relay));
    let (relay, _s4) = start(Arc::new(rs)).await;

    let cases: Vec<Case> =
        serde_json::from_str(include_str!("testdata/oracle.json")).expect("oracle.json");
    assert!(cases.len() > 130);
    let mut failed = Vec::new();
    for c in &cases {
        let addr = match c.api.as_str() {
            "local" => local,
            "pull" => pull,
            "relay" => relay,
            _ => lan,
        };
        let headers: Vec<(&str, &str)> = c
            .headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let r = send(addr, &c.method, &c.target, &headers, c.body.as_bytes()).await;
        let mut got: Vec<String> = r
            .headers
            .iter()
            .filter(|(k, _)| k != "Date")
            .map(|(k, v)| format!("{k}: {v}"))
            .collect();
        got.sort();
        let want_body = STANDARD.decode(&c.resp).unwrap();
        if r.status != c.status || got != c.header || r.chunked != c.chunked || r.body != want_body
        {
            failed.push(format!(
                "{} {} {:?}:\n  go:   {} {:?} chunked={} {:?}\n  rust: {} {:?} chunked={} {:?}",
                c.method,
                c.target,
                c.headers,
                c.status,
                c.header,
                c.chunked,
                String::from_utf8_lossy(&want_body),
                r.status,
                got,
                r.chunked,
                String::from_utf8_lossy(&r.body),
            ));
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {} differ:\n{}",
        failed.len(),
        cases.len(),
        failed.join("\n")
    );
}
