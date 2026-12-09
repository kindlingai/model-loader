#!/usr/bin/env python3
"""Cross-implementation interop harness for model-loader (Go <-> Rust).

Runs two model-loader binaries against each other on loopback and checks
that they speak the same wire protocol, local API and store format:

  MODEL_LOADER_GO_BIN=...   the Go reference binary
  MODEL_LOADER_RUST_BIN=... the Rust port (until it exists, the Go binary
                            again: that run is the baseline)

  python3 tests/interop/run.py [--gates 1,2,3,4,5] [--keep]

Gates:
  1 origin       a plain-HTTP origin (stdlib, Range) serving a synthetic release
  2 rust-root    Rust -mode root, Go -mode peer
  3 go-root      Go -mode root, Rust -mode peer, plus the TCP local API with a
                 token, ?wait= long-poll, DELETE and -check
  4 mixed-fleet  Go root R, Rust peer A, Go peer B whose only peer is A
  5 store-swap   B's store (written by Go) opened by Rust, A's store (written
                 by Rust) opened by Go, both as roots, with no origin traffic

Prints PASS/FAIL per gate and exits 1 if any gate failed. Everything lives
under one temp dir in /tmp (removed at the end unless --keep or
INTEROP_KEEP=1), and every child process is killed on exit.

Python stdlib only.
"""

from __future__ import annotations

import argparse
import atexit
import base64
import hashlib
import http.client
import http.server
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request

MiB = 1 << 20
SEG = 64 * MiB  # default segment size
SMALL_SEG = 64 << 10  # segment size the catalog gives small/*
WAIT = 120.0  # default timeout for a node to reach a state
RECONCILE = "1s"

# ---------------------------------------------------------------------------
# Synthetic release
# ---------------------------------------------------------------------------

# path, size, sha256 listed in the origin's manifest.json
RELEASE = [
    ("config.json", None, True),  # size set from its generated text
    ("tokenizer.json", 300_001, False),
    ("big.bin", 2 * SEG + MiB + 4097, True),  # 3 segments of 64 MiB
    ("nosha.bin", 3 * MiB + 17, False),
    ("small/experts-0.bin", 1_500_000, True),  # 23 segments of 64 KiB
    ("small/experts-1.bin", 700_001, False),  # 11 segments of 64 KiB
]

MODEL = "synth"  # held whole by every node
PART = "synth-part"  # same origin tree, held in part
REV = "v1"


def segsize(path: str) -> int:
    return SMALL_SEG if path.startswith("small/") else SEG


def nsegs(size: int, seg: int) -> int:
    return max(1, (size + seg - 1) // seg)


def gen_release(root: str) -> dict:
    """Writes the release under root/synth and returns {path: info}."""
    base = os.path.join(root, "synth")
    os.makedirs(os.path.join(base, "small"), exist_ok=True)
    rng = random.Random(0x6D6C)  # deterministic for a given Python
    files = {}
    manifest = []
    for path, size, with_sha in RELEASE:
        full = os.path.join(base, path)
        h = hashlib.sha256()
        with open(full, "wb") as f:
            if path == "config.json":
                data = json.dumps({"model_type": "synth", "layers": list(range(200))}, indent=1).encode()
                f.write(data)
                h.update(data)
                size = len(data)
            else:
                left = size
                while left:
                    n = min(left, 4 * MiB)
                    chunk = rng.randbytes(n)
                    f.write(chunk)
                    h.update(chunk)
                    left -= n
        files[path] = {"size": size, "sha256": h.hexdigest(), "full": full, "listed_sha": with_sha}
        entry = {"path": path, "size": size}
        if with_sha:
            entry["sha256"] = h.hexdigest()
        manifest.append(entry)
    with open(os.path.join(base, "manifest.json"), "w") as f:
        json.dump({"files": manifest}, f, indent=1)
    return files


def read_range(path: str, off: int, n: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(off)
        return f.read(n)


# ---------------------------------------------------------------------------
# XXH64 (seed 0), for a consumer checksum on a partial range
# ---------------------------------------------------------------------------

_P1, _P2, _P3, _P4, _P5 = (
    0x9E3779B185EBCA87,
    0xC2B2AE3D27D4EB4F,
    0x165667B19E3779F9,
    0x85EBCA77C2B2AE63,
    0x27D4EB2F165667C5,
)
_M = (1 << 64) - 1


def _rotl(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & _M


def _round(acc: int, v: int) -> int:
    return (_rotl((acc + v * _P2) & _M, 31) * _P1) & _M


def _merge(h: int, v: int) -> int:
    return (((h ^ _round(0, v)) * _P1) + _P4) & _M


def xxh64(data: bytes, seed: int = 0) -> int:
    n, i = len(data), 0
    u64 = lambda j: int.from_bytes(data[j : j + 8], "little")  # noqa: E731
    if n >= 32:
        v = [(seed + _P1 + _P2) & _M, (seed + _P2) & _M, seed, (seed - _P1) & _M]
        while i + 32 <= n:
            for k in range(4):
                v[k] = _round(v[k], u64(i + 8 * k))
            i += 32
        h = (_rotl(v[0], 1) + _rotl(v[1], 7) + _rotl(v[2], 12) + _rotl(v[3], 18)) & _M
        for k in range(4):
            h = _merge(h, v[k])
    else:
        h = (seed + _P5) & _M
    h = (h + n) & _M
    while i + 8 <= n:
        h = ((_rotl(h ^ _round(0, u64(i)), 27) * _P1) + _P4) & _M
        i += 8
    if i + 4 <= n:
        h = ((_rotl(h ^ ((int.from_bytes(data[i : i + 4], "little") * _P1) & _M), 23) * _P2) + _P3) & _M
        i += 4
    while i < n:
        h = (_rotl(h ^ ((data[i] * _P5) & _M), 11) * _P1) & _M
        i += 1
    h ^= h >> 33
    h = (h * _P2) & _M
    h ^= h >> 29
    h = (h * _P3) & _M
    h ^= h >> 32
    return h


assert xxh64(b"") == 0xEF46DB3751D8E999
assert xxh64(b"abc") == 0x44BC2CF5AD770999
assert xxh64(b"Nobody inspects the spammish repetition") == 0xFBCEA83C8A378BF1


# ---------------------------------------------------------------------------
# Origin: plain HTTP with single-range support and request counters
# ---------------------------------------------------------------------------


class Origin:
    def __init__(self, root: str):
        self.root = root
        self.lock = threading.Lock()
        self.manifest_gets = 0
        self.data_gets = 0
        self.data_bytes = 0
        self.no_range_gets = 0
        origin = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):  # quiet
                pass

            def do_HEAD(self):
                self._serve(head=True)

            def do_GET(self):
                self._serve(head=False)

            def _serve(self, head: bool):
                rel = self.path.split("?", 1)[0].lstrip("/")
                full = os.path.realpath(os.path.join(origin.root, rel))
                if not full.startswith(os.path.realpath(origin.root) + os.sep) or not os.path.isfile(full):
                    self.send_error(404)
                    return
                size = os.path.getsize(full)
                start, end, status = 0, size - 1, 200
                rng = self.headers.get("Range")
                if rng:
                    try:
                        unit, spec = rng.split("=", 1)
                        a, b = spec.split("-", 1)
                        if unit.strip() != "bytes" or "," in spec:
                            raise ValueError
                        if a == "":
                            start = max(0, size - int(b))
                        else:
                            start = int(a)
                            if b != "":
                                end = min(int(b), size - 1)
                        if start > end or start >= size:
                            raise ValueError
                    except ValueError:
                        self.send_response(416)
                        self.send_header("Content-Range", f"bytes */{size}")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    status = 206
                n = end - start + 1
                with origin.lock:
                    if rel.endswith("manifest.json"):
                        origin.manifest_gets += 1
                    else:
                        origin.data_gets += 1
                        origin.data_bytes += 0 if head else n
                        if not rng:
                            origin.no_range_gets += 1
                self.send_response(status)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", str(n))
                if status == 206:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
                self.end_headers()
                if head:
                    return
                try:
                    with open(full, "rb") as f:
                        f.seek(start)
                        left = n
                        while left:
                            chunk = f.read(min(left, MiB))
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                            left -= len(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def url(self, sub: str) -> str:
        return f"http://127.0.0.1:{self.port}/{sub}/"

    def counters(self) -> dict:
        with self.lock:
            return {
                "manifest_gets": self.manifest_gets,
                "data_gets": self.data_gets,
                "data_bytes": self.data_bytes,
                "no_range_gets": self.no_range_gets,
            }

    def close(self):
        self.server.shutdown()
        self.server.server_close()


# ---------------------------------------------------------------------------
# HTTP helpers (TCP and unix socket)
# ---------------------------------------------------------------------------


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path: str, timeout: float = 30):
        super().__init__("localhost", timeout=timeout)
        self.unix_path = path

    def connect(self):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self.unix_path)
        self.sock = s


class Resp:
    def __init__(self, status: int, headers: dict, body: bytes):
        self.status, self.headers, self.body = status, headers, body

    def json(self):
        return json.loads(self.body)

    def __repr__(self):
        return f"<{self.status} {self.body[:300]!r}>"


def request(addr: str, method: str, path: str, body=None, headers=None, timeout: float = 30) -> Resp:
    """addr is 'host:port' or 'unix:/abs/path'."""
    headers = dict(headers or {})
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        headers.setdefault("Content-Type", "application/json")
    if addr.startswith("unix:"):
        conn = UnixHTTPConnection(addr[5:], timeout=timeout)
    else:
        host, port = addr.rsplit(":", 1)
        conn = http.client.HTTPConnection(host, int(port), timeout=timeout)
    try:
        conn.request(method, path, body=data, headers=headers)
        r = conn.getresponse()
        return Resp(r.status, {k.lower(): v for k, v in r.getheaders()}, r.read())
    finally:
        conn.close()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class GateFailure(AssertionError):
    pass


def check(cond, msg: str):
    if not cond:
        raise GateFailure(msg)


def wait_until(fn, timeout: float, what: str, interval: float = 0.25):
    """Calls fn until it returns a truthy value; returns it."""
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            v = fn()
            if v:
                return v
        except (OSError, http.client.HTTPException, ValueError) as e:
            last_err = e
        time.sleep(interval)
    raise GateFailure(f"timed out after {timeout:.0f}s waiting for {what}" + (f" (last error: {last_err})" if last_err else ""))


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------

LIVE: list["Node"] = []


class Node:
    def __init__(
        self,
        ctx: "Ctx",
        name: str,
        impl: str,
        mode: str,
        store: str,
        selection: str,
        peers: list[str] | None = None,
        local_listen: str | None = None,
        env: dict | None = None,
        extra: list[str] | None = None,
    ):
        self.ctx, self.name, self.impl, self.mode = ctx, name, impl, mode
        self.bin = ctx.bins[impl]
        self.store = store
        self.selection = selection
        self.peers = peers or []
        self.port = free_port()
        self.addr = f"127.0.0.1:{self.port}"
        self.local_listen = local_listen  # None: the default socket
        self.env = env or {}
        self.extra = extra or []
        self.log = os.path.join(ctx.tmp, "logs", f"{name}.log")
        self.proc: subprocess.Popen | None = None

    @property
    def local(self) -> str:
        """Address of the local API, for request()."""
        if self.local_listen is None:
            return "unix:" + os.path.join(self.store, "model-loader.sock")
        if self.local_listen.startswith("unix:"):
            return self.local_listen
        return self.local_listen

    def argv(self) -> list[str]:
        a = [
            self.bin,
            "-mode", self.mode,
            "-store", self.store,
            "-catalog", self.ctx.catalog,
            "-selection", self.selection,
            "-listen", self.addr,
            "-node-id", self.name,
            "-reconcile-interval", RECONCILE,
        ]
        if self.peers:
            a += ["-peers", ",".join(self.peers)]
        if self.local_listen is not None:
            a += ["-local-listen", self.local_listen]
        return a + self.extra

    def start(self):
        os.makedirs(self.store, exist_ok=True)
        env = dict(os.environ)
        env.pop("MODEL_LOADER_LOCAL_TOKEN", None)
        env.update(self.env)
        logf = open(self.log, "ab")
        logf.write(f"### {' '.join(self.argv())}\n".encode())
        logf.flush()
        self.proc = subprocess.Popen(
            self.argv(), stdout=logf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env, start_new_session=True
        )
        logf.close()
        LIVE.append(self)
        wait_until(self._up, 20, f"{self.name} to serve /status")
        if self.local_listen != "":
            wait_until(self._local_up, 20, f"{self.name} local API")
        return self

    def _up(self):
        if self.proc.poll() is not None:
            raise GateFailure(f"{self.name} exited with {self.proc.returncode}")
        return request(self.addr, "GET", "/status", timeout=2).status == 200

    def _local_up(self):
        h = {"Authorization": "Bearer " + self.env["MODEL_LOADER_LOCAL_TOKEN"]} if "MODEL_LOADER_LOCAL_TOKEN" in self.env else {}
        return request(self.local, "GET", "/requests", headers=h, timeout=2).status == 200

    def stop(self):
        p = self.proc
        if p is None:
            return
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                p.wait(15)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait(5)
        self.proc = None
        if self in LIVE:
            LIVE.remove(self)

    def get(self, path: str, **kw) -> Resp:
        return request(self.addr, "GET", path, **kw)

    def status(self) -> dict:
        r = self.get("/status")
        check(r.status == 200, f"{self.name} /status: {r}")
        return r.json()

    def model_status(self, model: str) -> dict | None:
        for m in self.status()["models"]:
            if m["model"] == model and m["revision"] == REV:
                return m
        return None

    def wait_state(self, model: str, state: str, timeout: float = WAIT) -> dict:
        def ok():
            m = self.model_status(model)
            if m and m["state"] == "error":
                raise GateFailure(f"{self.name}: {model} in error: {m.get('error')}")
            if self.proc is None or self.proc.poll() is not None:
                raise GateFailure(f"{self.name} exited")
            return m if m and m["state"] == state else None

        return wait_until(ok, timeout, f"{self.name}: {model}@{REV} {state}")

    def segments(self, model: str) -> dict:
        r = self.get(f"/segments/{model}/{REV}")
        check(r.status == 200, f"{self.name} /segments/{model}: {r}")
        return r.json()

    def manifest(self, model: str) -> dict:
        r = self.get(f"/manifest/{model}/{REV}")
        check(r.status == 200, f"{self.name} /manifest/{model}: {r}")
        return r.json()

    def tail(self, n: int = 25) -> str:
        try:
            with open(self.log, "rb") as f:
                lines = f.read().decode(errors="replace").splitlines()
            return "\n".join(f"    {self.name}| {ln}" for ln in lines[-n:])
        except OSError:
            return ""


def kill_all():
    for n in list(LIVE):
        try:
            n.stop()
        except Exception:  # noqa: BLE001 - best effort at exit
            if n.proc:
                try:
                    os.killpg(n.proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


atexit.register(kill_all)


def _on_signal(sig, _frame):
    raise SystemExit(128 + sig)


signal.signal(signal.SIGTERM, _on_signal)
signal.signal(signal.SIGHUP, _on_signal)


# ---------------------------------------------------------------------------
# Context and expectations
# ---------------------------------------------------------------------------

# The partial selection entry every peer holds of PART. The xxh64 on the
# experts range is filled in by setup (it is the origin bytes' checksum).
PART_RANGES = [
    ("small/experts-0.bin", 200_000, 100_000),  # segments 3-4 of 64 KiB
    ("big.bin", 2 * SEG + 100, 4096),  # last segment (1 MiB + 4097 bytes)
]
PART_INCLUDE = ["config.json"]


def expected_part_held(files: dict) -> dict:
    """{path: [[a, b]]} a node holding only the partial entry holds."""
    out = {p: [[0, 1]] for p in PART_INCLUDE}
    for path, off, n in PART_RANGES:
        s = segsize(path)
        out[path] = [[off // s, (off + n - 1) // s + 1]]
    return out


class Ctx:
    def __init__(self, tmp: str, bins: dict):
        self.tmp = tmp
        self.bins = bins
        os.makedirs(os.path.join(tmp, "logs"))
        self.files: dict = {}
        self.origin: Origin | None = None
        self.catalog = os.path.join(tmp, "catalog.yaml")
        self.sel_root = os.path.join(tmp, "sel-root.yaml")
        self.sel_peer = os.path.join(tmp, "sel-peer.yaml")
        self.kept: dict = {}  # stores gate 4 leaves for gate 5
        self.nodes: list[Node] = []  # nodes of the running gate, for logs
        self.notes: list[str] = []

    def node(self, *a, **kw) -> Node:
        n = Node(self, *a, **kw)
        self.nodes.append(n)
        return n

    def path(self, *p) -> str:
        return os.path.join(self.tmp, *p)

    def write_config(self):
        url = self.origin.url("synth")
        seg_rules = f'    segment_sizes:\n      - {{path: "small/*", size: {SMALL_SEG}}}\n'
        with open(self.catalog, "w") as f:
            f.write("models:\n")
            for name in (MODEL, PART):
                f.write(f"  - name: {name}\n    source: {{type: http, url: \"{url}\"}}\n    revision: {REV}\n{seg_rules}")
        with open(self.sel_root, "w") as f:
            f.write(f'wanted: ["{MODEL}"]\n')
        e0 = self.files["small/experts-0.bin"]["full"]
        lines = [f'wanted: ["{MODEL}"]', "partial:", f"  - model: {PART}", f"    revision: {REV}"]
        lines.append("    include: [" + ", ".join(f'"{p}"' for p in PART_INCLUDE) + "]")
        lines.append("    ranges:")
        for path, off, n in PART_RANGES:
            lines.append(f"      - path: {path}")
            sum_ = ""
            if path.startswith("small/"):
                sum_ = f', xxh64: "{xxh64(read_range(e0, off, n)):016x}"'
            lines.append(f"        ranges: [{{offset: {off}, length: {n}{sum_}}}]")
        with open(self.sel_peer, "w") as f:
            f.write("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# Shared checks
# ---------------------------------------------------------------------------


def held_ranges(entry: dict, segments: int) -> list[list[int]]:
    if "held" in entry:
        return entry["held"]
    bits = base64.b64decode(entry["bits"])
    out, i = [], 0
    while i < segments:
        if bits[i // 8] >> (i % 8) & 1:
            j = i
            while j < segments and bits[j // 8] >> (j % 8) & 1:
                j += 1
            out.append([i, j])
            i = j
        else:
            i += 1
    return out


def check_segments(ctx: Ctx, node: Node, model: str, want: dict, exact: bool = True, roles=None):
    """want: {path: [[a, b], ...]} expected held runs; whole files when exact."""
    s = node.segments(model)
    check(s.get("model") == model and s.get("revision") == REV, f"{node.name} /segments/{model}: wrong model/revision {s}")
    check(s.get("node_id") == node.name, f"{node.name} /segments node_id {s.get('node_id')!r}")
    check(s.get("cataloged") is True, f"{node.name} /segments/{model} cataloged={s.get('cataloged')!r}")
    if roles is not None:
        check(s.get("roles") == roles, f"{node.name} /segments roles {s.get('roles')} != {roles}")
    files = s.get("files") or {}
    for path, runs in want.items():
        info = ctx.files[path]
        n = nsegs(info["size"], segsize(path))
        check(path in files, f"{node.name} /segments/{model}: {path} missing (files: {sorted(files)})")
        check(files[path]["segments"] == n, f"{node.name} /segments/{model} {path}: segments {files[path]['segments']} != {n}")
        got = held_ranges(files[path], n)
        if exact:
            check(got == runs, f"{node.name} /segments/{model} {path}: held {got} != {runs}")
        else:  # superset
            have = {i for a, b in got for i in range(a, b)}
            need = {i for a, b in runs for i in range(a, b)}
            check(need <= have, f"{node.name} /segments/{model} {path}: held {got} lacks {runs}")
    if exact:
        extra = set(files) - set(want)
        check(not extra, f"{node.name} /segments/{model}: unexpected files {sorted(extra)}")
    return s


def whole_runs(ctx: Ctx) -> dict:
    return {p: [[0, nsegs(i["size"], segsize(p))]] for p, i in ctx.files.items()}


def check_store_whole(ctx: Ctx, node: Node, model: str = MODEL):
    """Every file of model in node's store has the origin's sha256."""
    base = os.path.join(node.store, "models", model, REV)
    for path, info in ctx.files.items():
        f = os.path.join(base, path)
        check(os.path.isfile(f), f"{node.name}: {f} missing")
        check(os.path.getsize(f) == info["size"], f"{node.name}: {path} size {os.path.getsize(f)} != {info['size']}")
        h = hashlib.sha256()
        with open(f, "rb") as fh:
            for chunk in iter(lambda: fh.read(4 * MiB), b""):
                h.update(chunk)
        check(h.hexdigest() == info["sha256"], f"{node.name}: {model}/{path} sha256 differs from the origin's")


def check_store_runs(ctx: Ctx, node: Node, model: str, runs: dict):
    """Every held segment in runs has the origin's bytes at its offset."""
    base = os.path.join(node.store, "models", model, REV)
    for path, rr in runs.items():
        info = ctx.files[path]
        f = os.path.join(base, path)
        check(os.path.isfile(f), f"{node.name}: {f} missing")
        check(os.path.getsize(f) == info["size"], f"{node.name}: sparse {path} size {os.path.getsize(f)} != {info['size']}")
        s = segsize(path)
        for a, b in rr:
            off, end = a * s, min(b * s, info["size"])
            got = hashlib.sha256(read_range(f, off, end - off)).hexdigest()
            want = hashlib.sha256(read_range(info["full"], off, end - off)).hexdigest()
            check(got == want, f"{node.name}: {model}/{path} bytes {off}-{end} differ from the origin's")


def check_manifest(ctx: Ctx, node: Node, model: str) -> dict:
    m = node.manifest(model)
    check(m.get("model") == model and m.get("revision") == REV, f"{node.name} manifest header {m}")
    byp = {f["path"]: f for f in m.get("files", [])}
    check(set(byp) == set(ctx.files), f"{node.name} manifest files {sorted(byp)} != {sorted(ctx.files)}")
    for p, info in ctx.files.items():
        f = byp[p]
        check(f["size"] == info["size"], f"{node.name} manifest {p} size {f['size']}")
        check(f.get("segment_size") == segsize(p), f"{node.name} manifest {p} segment_size {f.get('segment_size')}")
        if info["listed_sha"]:
            check(f.get("sha256") == info["sha256"], f"{node.name} manifest {p} sha256 {f.get('sha256')}")
        else:
            check(not f.get("sha256"), f"{node.name} manifest {p} has sha256 the origin never listed")
    return m


def canon_manifest(m: dict) -> dict:
    """A manifest with its files in path order, for comparing two nodes'."""
    m = dict(m)
    m["files"] = sorted(m.get("files", []), key=lambda f: f["path"])
    return m


def check_status_entry(node: Node, model: str, state: str, partial: bool):
    m = node.model_status(model)
    check(m is not None, f"{node.name} /status has no {model}")
    check(m["state"] == state, f"{node.name} /status {model} state {m['state']} != {state}")
    check(m["bytes_done"] == m["bytes_total"] and m["bytes_total"] > 0, f"{node.name} /status {model} bytes {m['bytes_done']}/{m['bytes_total']}")
    sel = m.get("selection", "")
    check(sel == ("partial" if partial else ""), f"{node.name} /status {model} selection {sel!r}")
    return m


def part_bytes_total(ctx: Ctx) -> int:
    total = 0
    for path, runs in expected_part_held(ctx.files).items():
        s, size = segsize(path), ctx.files[path]["size"]
        for a, b in runs:
            total += min(b * s, size) - a * s
    return total


def put_request(node: Node, name: str, body: dict, headers=None) -> Resp:
    return request(node.local, "PUT", f"/requests/{name}", body=body, headers=headers)


def wait_request(node: Node, name: str, headers=None, timeout: float = WAIT) -> dict:
    def ok():
        r = request(node.local, "GET", f"/requests/{name}", headers=headers)
        check(r.status == 200, f"{node.name} GET /requests/{name}: {r}")
        st = r.json()
        check(st["state"] != "invalid", f"{node.name} request {name} invalid: {st.get('error')}")
        return st if st["state"] == "ready" else None

    return wait_until(ok, timeout, f"{node.name} request {name} ready")


def check_request_bytes(ctx: Ctx, node: Node, st: dict, whole: list[str], ranges: list[tuple]):
    check(st["bytes_done"] == st["bytes_total"] and st["bytes_total"] > 0, f"request bytes {st['bytes_done']}/{st['bytes_total']}")
    d = st["dir"]
    check(os.path.realpath(d) == os.path.realpath(os.path.join(node.store, "models", st["model"], st["revision"])), f"request dir {d}")
    for p in whole:
        got = hashlib.sha256(read_range(os.path.join(d, p), 0, ctx.files[p]["size"])).hexdigest()
        check(got == ctx.files[p]["sha256"], f"{node.name} request file {p} differs from the origin")
    for p, off, n in ranges:
        check(read_range(os.path.join(d, p), off, n) == read_range(ctx.files[p]["full"], off, n), f"{node.name} request range {p}@{off}+{n} differs")


def check_catalog(node: Node, headers=None):
    r = request(node.local, "GET", "/catalog", headers=headers)
    check(r.status == 200, f"{node.name} GET /catalog: {r}")
    models = r.json()["models"]
    check([(m["name"], m["revision"], m["source"]["type"]) for m in models] == [(MODEL, REV, "http"), (PART, REV, "http")], f"{node.name} /catalog {models}")
    check(models[0]["source"].get("url") == node.ctx.origin.url("synth"), f"{node.name} /catalog url {models[0]['source']}")


def check_root_peer_pair(ctx: Ctx, root: Node, peer: Node, part_extra: dict | None = None):
    """The checks gates 2 and 3 share, once peer holds its selection.
    part_extra: runs of PART the peer holds besides its selection's."""
    part = expected_part_held(ctx.files)
    held = dict(part, **(part_extra or {}))
    # /status
    check_status_entry(peer, MODEL, "ready", partial=False)
    pm = check_status_entry(peer, PART, "partial", partial=True)
    check(pm["bytes_total"] == part_bytes_total(ctx), f"{peer.name} {PART} bytes_total {pm['bytes_total']} != {part_bytes_total(ctx)}")
    check_status_entry(root, MODEL, "ready", partial=False)
    st = peer.status()
    check(st["node_id"] == peer.name and st["roles"] == ["peer"], f"{peer.name} /status node_id/roles {st['node_id']} {st['roles']}")
    check(root.status()["roles"] == ["root"], f"{root.name} /status roles")
    # stores
    check_store_whole(ctx, root)
    check_store_whole(ctx, peer)
    check_store_runs(ctx, peer, PART, held)
    # manifests agree
    check_manifest(ctx, root, MODEL)
    check_manifest(ctx, peer, MODEL)
    check_manifest(ctx, peer, PART)
    check(canon_manifest(root.manifest(MODEL)) == canon_manifest(peer.manifest(MODEL)), "root and peer manifests of synth differ")
    check(canon_manifest(root.manifest(PART)) == canon_manifest(peer.manifest(PART)), "root and peer manifests of synth-part differ")
    # /segments, both sides
    check_segments(ctx, root, MODEL, whole_runs(ctx), roles=["root"])
    check_segments(ctx, peer, MODEL, whole_runs(ctx), roles=["peer"])
    check_segments(ctx, peer, PART, held, roles=["peer"])
    check_segments(ctx, root, PART, part, exact=False, roles=["root"])  # it pulled these through
    bits = peer.get(f"/segments/{PART}/{REV}?bits=1")
    check(bits.status == 200, f"{peer.name} /segments?bits=1: {bits}")
    for p, e in bits.json()["files"].items():
        n = e["segments"]
        check(held_ranges(e, n) == held[p], f"{peer.name} /segments?bits=1 {p}: {e}")


# ---------------------------------------------------------------------------
# Gates
# ---------------------------------------------------------------------------


def gate_origin(ctx: Ctx):
    t = time.monotonic()
    ctx.files = gen_release(ctx.path("origin"))
    ctx.notes.append(f"release generated in {time.monotonic() - t:.1f}s ({sum(i['size'] for i in ctx.files.values()) / MiB:.1f} MiB)")
    ctx.origin = Origin(ctx.path("origin"))
    ctx.write_config()
    o = f"127.0.0.1:{ctx.origin.port}"
    r = request(o, "GET", "/synth/manifest.json")
    check(r.status == 200 and len(r.json()["files"]) == len(RELEASE), f"origin manifest.json: {r}")
    big = ctx.files["big.bin"]
    check(big["size"] > SEG and nsegs(big["size"], SEG) == 3, "big.bin is not 3 segments")
    r = request(o, "GET", "/synth/big.bin", headers={"Range": f"bytes={SEG}-{SEG + 9}"})
    check(r.status == 206 and r.body == read_range(big["full"], SEG, 10), f"origin Range: {r.status}")
    check(r.headers.get("content-range") == f"bytes {SEG}-{SEG + 9}/{big['size']}", f"origin Content-Range {r.headers}")
    r = request(o, "GET", "/synth/big.bin", headers={"Range": f"bytes={big['size']}-"})
    check(r.status == 416, f"origin unsatisfiable Range: {r.status}")
    check(request(o, "GET", "/synth/nope").status == 404, "origin 404")
    with_sha = [p for p, i in ctx.files.items() if i["listed_sha"]]
    check(with_sha and len(with_sha) < len(ctx.files), "release needs files with and without sha256")
    check(any(p.startswith("small/") and ctx.files[p]["listed_sha"] for p in ctx.files), "small file with sha256")
    check(any(p.startswith("small/") and not ctx.files[p]["listed_sha"] for p in ctx.files), "small file without sha256")
    # the probes above do not count against the nodes
    with ctx.origin.lock:
        ctx.origin.manifest_gets = ctx.origin.data_gets = ctx.origin.data_bytes = ctx.origin.no_range_gets = 0


def gate2(ctx: Ctx):
    root = ctx.node("g2-root-rust", "rust", "root", ctx.path("g2", "root"), ctx.sel_root).start()
    peer = ctx.node("g2-peer-go", "go", "peer", ctx.path("g2", "peer"), ctx.sel_peer, peers=[root.addr]).start()
    t = time.monotonic()
    peer.wait_state(MODEL, "ready")
    peer.wait_state(PART, "partial")
    root.wait_state(MODEL, "ready")
    ctx.notes.append(f"gate 2: peer held its selection {time.monotonic() - t:.1f}s after start")
    check_root_peer_pair(ctx, root, peer)
    check_catalog(peer)
    # A local request on the Go peer, over its unix socket, for pieces of
    # PART its selection does not name.
    body = {
        "model": PART,
        "include": ["small/experts-1.bin"],
        "ranges": [{"path": "nosha.bin", "ranges": [{"offset": MiB, "length": 4096}]}],
        "priority": 5,
    }
    r = put_request(peer, "x", body)
    check(r.status == 200, f"PUT /requests/x: {r}")
    st0 = r.json()
    check(st0["name"] == "x" and st0["model"] == PART and st0["revision"] == REV and st0["priority"] == 5, f"PUT echo {st0}")
    st = wait_request(peer, "x")
    check_request_bytes(ctx, peer, st, ["small/experts-1.bin"], [("nosha.bin", MiB, 4096)])
    lst = request(peer.local, "GET", "/requests")
    check(lst.status == 200 and [s["name"] for s in lst.json()] == ["x"], f"GET /requests: {lst}")
    check(os.path.isfile(os.path.join(peer.store, "requests", "x.json")), "request x not saved under requests/")
    held = peer.segments(PART)["files"]
    check("small/experts-1.bin" in held and "nosha.bin" in held, f"/segments after request x: {sorted(held)}")


def gate3(ctx: Ctx):
    token = "interop-" + os.urandom(8).hex()
    auth = {"Authorization": f"Bearer {token}"}
    lport = free_port()
    # The peer starts before its root, so it has no manifest and a request
    # put now stays pending: ?wait must hold the connection until the root
    # comes up and the pieces land.
    root = ctx.node("g3-root-go", "go", "root", ctx.path("g3", "root"), ctx.sel_root)
    peer = ctx.node(
        "g3-peer-rust", "rust", "peer", ctx.path("g3", "peer"), ctx.sel_peer, peers=[root.addr],
        local_listen=f"127.0.0.1:{lport}", env={"MODEL_LOADER_LOCAL_TOKEN": token},
    ).start()
    body = {"model": PART, "revision": REV, "include": ["tokenizer.json"],
            "ranges": [{"path": "small/experts-1.bin", "ranges": [{"offset": 3 * SMALL_SEG + 5, "length": 10}]}],
            "priority": 10}
    r = put_request(peer, "w", body, headers=auth)
    check(r.status == 200 and r.json()["state"] == "pending", f"PUT /requests/w with no root: {r}")
    r = request(peer.local, "GET", "/requests/w?wait=1s", headers=auth, timeout=10)
    check(r.status == 504 and r.json()["state"] == "pending", f"?wait=1s on a pending request: {r}")
    polled: dict = {}

    def poll():
        t0 = time.monotonic()
        try:
            polled["resp"] = request(peer.local, "GET", "/requests/w?wait=2m", headers=auth, timeout=150)
        except Exception as e:  # noqa: BLE001 - reported below
            polled["err"] = e
        polled["took"] = time.monotonic() - t0

    th = threading.Thread(target=poll, daemon=True)
    th.start()
    time.sleep(2)
    check(th.is_alive(), f"?wait=2m answered while the request was pending: {polled}")
    t = time.monotonic()
    root.start()
    th.join(150)
    check(not th.is_alive() and "resp" in polled, f"?wait=2m did not answer: {polled}")
    r = polled["resp"]
    check(r.status == 200 and r.json()["state"] == "ready", f"GET /requests/w?wait=2m: {r}")
    ctx.notes.append(
        f"gate 3: ?wait=2m held {polled['took']:.1f}s and answered 200 ready {time.monotonic() - t:.1f}s after the root started"
    )
    check_request_bytes(ctx, peer, r.json(), ["tokenizer.json"], [("small/experts-1.bin", 3 * SMALL_SEG + 5, 10)])
    # an invalid request: ?wait answers 422 with state invalid
    r = put_request(peer, "bad", {"model": PART, "ranges": [{"path": "missing.bin", "ranges": [{"offset": 0, "length": 1}]}]}, headers=auth)
    check(r.status == 200, f"PUT /requests/bad: {r}")
    r = request(peer.local, "GET", "/requests/bad?wait=30s", headers=auth, timeout=40)
    check(r.status == 422 and r.json()["state"] == "invalid", f"?wait on an invalid request: {r}")
    # a short wait on a ready request answers at once
    r = request(peer.local, "GET", "/requests/w?wait=1ms", headers=auth)
    check(r.status == 200, f"?wait=1ms on a ready request: {r}")
    check(request(peer.local, "GET", "/requests/nope?wait=1s", headers=auth).status == 404, "?wait on no request: not 404")
    r = put_request(peer, "badbody", {"model": PART, "bogus": 1}, headers=auth)
    check(r.status == 400, f"PUT with an unknown field: {r.status}")
    r = put_request(peer, "nomodel", {"model": "nope"}, headers=auth)
    check(r.status == 400, f"PUT for no catalog model: {r.status}")
    # DELETE
    r = request(peer.local, "DELETE", "/requests/bad", headers=auth)
    check(r.status == 204, f"DELETE /requests/bad: {r}")
    r = request(peer.local, "DELETE", "/requests/w", headers=auth)
    check(r.status == 204, f"DELETE /requests/w: {r}")
    check(request(peer.local, "GET", "/requests/w", headers=auth).status == 404, "GET after DELETE: not 404")
    check(request(peer.local, "DELETE", "/requests/w", headers=auth).status == 404, "second DELETE: not 404")
    lst = request(peer.local, "GET", "/requests", headers=auth)
    check(lst.status == 200 and lst.json() == [], f"GET /requests after DELETE: {lst}")
    check(not os.path.exists(os.path.join(peer.store, "requests", "w.json")), "requests/w.json left after DELETE")
    # token
    check(request(peer.local, "GET", "/requests").status == 401, "no token: not 401")
    check(request(peer.local, "GET", "/requests", headers={"Authorization": "Bearer wrong"}).status == 401, "wrong token: not 401")
    check(request(peer.local, "PUT", "/requests/z", body=body).status == 401, "PUT with no token: not 401")
    check(not os.path.exists(os.path.join(peer.store, "model-loader.sock")), "a TCP local API also made the socket")
    check_catalog(peer, headers=auth)
    # -check, from both binaries, against the Rust-side API
    dead = f"127.0.0.1:{free_port()}"
    for impl in ("rust", "go"):
        exe = ctx.bins[impl]
        env = dict(os.environ, MODEL_LOADER_LOCAL_TOKEN=token)
        noenv = {k: v for k, v in os.environ.items() if k != "MODEL_LOADER_LOCAL_TOKEN"}
        rc = subprocess.run([exe, "-check", f"127.0.0.1:{lport}"], env=env, capture_output=True, timeout=10).returncode
        check(rc == 0, f"{impl} -check with the token exited {rc}")
        rc = subprocess.run([exe, "-check", f"127.0.0.1:{lport}"], env=noenv, capture_output=True, timeout=10).returncode
        check(rc == 1, f"{impl} -check without the token exited {rc}, want 1")
        rc = subprocess.run([exe, "-check", dead], env=env, capture_output=True, timeout=10).returncode
        check(rc == 1, f"{impl} -check of a closed port exited {rc}, want 1")
    # a TCP local API without a token is refused at start
    rc = subprocess.run(
        [ctx.bins["rust"], "-mode", "peer", "-catalog", ctx.catalog, "-store", ctx.path("g3", "notoken"), "-listen", f"127.0.0.1:{free_port()}", "-local-listen", f"127.0.0.1:{free_port()}"],
        env={k: v for k, v in os.environ.items() if k != "MODEL_LOADER_LOCAL_TOKEN"}, capture_output=True, timeout=10,
    ).returncode
    check(rc != 0, "rust peer started a TCP local API without a token")
    # the rest, as gate 2
    peer.wait_state(MODEL, "ready")
    peer.wait_state(PART, "partial")
    root.wait_state(MODEL, "ready")
    # DELETE released w's pieces but leaves them on disk (until eviction)
    check_root_peer_pair(
        ctx, root, peer,
        part_extra={"tokenizer.json": [[0, 1]], "small/experts-1.bin": [[3, 4]]},
    )
    # unix -check against the Go root's default socket, by both binaries
    for impl in ("rust", "go"):
        rc = subprocess.run([ctx.bins[impl], "-check", "unix:model-loader.sock", "-store", root.store], capture_output=True, timeout=10).returncode
        check(rc == 0, f"{impl} -check unix:model-loader.sock -store <go root> exited {rc}")


def blob_probe(ctx: Ctx, node: Node, path: str, first: int, last: int):
    """GETs segments first..last of path from node; checks the bytes and the
    X-Segment-SHA256/X-Segment-Trust headers against the origin."""
    s, info = segsize(path), ctx.files[path]
    off, end = first * s, min((last + 1) * s, info["size"]) - 1
    r = node.get(f"/blob/{MODEL}/{REV}/{path}", headers={"Range": f"bytes={off}-{end}"}, timeout=60)
    check(r.status == 206, f"{node.name} /blob {path} {off}-{end}: {r.status}")
    check(r.headers.get("content-range") == f"bytes {off}-{end}/{info['size']}", f"{node.name} /blob Content-Range {r.headers.get('content-range')}")
    want = read_range(info["full"], off, end - off + 1)
    check(r.body == want, f"{node.name} /blob {path} bytes differ from the origin")
    shas = (r.headers.get("x-segment-sha256") or "").split(",")
    trust = (r.headers.get("x-segment-trust") or "").split(",")
    n = last - first + 1
    check(len(shas) == n, f"{node.name} /blob {path}: X-Segment-SHA256 has {len(shas)} hashes for {n} segments: {r.headers.get('x-segment-sha256')!r}")
    check(len(trust) == n and all(t in ("manifest", "origin", "requester") for t in trust), f"{node.name} /blob {path}: X-Segment-Trust {r.headers.get('x-segment-trust')!r}")
    for i in range(n):
        a = i * s
        seg = want[a : a + s]
        check(shas[i] == hashlib.sha256(seg).hexdigest(), f"{node.name} /blob {path} segment {first + i}: X-Segment-SHA256 is not the segment's sha256")
    return trust


def gate4(ctx: Ctx):
    r = ctx.node("g4-root-go", "go", "root", ctx.path("g4", "R"), ctx.sel_root).start()
    a = ctx.node("g4-A-rust", "rust", "peer", ctx.path("g4", "A"), ctx.sel_peer, peers=[r.addr]).start()
    a.wait_state(MODEL, "ready")
    a.wait_state(PART, "partial")
    st = put_request(a, "swap", {"model": PART, "include": ["small/experts-1.bin"]})
    check(st.status == 200, f"PUT /requests/swap on A: {st}")
    wait_request(a, "swap")
    # B knows only A, so every byte it holds came through A's /blob, verified
    # against the X-Segment-SHA256 A sent (the manifests carry no segment
    # hashes: a pull-through root publishes none). The origin counters stay
    # flat while B fetches, so no request B made reached the origin.
    before = ctx.origin.counters()
    b = ctx.node("g4-B-go", "go", "peer", ctx.path("g4", "B"), ctx.sel_peer, peers=[a.addr]).start()
    st = put_request(b, "swap", {"model": PART, "include": ["small/experts-1.bin"]})
    check(st.status == 200, f"PUT /requests/swap on B: {st}")
    b.wait_state(MODEL, "ready")
    b.wait_state(PART, "partial")
    wait_request(b, "swap")
    after = ctx.origin.counters()
    check(after == before, f"origin was asked for data while B fetched from A: {before} -> {after}")
    m = b.manifest(MODEL)
    check(not any(f.get("segment_sha256") for f in m["files"]), "B's manifest has segment hashes; A's X-Segment-SHA256 was not needed")
    check_store_whole(ctx, b)
    part = expected_part_held(ctx.files)
    part_b = dict(part, **{"small/experts-1.bin": [[0, nsegs(ctx.files["small/experts-1.bin"]["size"], SMALL_SEG)]]})
    check_store_runs(ctx, b, PART, part_b)
    check_segments(ctx, b, MODEL, whole_runs(ctx), roles=["peer"])
    check_segments(ctx, b, PART, part_b, roles=["peer"])
    check_segments(ctx, a, PART, part_b, roles=["peer"])
    check(canon_manifest(a.manifest(MODEL)) == canon_manifest(b.manifest(MODEL)), "A and B manifests differ")
    # A's /blob headers, directly: a 64 MiB segment, a run of small segments
    # of a file with a sha256 and one of a file without.
    t1 = blob_probe(ctx, a, "big.bin", 1, 1)
    t2 = blob_probe(ctx, a, "small/experts-0.bin", 2, 5)
    t3 = blob_probe(ctx, a, "small/experts-1.bin", 0, 10)
    ctx.notes.append(f"gate 4: A's X-Segment-Trust: big.bin={t1}, experts-0={sorted(set(t2))}, experts-1={sorted(set(t3))}")
    # a range that is not whole segments carries no segment headers
    rr = a.get(f"/blob/{MODEL}/{REV}/big.bin", headers={"Range": "bytes=10-20"})
    check(rr.status == 206 and rr.body == read_range(ctx.files["big.bin"]["full"], 10, 11), f"A /blob sub-segment range: {rr.status}")
    # an unheld range of a partial file is 416 on a plain peer
    rr = a.get(f"/blob/{PART}/{REV}/big.bin", headers={"Range": "bytes=0-4095"})
    check(rr.status == 416, f"A /blob of an unheld range: {rr.status}, want 416")
    for n in (r, a, b):
        n.stop()
    shutil.rmtree(r.store)
    ctx.kept = {"go": b, "rust": a}


def gate5(ctx: Ctx):
    check(ctx.kept, "gate 4 left no stores to swap")
    part = expected_part_held(ctx.files)
    part_held = dict(part, **{"small/experts-1.bin": [[0, nsegs(ctx.files["small/experts-1.bin"]["size"], SMALL_SEG)]]})
    for writer, opener in (("go", "rust"), ("rust", "go")):
        old = ctx.kept[writer]
        before = ctx.origin.counters()
        n = ctx.node(f"g5-{opener}-on-{writer}-store", opener, "root", old.store, ctx.sel_peer).start()
        t = time.monotonic()
        n.wait_state(MODEL, "ready", timeout=60)
        n.wait_state(PART, "partial", timeout=60)
        st = wait_request(n, "swap", timeout=60)
        check_request_bytes(ctx, n, st, ["small/experts-1.bin"], [])
        ready_in = time.monotonic() - t
        # a few reconcile ticks more, so a late refetch would show
        time.sleep(3)
        after = ctx.origin.counters()
        check(after == before, f"{opener} refetched from the origin a store {writer} wrote: {before} -> {after}")
        check_segments(ctx, n, MODEL, whole_runs(ctx), roles=["root"])
        check_segments(ctx, n, PART, part_held, roles=["root"])
        check_store_whole(ctx, n)
        check_store_runs(ctx, n, PART, part_held)
        check_status_entry(n, MODEL, "ready", partial=False)
        check_status_entry(n, PART, "partial", partial=True)
        ctx.notes.append(f"gate 5: {opener} on a {writer} store: ready in {ready_in:.1f}s, origin counters flat at {after}")
        n.stop()
        shutil.rmtree(old.store)


GATES = [
    (1, "origin", gate_origin),
    (2, "rust-root -> go-peer", gate2),
    (3, "go-root -> rust-peer", gate3),
    (4, "mixed fleet", gate4),
    (5, "store swap", gate5),
]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gates", default="1,2,3,4,5", help="comma-separated gate numbers (1 always runs)")
    ap.add_argument("--keep", action="store_true", default=os.environ.get("INTEROP_KEEP") == "1", help="keep the temp dir")
    args = ap.parse_args()
    bins = {"go": os.environ.get("MODEL_LOADER_GO_BIN", ""), "rust": os.environ.get("MODEL_LOADER_RUST_BIN", "")}
    for k, v in bins.items():
        if not v or not os.access(v, os.X_OK):
            print(f"MODEL_LOADER_{k.upper()}_BIN must name an executable (got {v!r})", file=sys.stderr)
            return 2
    selected = {1} | {int(g) for g in args.gates.split(",") if g.strip()}
    if shutil.disk_usage("/tmp").free < 2 << 30:
        print("less than 2 GiB free on /tmp", file=sys.stderr)
        return 2
    tmp = tempfile.mkdtemp(prefix="mli-", dir="/tmp")
    print(f"interop: go={bins['go']}\ninterop: rust={bins['rust']}\ninterop: tmp={tmp}", flush=True)
    ctx = Ctx(tmp, bins)
    results = []
    t_all = time.monotonic()
    try:
        for num, name, fn in GATES:
            if num not in selected:
                continue
            ctx.nodes = []
            t = time.monotonic()
            try:
                fn(ctx)
                ok, err = True, ""
            except Exception as e:  # noqa: BLE001 - every failure is a gate failure
                ok = False
                err = f"{type(e).__name__}: {e}" if isinstance(e, GateFailure) else traceback.format_exc()
            dt = time.monotonic() - t
            results.append((num, name, ok, dt))
            print(f"{'PASS' if ok else 'FAIL'} gate {num} {name} ({dt:.1f}s)", flush=True)
            if not ok:
                print(f"  {err}")
                for n in ctx.nodes:
                    print(n.tail())
            for n in ctx.nodes:
                if not (num == 4 and ok):  # gate 4 hands its stopped nodes to gate 5
                    n.stop()
            if num == 1 and not ok:
                break
            if num in (2, 3):
                shutil.rmtree(ctx.path(f"g{num}"), ignore_errors=True)
    finally:
        kill_all()
        if ctx.origin:
            ctx.origin.close()
        if args.keep:
            print(f"interop: kept {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)
    for note in ctx.notes:
        print(f"note: {note}")
    failed = [r for r in results if not r[2]]
    print(f"interop: {len(results) - len(failed)}/{len(results)} gates passed in {time.monotonic() - t_all:.1f}s")
    return 1 if failed or len(results) < len(selected) else 0


if __name__ == "__main__":
    sys.exit(main())
