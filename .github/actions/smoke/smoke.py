#!/usr/bin/env python3
"""Canary install smoke for Kindling components.

`plan` maps the calling repository to a component and its declared hosts.
`run` exercises one host through the pinned, integrity-checked kindling CLI:
fresh install by explicit `<name>@canary`, restart, offline cache use, then
prior stable followed by upgrade. Every installed byte is compared with the
signed manifest asset and, for the public producers, the producer's release
asset. Backend-specific GPU tests belong to the producer, not to this script.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

PORTAL = "https://app.kindlingai.dev"
HERE = Path(__file__).resolve().parent
SEMVER = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
COMMIT = re.compile(r"^[0-9a-f]{40}$")
INSTALLED = re.compile(r"^Installed (\S+) (\S+) -> (.+)$", re.MULTILINE)
TRANSIENT = re.compile(
    r"failed to fetch|error sending request|timed out|connection (reset|closed)|status server error",
    re.IGNORECASE,
)
NO_ASSET = "has no asset for"
METADATA = {"manifest.json", "manifest.json.sig", ".installed.json"}
PROXY_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY")
DEAD_PROXY = "http://127.0.0.1:9"

PUBLIC_RUNNERS = {
    "linux-x64": "ubuntu-latest",
    "linux-arm64": "ubuntu-24.04-arm",
    "darwin-arm64": "macos-15",
    "windows-x64": "windows-latest",
}
ENCODER_RUNNERS = {
    "linux-x64": ["cpu", "x64", "sm"],
    "linux-arm64": "blacksmith-4vcpu-ubuntu-2404-arm",
    "darwin-arm64": "blacksmith-6vcpu-macos-latest",
}
FOUR = ("linux-x64", "linux-arm64", "darwin-arm64", "windows-x64")


def _rows(*specs):
    """(platform, backend, asset key, optional) tuples; key defaults to platform-backend."""
    return [{"platform": p, "backend": b, "key": k or f"{p}-{b}", "optional": o} for p, b, k, o in specs]


def _platform_rows(key=None):
    return _rows(*[(p, "host", key or p, False) for p in FOUR])


PRODUCTS = {
    "model-loader": {
        "repo": "kindlingai/model-loader",
        "version": SEMVER,
        "runners": PUBLIC_RUNNERS,
        "rows": _rows(
            ("linux-x64", "cuda", None, False),
            ("linux-x64", "rocm", None, False),
            ("linux-x64", "intel", None, False),
            ("linux-arm64", "cuda", None, False),
            ("darwin-arm64", "metal", None, False),
            ("windows-x64", "host", "windows-x64", False),
        ),
        "producer_assets": {
            "linux-x64": "model-loader_{v}_linux_amd64.tar.gz",
            "linux-arm64": "model-loader_{v}_linux_arm64.tar.gz",
            "darwin-arm64": "model-loader_{v}_darwin_arm64.tar.gz",
            "windows-x64": "model-loader_{v}_windows_amd64.tar.gz",
        },
    },
    "tesserax": {
        "repo": "kindlingai/tessera",
        "version": SEMVER,
        "runners": PUBLIC_RUNNERS,
        "rows": _platform_rows(),
        "producer_assets": {
            "linux-x64": "tesserax-linux-x64",
            "linux-arm64": "tesserax-linux-arm64",
            "darwin-arm64": "tesserax-darwin-arm64",
            "windows-x64": "tesserax-windows-x64.tar.gz",
        },
    },
    "mentat": {
        "repo": "kindlingai/mentat",
        "version": SEMVER,
        "runners": PUBLIC_RUNNERS,
        "rows": _platform_rows(),
        "producer_assets": {
            "linux-x64": "mentat_{v}_linux_amd64.tar.gz",
            "linux-arm64": "mentat_{v}_linux_arm64.tar.gz",
            "darwin-arm64": "mentat_{v}_darwin_arm64.tar.gz",
            "windows-x64": "mentat_{v}_windows_amd64.tar.gz",
        },
    },
    "exlr8enc": {
        "repo": "kindlingai/exlr8enc",
        "version": COMMIT,
        "runners": ENCODER_RUNNERS,
        "rows": _rows(
            ("linux-x64", "cuda", None, False),
            ("linux-x64", "rocm", None, False),
            # Probed upstream but absent from stable; allowed to be missing, never to be unreviewed.
            ("linux-x64", "intel", None, True),
            ("linux-arm64", "cuda", None, False),
            ("darwin-arm64", "metal", None, False),
        ),
        "producer_assets": {},
    },
    "realmark": {
        "repo": "kindlingai/realmark",
        "version": SEMVER,
        "runners": PUBLIC_RUNNERS,
        "rows": _platform_rows("any"),
        "producer_assets": {},
    },
}


class Fail(Exception):
    """A smoke assertion failed; the message names the exact check."""


def notice(msg):
    print(f"::notice::{msg}", flush=True)


@contextlib.contextmanager
def group(title):
    print(f"::group::{title}", flush=True)
    try:
        yield
    finally:
        print("::endgroup::", flush=True)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def detect_platform():
    system, machine = platform.system().lower(), platform.machine().lower()
    table = {
        ("linux", "x86_64"): "linux-x64",
        ("linux", "amd64"): "linux-x64",
        ("linux", "aarch64"): "linux-arm64",
        ("linux", "arm64"): "linux-arm64",
        ("darwin", "arm64"): "darwin-arm64",
        ("windows", "amd64"): "windows-x64",
        ("windows", "x86_64"): "windows-x64",
    }
    try:
        return table[(system, machine)]
    except KeyError:
        raise Fail(f"unsupported host {system}/{machine}") from None


# ---------------------------------------------------------------- plan


def product_for_repository(repository):
    for name, spec in PRODUCTS.items():
        if spec["repo"].lower() == repository.lower():
            return name
    raise Fail(f"{repository} is not a producer of a Kindling component")


def plan(repository, version):
    product = product_for_repository(repository)
    spec = PRODUCTS[product]
    if not spec["version"].match(version):
        want = "40 lowercase hex characters" if spec["version"] is COMMIT else "X.Y.Z"
        raise Fail(f"{product} version must be {want}, got {version!r}")
    include = []
    for r in spec["rows"]:
        include.append(
            {
                "name": f"{r['platform']} {r['backend']}",
                "platform": r["platform"],
                "backend": r["backend"],
                "key": r["key"],
                "optional": r["optional"],
                "runner": json.dumps(spec["runners"][r["platform"]]),
            }
        )
    return product, {"include": include}


# ---------------------------------------------------------------- network


class Net:
    """HTTPS reads with bounded retries. Tests replace this class."""

    def get(self, url, allow_404=False):
        for attempt in range(4):
            try:
                with self._open(url) as resp:
                    return resp.read()
            except urllib.error.HTTPError as e:
                if e.code == 404 and allow_404:
                    return None
                if e.code < 500 or attempt == 3:
                    raise Fail(f"GET {url} failed: HTTP {e.code}") from None
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if attempt == 3:
                    raise Fail(f"GET {url} failed: {e}") from None
            time.sleep(5 * (attempt + 1))
        raise AssertionError("unreachable")

    def download(self, url, dest):
        """Streams url to dest and returns its SHA-256."""
        h = hashlib.sha256()
        for attempt in range(4):
            h = hashlib.sha256()
            try:
                with self._open(url) as resp, open(dest, "wb") as out:
                    for chunk in iter(lambda: resp.read(1 << 20), b""):
                        h.update(chunk)
                        out.write(chunk)
                return h.hexdigest()
            except urllib.error.HTTPError as e:
                if e.code < 500 or attempt == 3:
                    raise Fail(f"GET {url} failed: HTTP {e.code}") from None
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if attempt == 3:
                    raise Fail(f"GET {url} failed: {e}") from None
            time.sleep(5 * (attempt + 1))
        raise AssertionError("unreachable")

    @staticmethod
    def _open(url):
        if not url.startswith("https://"):
            raise Fail(f"refusing non-HTTPS URL {url}")
        req = urllib.request.Request(  # noqa: S310 (https enforced above)
            url, headers={"User-Agent": "kindling-component-smoke"}
        )
        return urllib.request.urlopen(req, timeout=120)  # noqa: S310


# ---------------------------------------------------------------- CLI


@dataclass
class Res:
    rc: int
    out: str
    err: str

    @property
    def text(self):
        return f"{self.out}\n{self.err}".strip()


def clean_env(offline=False):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("KINDLING_")}
    if offline:
        for k in list(env):
            if k.upper() in PROXY_KEYS:
                del env[k]
        for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
            env[k] = DEAD_PROXY
    return env


class Cli:
    def __init__(self, exe, state):
        self.exe = list(exe)
        self.state = str(state)

    def call(self, *args, offline=False, timeout=1800):
        argv = [*self.exe, *args]
        if args[:1] == ("components",):
            argv += ["--state-dir", self.state]
        p = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=clean_env(offline),
            timeout=timeout,
            check=False,
        )
        return Res(p.returncode, p.stdout, p.stderr)

    def install(self, spec, backend, offline=False, retries=2):
        for attempt in range(retries + 1):
            r = self.call("components", "install", spec, "--backend", backend, offline=offline)
            if r.rc == 0 or attempt == retries or not TRANSIENT.search(r.text):
                return r
            time.sleep(10 * (attempt + 1))
        raise AssertionError("unreachable")

    def status(self, name):
        r = self.call("components", "status", "--json")
        if r.rc != 0:
            raise Fail(f"components status failed: {r.text}")
        for entry in json.loads(r.out):
            if entry["name"] == name:
                return entry
        raise Fail(f"components status lists no {name}")

    def verify(self, name):
        r = self.call("components", "verify", "--json")
        if r.rc != 0:
            raise Fail(f"components verify exited {r.rc}: {r.text}")
        for entry in json.loads(r.out):
            if entry["name"] == name:
                if not entry["ok"]:
                    raise Fail(f"components verify rejects {name} {entry['version']}: {entry['message']}")
                return entry
        raise Fail(f"components verify lists no {name}")


def installed_line(res, name, version=None):
    """Returns (version, path) from the CLI's `Installed` line, checking name and version."""
    m = INSTALLED.search(res.out)
    if res.rc != 0 or not m:
        raise Fail(f"install of {name} failed (exit {res.rc}): {res.text}")
    if m.group(1) != name or (version and m.group(2) != version):
        raise Fail(f"expected {name} {version or ''}, CLI installed {m.group(1)} {m.group(2)}")
    return m.group(2), m.group(3).strip()


def install_pinned_cli(net, work, plat):
    pins = json.loads((HERE / "cli-pins.json").read_text(encoding="utf-8"))
    pin = pins["packages"][plat]
    short = pin["package"].split("/")[-1]
    url = f"{pins['registry']}/{pin['package']}/-/{short}-{pins['version']}.tgz"
    tgz = Path(work) / "cli.tgz"
    net.download(url, tgz)
    digest = base64.b64encode(hashlib.sha512(tgz.read_bytes()).digest()).decode()
    if f"sha512-{digest}" != pin["integrity"]:
        raise Fail(f"{pin['package']} {pins['version']} does not match the pinned integrity")
    exe = Path(work) / ("kindling.exe" if plat == "windows-x64" else "kindling")
    with tarfile.open(tgz) as tf:
        member = tf.getmember(pin["bin"])
        if not member.isfile():
            raise Fail(f"{pin['bin']} is not a regular file")
        with tf.extractfile(member) as src, open(exe, "wb") as dst:
            shutil.copyfileobj(src, dst)
    exe.chmod(0o755)
    out = subprocess.run([str(exe), "--version"], capture_output=True, text=True, check=False)
    if out.stdout.strip() != f"kindling {pins['version']}":
        raise Fail(f"pinned CLI reports {out.stdout.strip()!r}, want kindling {pins['version']}")
    return [str(exe)], pins["version"]


# ---------------------------------------------------------------- byte checks


def member_hashes(tar_path, wanted):
    """SHA-256 of each wanted basename in a tar.gz, matching the CLI's basename rule."""
    found = {}
    with tarfile.open(tar_path) as tf:
        for m in tf:
            if not m.isfile():
                continue
            base = m.name.replace("\\", "/").rsplit("/", 1)[-1]
            if base not in wanted:
                continue
            if base in found:
                raise Fail(f"archive holds {base} twice")
            h = hashlib.sha256()
            with tf.extractfile(m) as f:
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    h.update(chunk)
            found[base] = h.hexdigest()
    missing = set(wanted) - set(found)
    if missing:
        raise Fail(f"archive lacks {sorted(missing)}")
    return found


def asset_format(asset):
    fmt = (asset.get("format") or "").strip()
    if fmt in ("raw", "tar.gz", "tgz"):
        return "raw" if fmt == "raw" else "tar.gz"
    if fmt:
        raise Fail(f"unsupported asset format {fmt!r}")
    path = asset["url"].split("?", 1)[0]
    return "tar.gz" if path.endswith((".tar.gz", ".tgz")) else "raw"


def target_files(asset):
    files = [asset["bin"]]
    for f in asset.get("files") or asset.get("bins") or []:
        if f not in files:
            files.append(f)
    return files


class Ctx:
    def __init__(self, product, version, plat, backend, key, optional, channel, net, cli, work):
        self.product, self.version = product, version
        self.platform, self.backend, self.key = plat, backend, key
        self.optional, self.channel = optional, channel
        self.net, self.cli, self.work = net, cli, Path(work)
        self.spec = PRODUCTS[product]
        self.cache = {}
        self.evidence = {"phases": []}
        self.exe_env = clean_env()

    def phase(self, name, **detail):
        self.evidence["phases"].append({"phase": name, **detail})

    def manifest_hashes(self, asset):
        """Hashes of the files the signed manifest asset yields, fetched independently of the CLI."""
        url = asset["url"]
        if url not in self.cache:
            tmp = self.work / "asset.bin"
            got = self.net.download(url, tmp)
            if got != asset["sha256"].lower():
                raise Fail(f"{url} hashes to {got}, signed manifest says {asset['sha256']}")
            files = target_files(asset)
            if asset_format(asset) == "raw":
                self.cache[url] = {asset["bin"]: got}
            else:
                self.cache[url] = member_hashes(tmp, set(files))
            tmp.unlink()
        return self.cache[url]

    def producer_hashes(self, asset):
        """Hashes from the producer's own release asset, or None where none is configured."""
        template = self.spec["producer_assets"].get(self.platform)
        if not template:
            return None
        name = template.format(v=self.version)
        repo = self.spec["repo"]
        base = f"https://github.com/{repo}/releases/download/v{self.version}"
        if base not in self.cache:
            sums = {}
            for line in self.net.get(f"{base}/SHA256SUMS").decode().splitlines():
                parts = line.split(None, 1)
                if len(parts) == 2:
                    sums[parts[1].strip().lstrip("*")] = parts[0].lower()
            self.cache[base] = sums
        want = self.cache[base].get(name)
        if not want:
            raise Fail(f"{base}/SHA256SUMS has no entry for {name}")
        tmp = self.work / "producer.bin"
        got = self.net.download(f"{base}/{name}", tmp)
        if got != want:
            raise Fail(f"{name} hashes to {got}, SHA256SUMS says {want}")
        if name.endswith(".tar.gz"):
            out = member_hashes(tmp, set(target_files(asset)))
        else:
            out = {asset["bin"]: got}
        tmp.unlink()
        return out


# ---------------------------------------------------------------- checks


def run_probe(ctx, vdir, asset, version):
    """Executes the installed files the way a user would, where the host can run them."""

    def go(argv, label):
        try:
            p = subprocess.run(argv, capture_output=True, text=True, timeout=60, env=ctx.exe_env, check=False)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise Fail(f"{label} did not run: {e}") from None
        if p.returncode != 0:
            raise Fail(f"{label} exited {p.returncode}: {p.stdout} {p.stderr}".strip())
        return p.stdout.strip()

    binp = str(vdir / asset["bin"])
    product = ctx.product
    if product == "model-loader":
        out = go([binp, "--version"], "model-loader --version")
        if out != f"model-loader {version}":
            raise Fail(f"model-loader reports {out!r}, want model-loader {version}")
    elif product == "tesserax":
        out = go([binp, "--version"], "tesserax --version")
        if out.split()[:2] != ["tesserax", version]:
            raise Fail(f"tesserax reports {out!r}, want tesserax {version}")
    elif product == "mentat":
        out = go([binp, "--version"], "mentatd --version")
        if version not in out.split():
            raise Fail(f"mentatd reports {out!r}, want {version}")
        serve = [f for f in target_files(asset) if Path(f).stem == "mentatd-serve"]
        if not serve:
            raise Fail("mentat asset lacks mentatd-serve")
        out = go([str(vdir / serve[0]), "--version"], "mentatd-serve --version")
        if out.split()[:2] != ["mentatd-serve", version]:
            raise Fail(f"mentatd-serve reports {out!r}, want mentatd-serve {version}")
    elif product == "realmark":
        if not (vdir / "ripal_sim.py").is_file():
            raise Fail("realmark must install ripal_sim.py beside ripal.py")
        go([sys.executable, binp, "--help"], "ripal.py --help")
    else:
        return "not executed: needs the producer's backend test"
    return "ran"


def check_installed(ctx, state, version, deep, label):
    """Asserts the installed component is exactly `version`; `deep` adds the byte comparisons."""
    name, cli = ctx.product, ctx.cli
    st = cli.status(name)
    if st["active_version"] != version:
        raise Fail(f"{label}: active version is {st['active_version']}, want {version}")
    vdir = Path(state) / "components" / name / version
    manifest = json.loads((vdir / "manifest.json").read_text(encoding="utf-8"))
    if manifest["name"] != name or manifest["version"] != version:
        raise Fail(f"{label}: manifest is {manifest['name']} {manifest['version']}")
    meta = json.loads((vdir / ".installed.json").read_text(encoding="utf-8"))
    if deep:
        # The target contract binds the candidate only; a prior stable keeps its own shape.
        declared = {r["key"] for r in ctx.spec["rows"]}
        required = {r["key"] for r in ctx.spec["rows"] if not r["optional"]}
        keys = set(manifest["assets"])
        if keys - declared:
            raise Fail(f"{label}: manifest has unreviewed targets {sorted(keys - declared)}")
        if required - keys:
            raise Fail(f"{label}: manifest lacks required targets {sorted(required - keys)}")
        if meta["asset_key"] != ctx.key:
            raise Fail(f"{label}: installed asset {meta['asset_key']}, want {ctx.key}")
    asset = manifest["assets"][meta["asset_key"]]
    expected = target_files(asset)
    if sorted(meta["files"]) != sorted(expected):
        raise Fail(f"{label}: installed files {sorted(meta['files'])}, manifest says {sorted(expected)}")
    stray = {p.name for p in vdir.iterdir()} - set(expected) - METADATA
    if stray:
        raise Fail(f"{label}: unexpected files {sorted(stray)} in {vdir}")
    installed = {}
    for f in expected:
        path = vdir / f
        if not path.is_file():
            raise Fail(f"{label}: {f} is missing")
        if os.name != "nt" and not os.access(path, os.X_OK):
            raise Fail(f"{label}: {f} is not executable")
        installed[f] = sha256_file(path)
        if installed[f] != meta["files"][f].lower():
            raise Fail(f"{label}: {f} differs from the CLI's install record")
    cli.verify(name)
    evidence = {"version": version, "files": installed, "probe": run_probe(ctx, vdir, asset, version)}
    if deep:
        for source, want in (
            ("signed manifest asset", ctx.manifest_hashes(asset)),
            ("producer release asset", ctx.producer_hashes(asset)),
        ):
            if want is None:
                evidence["producer_check"] = "not configured"
                continue
            for f in expected:
                if want.get(f) != installed[f]:
                    raise Fail(f"{label}: {f} is {installed[f]}, {source} has {want.get(f)}")
            if source.startswith("producer"):
                evidence["producer_check"] = "matched"
    ctx.phase(label, **evidence)
    return vdir


def wait_for_pointer(ctx, timeout, interval):
    url = f"{PORTAL}/dl/components/{ctx.product}/{ctx.channel}.json"
    deadline, seen = time.monotonic() + timeout, "no pointer"
    while True:
        raw = ctx.net.get(url, allow_404=True)
        if raw is not None:
            try:
                seen = json.loads(raw).get("version")
            except ValueError:
                seen = "unparsable pointer"
            if seen == ctx.version:
                return
        if time.monotonic() >= deadline:
            raise Fail(f"{ctx.channel} pointer for {ctx.product} is {seen}, want {ctx.version}")
        time.sleep(interval)


# ---------------------------------------------------------------- phases


def phase_fresh_and_offline(ctx, state):
    name, cli, spec_at = ctx.product, ctx.cli, f"{ctx.product}@{ctx.channel}"
    with group("fresh install by explicit canary"):
        res = cli.install(spec_at, ctx.backend)
        if res.rc != 0 and NO_ASSET in res.text and ctx.optional:
            notice(f"{ctx.key} is an optional target and the candidate has none")
            ctx.phase("fresh", skipped="optional target absent from candidate")
            return False
        installed_line(res, name, ctx.version)
        check_installed(ctx, state, ctx.version, True, "fresh")
    with group("restart"):
        # A new CLI process and a new probe run against the same state.
        check_installed(ctx, state, ctx.version, False, "restart")
    with group("offline cache"):
        again = cli.install(f"{name}@{ctx.version}", ctx.backend, offline=True, retries=0)
        installed_line(again, name, ctx.version)
        cli.verify(name)
        blocked = cli.install(spec_at, ctx.backend, offline=True, retries=0)
        if blocked.rc == 0:
            raise Fail(
                "offline: the dead proxy did not stop a canary lookup, so offline checks prove nothing"
            )
        if cli.status(name)["active_version"] != ctx.version:
            raise Fail("offline: a failed canary lookup changed the active version")
        ctx.phase("offline", cached_install="ok", channel_lookup="refused", error=blocked.text[:200])
    return True


def phase_upgrade(ctx, state):
    name, cli = ctx.product, ctx.cli
    with group("prior stable then upgrade"):
        if ctx.net.get(f"{PORTAL}/dl/components/{name}/stable.json", allow_404=True) is None:
            notice(f"{name} has no stable release yet; the upgrade path starts at this candidate")
            ctx.phase("upgrade", skipped="no stable release exists")
            return
        res = cli.install(f"{name}@stable", ctx.backend)
        if res.rc != 0 and NO_ASSET in res.text:
            notice(f"stable {name} has no {ctx.key} target; first release on this host")
            ctx.phase("upgrade", skipped=f"stable has no {ctx.key} target")
            return
        prior, _ = installed_line(res, name)
        if prior == ctx.version:
            notice(f"{name} {prior} is already stable; nothing to upgrade from")
            ctx.phase("upgrade", skipped="candidate is already stable")
            return
        check_installed(ctx, state, prior, False, "prior-stable")
        installed_line(cli.install(f"{name}@{ctx.channel}", ctx.backend), name, ctx.version)
        check_installed(ctx, state, ctx.version, True, "upgrade")
        ctx.evidence["prior_stable"] = prior


def run_smoke(ctx, wait=900, interval=15):
    wait_for_pointer(ctx, wait, interval)
    ctx.phase("pointer", channel=ctx.channel, version=ctx.version)
    state = ctx.work / "state-fresh"
    ctx.cli.state = str(state)
    if not phase_fresh_and_offline(ctx, state):
        return
    state = ctx.work / "state-upgrade"
    ctx.cli.state = str(state)
    phase_upgrade(ctx, state)


def write_summary(ctx, status, error=None):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [f"### {ctx.product} {ctx.version} on {ctx.platform}/{ctx.backend}: {status}", ""]
    if error:
        lines += [f"`{error}`", ""]
    for p in ctx.evidence["phases"]:
        detail = ", ".join(f"{k}={v}" for k, v in p.items() if k not in ("phase", "files"))
        lines.append(f"- {p['phase']}: {detail}")
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


# ---------------------------------------------------------------- entry


def cmd_plan(a):
    product, matrix = plan(a.repository, a.version)
    out = {"product": product, "matrix": json.dumps(matrix)}
    path = os.environ.get("GITHUB_OUTPUT")
    for k, v in out.items():
        print(f"{k}={v}")
        if path:
            with open(path, "a", encoding="utf-8") as f:
                f.write(f"{k}={v}\n")


def cmd_run(a):
    product = a.product
    spec = PRODUCTS[product]
    if not spec["version"].match(a.version):
        raise Fail(f"{product} version {a.version!r} is not valid")
    if not any(
        r["platform"] == a.platform and r["backend"] == a.backend and r["key"] == a.key for r in spec["rows"]
    ):
        raise Fail(f"{a.platform}/{a.backend}/{a.key} is not a declared {product} target")
    host = detect_platform()
    if host != a.platform:
        raise Fail(f"runner is {host}, matrix row says {a.platform}")
    net = Net()
    work = Path(tempfile.mkdtemp(prefix="smoke-"))
    exe, cli_version = install_pinned_cli(net, work, host)
    ctx = Ctx(
        product,
        a.version,
        a.platform,
        a.backend,
        a.key,
        a.optional,
        a.channel,
        net,
        Cli(exe, work / "state-fresh"),
        work,
    )
    ctx.evidence.update(
        product=product,
        version=a.version,
        platform=a.platform,
        backend=a.backend,
        key=a.key,
        cli=cli_version,
        channel=a.channel,
    )
    try:
        run_smoke(ctx)
    except Fail as e:
        write_summary(ctx, "FAILED", str(e))
        ctx.evidence["error"] = str(e)
        _write_evidence(a, ctx)
        print(f"::error::{e}")
        return 1
    finally:
        shutil.rmtree(work, ignore_errors=True)
    write_summary(ctx, "passed")
    _write_evidence(a, ctx)
    return 0


def _write_evidence(a, ctx):
    if a.evidence:
        Path(a.evidence).parent.mkdir(parents=True, exist_ok=True)
        Path(a.evidence).write_text(json.dumps(ctx.evidence, indent=2) + "\n", encoding="utf-8")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--repository", required=True)
    p.add_argument("--version", required=True)
    r = sub.add_parser("run")
    r.add_argument("--product", required=True, choices=sorted(PRODUCTS))
    r.add_argument("--version", required=True)
    r.add_argument("--platform", required=True)
    r.add_argument("--backend", required=True)
    r.add_argument("--key", required=True)
    r.add_argument("--optional", action="store_true")
    r.add_argument("--channel", default="canary", choices=("canary", "stable"))
    r.add_argument("--evidence")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "plan":
            cmd_plan(a)
            return 0
        return cmd_run(a)
    except Fail as e:
        print(f"::error::{e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
