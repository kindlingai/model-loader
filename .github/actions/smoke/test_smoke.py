"""Offline tests for smoke.py. A stand-in CLI and an in-memory network replace the real ones."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import smoke

POSIX_ONLY = unittest.skipIf(os.name == "nt", "the stand-in CLI and probes are POSIX scripts")

FAKE_CLI = r"""
import hashlib, json, os, shutil, sys
from pathlib import Path

world = json.load(open(os.environ["FAKE_WORLD"]))
args = sys.argv[1:]
if args == ["--version"]:
    print("kindling 0.4.7"); sys.exit(0)
opt = lambda n: args[args.index(n) + 1]
state = Path(opt("--state-dir")); comp = state / "components"
offline = bool(os.environ.get("HTTPS_PROXY")) and not world.get("ignore_proxy")
portal = "https://app.kindlingai.dev/dl/components"

def fail(msg):
    print("Error: " + msg, file=sys.stderr); sys.exit(1)

def current(name):
    p = comp / name / "current"
    return p.read_text().strip() if p.exists() else None

if args[1] == "install":
    name, _, spec = args[2].partition("@")
    if spec in ("canary", "stable"):
        if offline: fail(f"failed to fetch {portal}/{name}/{spec}.json")
        version = world[spec]
        if version is None: fail(f"non-success status from {portal}/{name}/{spec}.json")
    else:
        version = spec
        if not (comp / name / version).is_dir() and offline:
            fail(f"failed to fetch {portal}/{name}/{version}/manifest.json")
    if world.get("no_asset") and spec != "stable":
        fail(f"unsupported component: component `{name}` {version} has no asset for `x`")
    vdir = comp / name / version
    if not vdir.is_dir():
        vdir.mkdir(parents=True)
        content = world["content"].format(name=name, v=version)
        (vdir / name).write_text(content); (vdir / name).chmod(0o755)
        digest = hashlib.sha256(content.encode()).hexdigest()
        assets = {k: {"url": f"{portal}/{name}/{version}/{k}/{name}", "sha256": digest, "bin": name}
                  for k in world["keys"]}
        (vdir / "manifest.json").write_text(json.dumps({"name": name, "version": version, "assets": assets}))
        (vdir / "manifest.json.sig").write_text("sig")
        (vdir / ".installed.json").write_text(json.dumps({"asset_key": world["install_key"], "format": "raw",
            "bin": name, "files": {name: digest}}))
        for other in (comp / name).iterdir():
            if other.is_dir() and other.name != version: shutil.rmtree(other)
    (comp / name / "current").write_text(version)
    print(f"Installed {name} {version} -> {vdir / name}")
elif args[1] == "status":
    out = []
    for name in ("tesserax", "model-loader", "mentat", "exlr8enc", "realmark"):
        v = current(name)
        out.append({"name": name, "active_version": v, "installed_versions": [v] if v else [],
                    "active_bin": str(comp / name / v / name) if v else None})
    print(json.dumps(out))
elif args[1] == "verify":
    print(json.dumps([{"name": n.name, "version": current(n.name), "ok": True, "message": "ok"}
                      for n in comp.iterdir() if n.is_dir()]))
"""


def key_set(product):
    return [r["key"] for r in smoke.PRODUCTS[product]["rows"]]


class FakeNet:
    def __init__(self):
        self.files = {}

    def get(self, url, allow_404=False):
        if url in self.files:
            return self.files[url]
        if allow_404:
            return None
        raise smoke.Fail(f"GET {url} failed: HTTP 404")

    def download(self, url, dest):
        data = self.get(url)
        Path(dest).write_bytes(data)
        return hashlib.sha256(data).hexdigest()


def tarball(members):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for name, data in members:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


CONTENT = '#!/bin/sh\necho "{name} {v}"\n'


@POSIX_ONLY
class SmokeRun(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        (self.tmp / "fake.py").write_text(FAKE_CLI)
        self.world = {
            "canary": "1.1.0",
            "stable": "1.0.0",
            "content": CONTENT,
            "keys": key_set("model-loader"),
            "install_key": "linux-x64-cuda",
        }
        self.net = FakeNet()
        patcher = mock.patch.dict(os.environ, {"FAKE_WORLD": str(self.tmp / "world.json")})
        patcher.start()
        self.addCleanup(patcher.stop)

    def ctx(self, optional=False, version="1.1.0"):
        (self.tmp / "world.json").write_text(json.dumps(self.world))
        self.serve(version)
        cli = smoke.Cli([sys.executable, str(self.tmp / "fake.py")], self.tmp / "state")
        work = self.tmp / "work"
        work.mkdir(exist_ok=True)
        return smoke.Ctx(
            "model-loader",
            version,
            "linux-x64",
            "cuda",
            "linux-x64-cuda",
            optional,
            "canary",
            self.net,
            cli,
            work,
        )

    def serve(self, version, producer_bytes=None, asset_bytes=None):
        """Registers the asset the manifest points at and the producer's release for `version`."""
        content = CONTENT.format(name="model-loader", v=version).encode()
        base = f"{smoke.PORTAL}/dl/components/model-loader"
        self.net.files[f"{base}/{version}/linux-x64-cuda/model-loader"] = asset_bytes or content
        rel = f"https://github.com/kindlingai/model-loader/releases/download/v{version}"
        name = f"model-loader_{version}_linux_amd64.tar.gz"
        data = tarball([(f"model-loader_{version}_linux_amd64/model-loader", producer_bytes or content)])
        self.net.files[f"{rel}/{name}"] = data
        self.net.files[f"{rel}/SHA256SUMS"] = f"{hashlib.sha256(data).hexdigest()}  {name}\n".encode()

    def point(self, channel, version):
        url = f"{smoke.PORTAL}/dl/components/model-loader/{channel}.json"
        if version is None:
            self.net.files.pop(url, None)
        else:
            self.net.files[url] = json.dumps({"name": "model-loader", "version": version}).encode()

    def run_smoke(self, ctx):
        self.point("canary", self.world["canary"])
        self.point("stable", self.world["stable"])
        smoke.run_smoke(ctx, wait=0, interval=0)
        return {p["phase"]: p for p in ctx.evidence["phases"]}

    def test_first_release_has_no_prior_stable(self):
        self.world["stable"] = None
        ph = self.run_smoke(self.ctx())
        self.assertEqual(ph["fresh"]["producer_check"], "matched")
        self.assertEqual(ph["offline"]["channel_lookup"], "refused")
        self.assertIn("no stable", ph["upgrade"]["skipped"])

    def test_upgrade_from_prior_stable(self):
        ctx = self.ctx()
        ph = self.run_smoke(ctx)
        self.assertEqual(ctx.evidence["prior_stable"], "1.0.0")
        self.assertEqual(ph["upgrade"]["version"], "1.1.0")
        self.assertEqual(ph["prior-stable"]["version"], "1.0.0")

    def test_candidate_already_stable_skips_upgrade(self):
        self.world["stable"] = "1.1.0"
        ph = self.run_smoke(self.ctx())
        self.assertIn("already stable", ph["upgrade"]["skipped"])

    def test_stale_canary_pointer_fails(self):
        self.world["canary"] = "1.0.9"
        with self.assertRaisesRegex(smoke.Fail, "pointer for model-loader is 1.0.9"):
            self.run_smoke(self.ctx())

    def test_cli_that_resolves_another_version_fails(self):
        ctx = self.ctx()
        self.point("canary", "1.1.0")
        self.world["canary"] = "1.0.9"
        (self.tmp / "world.json").write_text(json.dumps(self.world))
        with self.assertRaisesRegex(smoke.Fail, "CLI installed model-loader 1.0.9"):
            smoke.run_smoke(ctx, wait=0, interval=0)

    def test_asset_bytes_differing_from_signed_digest_fail(self):
        ctx = self.ctx()
        self.serve("1.1.0", asset_bytes=b"tampered")
        with self.assertRaisesRegex(smoke.Fail, "signed manifest says"):
            self.run_smoke(ctx)

    def test_installed_bytes_differing_from_producer_release_fail(self):
        ctx = self.ctx()
        self.serve("1.1.0", producer_bytes=b"#!/bin/sh\necho other\n")
        with self.assertRaisesRegex(smoke.Fail, "producer release asset"):
            self.run_smoke(ctx)

    def test_offline_check_fails_when_the_proxy_does_not_block(self):
        self.world["ignore_proxy"] = True
        with self.assertRaisesRegex(smoke.Fail, "dead proxy"):
            self.run_smoke(self.ctx())

    def test_unreviewed_manifest_target_fails(self):
        self.world["keys"] = key_set("model-loader") + ["linux-x64-vulkan"]
        with self.assertRaisesRegex(smoke.Fail, "unreviewed targets"):
            self.run_smoke(self.ctx())

    def test_missing_required_target_fails(self):
        self.world["keys"] = key_set("model-loader")[:-1]
        with self.assertRaisesRegex(smoke.Fail, "lacks required targets"):
            self.run_smoke(self.ctx())

    def test_missing_asset_fails_unless_target_is_optional(self):
        self.world["no_asset"] = True
        with self.assertRaisesRegex(smoke.Fail, "has no asset for"):
            self.run_smoke(self.ctx())
        ph = self.run_smoke(self.ctx(optional=True))
        self.assertIn("optional target absent", ph["fresh"]["skipped"])
        self.assertNotIn("upgrade", ph)


@POSIX_ONLY
class PinnedCli(unittest.TestCase):
    def pins(self, tmp, payload, integrity=None):
        tgz = tarball([("package/bin/kindling", payload)])
        digest = "sha512-" + base64.b64encode(hashlib.sha512(tgz).digest()).decode()
        pin = {
            "version": "0.4.7",
            "registry": "https://registry.example",
            "packages": {
                "linux-x64": {
                    "package": "@kindlingai/cli-linux-x64",
                    "integrity": integrity or digest,
                    "bin": "package/bin/kindling",
                }
            },
        }
        (tmp / "cli-pins.json").write_text(json.dumps(pin))
        net = FakeNet()
        net.files["https://registry.example/@kindlingai/cli-linux-x64/-/cli-linux-x64-0.4.7.tgz"] = tgz
        return net

    def install(self, payload, integrity=None):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            work = tmp / "w"
            work.mkdir()
            net = self.pins(tmp, payload, integrity)
            with mock.patch.object(smoke, "HERE", tmp):
                return smoke.install_pinned_cli(net, work, "linux-x64")

    def test_accepts_matching_integrity_and_version(self):
        exe, version = self.install(b'#!/bin/sh\necho "kindling 0.4.7"\n')
        self.assertEqual(version, "0.4.7")
        self.assertEqual(len(exe), 1)

    def test_rejects_tampered_package(self):
        with self.assertRaisesRegex(smoke.Fail, "pinned integrity"):
            self.install(b"x", integrity="sha512-AAAA")

    def test_rejects_binary_reporting_another_version(self):
        with self.assertRaisesRegex(smoke.Fail, "want kindling 0.4.7"):
            self.install(b'#!/bin/sh\necho "kindling 0.4.6"\n')

    def test_shipped_pins_cover_every_declared_host(self):
        pins = json.loads((smoke.HERE / "cli-pins.json").read_text())
        self.assertEqual(set(pins["packages"]), set(smoke.FOUR))
        self.assertEqual(pins["version"], "0.4.7")
        for pin in pins["packages"].values():
            self.assertTrue(pin["integrity"].startswith("sha512-"))


class Plan(unittest.TestCase):
    def test_every_product_declares_its_hosts(self):
        expect = {
            "model-loader": ("kindlingai/model-loader", "1.2.3", 6, set(smoke.FOUR)),
            "tesserax": ("kindlingai/tessera", "0.7.7", 4, set(smoke.FOUR)),
            "mentat": ("kindlingai/mentat", "0.29.0", 4, set(smoke.FOUR)),
            "realmark": ("kindlingai/realmark", "1.0.0", 4, set(smoke.FOUR)),
            "exlr8enc": ("kindlingai/exlr8enc", "a" * 40, 5, {"linux-x64", "linux-arm64", "darwin-arm64"}),
        }
        for product, (repo, version, rows, hosts) in expect.items():
            got, matrix = smoke.plan(repo, version)
            self.assertEqual(got, product)
            self.assertEqual(len(matrix["include"]), rows)
            self.assertEqual({r["platform"] for r in matrix["include"]}, hosts)

    def test_model_loader_covers_the_six_signed_keys(self):
        _, matrix = smoke.plan("kindlingai/model-loader", "1.2.3")
        self.assertEqual(
            sorted(r["key"] for r in matrix["include"]),
            sorted(
                [
                    "linux-x64-cuda",
                    "linux-x64-rocm",
                    "linux-x64-intel",
                    "linux-arm64-cuda",
                    "darwin-arm64-metal",
                    "windows-x64",
                ]
            ),
        )

    def test_realmark_resolves_the_any_target_on_every_host(self):
        _, matrix = smoke.plan("kindlingai/realmark", "1.0.0")
        self.assertEqual({r["key"] for r in matrix["include"]}, {"any"})

    def test_only_the_intel_encoder_target_is_optional(self):
        _, matrix = smoke.plan("kindlingai/exlr8enc", "b" * 40)
        self.assertEqual([r["name"] for r in matrix["include"] if r["optional"]], ["linux-x64 intel"])

    def test_runner_labels_round_trip_as_json(self):
        _, matrix = smoke.plan("kindlingai/exlr8enc", "b" * 40)
        by = {r["name"]: json.loads(r["runner"]) for r in matrix["include"]}
        self.assertEqual(by["linux-x64 cuda"], ["cpu", "x64", "sm"])
        self.assertEqual(by["darwin-arm64 metal"], "blacksmith-6vcpu-macos-latest")

    def test_repository_match_ignores_case_and_rejects_strangers(self):
        self.assertEqual(smoke.product_for_repository("KindlingAI/Mentat"), "mentat")
        with self.assertRaises(smoke.Fail):
            smoke.product_for_repository("kindlingai/cli")

    def test_version_shape_is_enforced_per_product(self):
        for repo, bad in [
            ("kindlingai/model-loader", "1.2"),
            ("kindlingai/model-loader", "v1.2.3"),
            ("kindlingai/model-loader", "1.2.3-rc.1"),
            ("kindlingai/realmark", "01.2.3"),
            ("kindlingai/exlr8enc", "1.2.3"),
            ("kindlingai/exlr8enc", "A" * 40),
            ("kindlingai/exlr8enc", "a" * 39),
        ]:
            with self.assertRaises(smoke.Fail, msg=f"{repo} {bad}"):
                smoke.plan(repo, bad)


class Helpers(unittest.TestCase):
    def test_archive_with_duplicate_target_is_rejected(self):
        with tempfile.NamedTemporaryFile(suffix=".tar.gz") as f:
            f.write(tarball([("a/tool", b"1"), ("b/tool", b"2")]))
            f.flush()
            with self.assertRaisesRegex(smoke.Fail, "twice"):
                smoke.member_hashes(f.name, {"tool"})

    def test_archive_missing_a_target_is_rejected(self):
        with tempfile.NamedTemporaryFile(suffix=".tar.gz") as f:
            f.write(tarball([("a/tool", b"1")]))
            f.flush()
            with self.assertRaisesRegex(smoke.Fail, "lacks"):
                smoke.member_hashes(f.name, {"tool", "tool-serve"})

    def test_offline_env_replaces_every_proxy_and_drops_kindling_vars(self):
        with mock.patch.dict(
            os.environ, {"https_proxy": "http://corp:3128", "NO_PROXY": "*", "KINDLING_BACKEND": "cuda"}
        ):
            env = smoke.clean_env(offline=True)
        self.assertNotIn("KINDLING_BACKEND", env)
        self.assertNotIn("NO_PROXY", env)
        self.assertEqual(env["HTTPS_PROXY"], smoke.DEAD_PROXY)
        self.assertEqual(env["https_proxy"], smoke.DEAD_PROXY)

    def test_asset_format_follows_the_cli_rules(self):
        self.assertEqual(smoke.asset_format({"url": "https://x/a.tar.gz?sig=1"}), "tar.gz")
        self.assertEqual(smoke.asset_format({"url": "https://x/a", "format": "tgz"}), "tar.gz")
        self.assertEqual(smoke.asset_format({"url": "https://x/a.tar.gz", "format": "raw"}), "raw")
        with self.assertRaises(smoke.Fail):
            smoke.asset_format({"url": "https://x/a", "format": "zip"})

    def test_plain_http_is_refused(self):
        with self.assertRaisesRegex(smoke.Fail, "non-HTTPS"):
            smoke.Net._open("http://example.com/a")


if __name__ == "__main__":
    unittest.main()
