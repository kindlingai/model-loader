# model-loader

Downloads large model files once and copies them to every machine on your
network. A node that is only serving files it already has uses very little
memory.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/fleet-dark.png">
  <img src="docs/img/fleet.png" alt="A model downloaded once by the root, nas, and copied to four peers">
</picture>

Every node runs the same binary (`model-loader serve`). `--mode` sets what it does:

- **root** downloads catalog models from their source (peer-to-peer, Hugging
  Face, or plain HTTP) into its local store. Peer-to-peer downloads are enabled
  by default (`--no-p2p` disables them; `--p2p-seed` opts in to seeding
  verified files back to the public peer-to-peer network). Set `HF_TOKEN` in
  its environment (or place a token at `$HF_HOME/token` or
  `~/.cache/huggingface/token`) to fetch gated or private Hugging Face repos;
  the token needs access granted to each gated repo. Set `HF_ENDPOINT` to
  target a custom Hugging Face Hub endpoint.
- **peer** copies missing files from other nodes, either the root or another
  peer. It does not need internet access.
- **both** does both. Use this on a single machine.

Every node serves the files it has to the other nodes, so peers can copy from
each other instead of all copying from the root.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/node-dark.png">
  <img src="docs/img/node.png" alt="The parts of one node: inputs, reconcile loop, transfer, store and HTTP server">
</picture>

Files are transferred in 64 MiB segments (or smaller per-file segment sizes
configured in `catalog.toml`). Each segment is checked against its sha256
before it is marked done or served to other nodes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/segments-dark.png">
  <img src="docs/img/segments.png" alt="spark-02 copying a file in segments from spark-01 and nas">
</picture>

See [docs/design.md](docs/design.md) for the full design and
[docs/protocol.md](docs/protocol.md) for the wire format.

## CLI

```sh
model-loader serve --mode=both --catalog=/etc/model-loader/catalog.toml
model-loader check unix:/var/lib/model-loader/model-loader.sock
model-loader p2p-meta /path/to/model --out model.p2p
model-loader --version
```

`model-loader --version` prints the version the binary was built from.
`model-loader check <ADDR>` probes the local request API (`GET /requests`) and
exits 0 on HTTP 200 or 1 otherwise.
`model-loader p2p-meta <DIR> --out <PATH>` builds peer-to-peer metadata for a
model directory and prints its `magnet:` URI.

## Peer-to-peer distribution

Peer-to-peer downloads are enabled by default for catalog entries with a
`magnet` locator. Pass `--no-p2p` to disable peer-to-peer downloads entirely:
models that also configure a Hugging Face `repo` fall back to the Hub, and
peer-to-peer-only models report an error without affecting other catalog
entries. Seeding is off by default; pass `--p2p-seed` to recheck and seed
verified holdings back to the public peer-to-peer network. Pass
`--p2p-port-map` on home networks to request NAT-PMP port forwarding.

## Bandwidth caps

Off by default. `--origin-rate` caps what the node reads from origins
(Hugging Face or HTTP), `--peer-rate` caps what it copies from LAN peers,
`--p2p-rate` caps peer-to-peer downloads, and `--p2p-seed-rate` caps
peer-to-peer uploads, in bytes per second across every transfer on the node,
with an optional `K`, `M` or `G` suffix (`--origin-rate=50M` is 50 MiB/s). See
[docs/design.md](docs/design.md#bandwidth-caps).

## Releases

Releases are automated with `release-please` (`release-please-config.json`,
`.release-please-manifest.json`, `.github/workflows/release.yml`). Pull request
titles follow [Conventional Commits](https://www.conventionalcommits.org/)
(checked by `.github/workflows/pr-title.yml`): before `1.0.0`, `feat:`, `fix:`,
`perf:`, and `revert:` bump the patch version (`0.1.x`), while breaking changes
(`!:` or `BREAKING CHANGE:`) bump the minor version (`0.x.0`); use a
`Release-As: X.Y.Z` footer to request an explicit version.

Merging the Release PR updates `Cargo.toml`, `Cargo.lock`, `CHANGELOG.md`, and
`.release-please-manifest.json`, creates the `vX.Y.Z` tag and a draft GitHub
Release, then tests the tagged commit before publishing:

- `ghcr.io/kindlingai/model-loader:<version>` and `:v<version>` for linux/amd64
  and linux/arm64, with `:canary` after signed delivery. The
  static musl binary is at `/usr/local/bin/model-loader`.
- GitHub Release assets (`model-loader_<version>_linux_{amd64,arm64}.tar.gz`,
  `model-loader_<version>_darwin_arm64.tar.gz`,
  `model-loader_<version>_windows_amd64.tar.gz`, and `SHA256SUMS`) with GitHub
  build-provenance attestations for the tarballs, `SHA256SUMS`, and container
  image:

```bash
gh attestation verify model-loader_<version>_linux_arm64.tar.gz -R kindlingai/model-loader
gh attestation verify oci://ghcr.io/kindlingai/model-loader@sha256:<digest> -R kindlingai/model-loader
```

The release stays a prerelease while the workflow checks explicit
`kindling components install model-loader@canary` installs and upgrades.
After **Canary verified** succeeds, a release owner runs **Promote** on
`main` with the tested `X.Y.Z` or `vX.Y.Z`. Promote
checks the producer run, signed canary and prior stable version before moving
the image digest, signed stable pointer and GitHub default. Each move has a
readback. To withdraw a candidate, attach a release asset named `WITHDRAWN`.
Retry failed jobs in the original run. Changed bytes require a new version.
A legacy release without `component-candidate.json` cannot be promoted.
Cut a new version through the Release PR rather than rebuilding the old tag.

## Layout

```
src/main.rs         CLI entrypoint (`serve`, `check`, `--version`)
src/env.rs          environment variable and Hugging Face token lookup
src/cmd/            CLI subcommands and local request API listener/probe
src/catalog/        desired-state TOML parsing (`catalog.toml`, `selection.toml`)
src/store/          local content store, manifests, integrity, disk budget
src/source/         download sources (http, huggingface)
src/p2p/            peer-to-peer distribution, metadata builder, and seeding
src/transfer/       resumable range-fetch engine
src/want.rs         what a node must hold: selection to needed segments
src/request.rs      named requests from local consumers (gr8), saved in the store
src/xxh64.rs        XXH64 (seed 0), for consumer range checksums
src/discovery/      peer discovery backends (static, k8s DNS, mentat)
src/server/         LAN-facing HTTP server (status/manifest/segments/blob), local request API
src/daemon/         reconcile loop tying it together
deploy/k8s/         Kustomize manifests; examples/gr8 runs gr8 beside a peer
deploy/compose/     docker-compose.yml; gr8.yml adds gr8 on the same box
deploy/spark-os/    systemd unit, env template and gr8 compose override
```

## License

AGPL-3.0. See [LICENSE](LICENSE).
