# Agent rules

`model-loader` is a single Rust binary (edition 2024) that fetches model files
once from WAN origins and distributes them across LAN peers. It builds as a
static musl executable with pure-Rust TLS (`rustls`).

## Crate layout

- `src/main.rs`: CLI entrypoint (`clap` 4 derive) and process lifecycle returning `ExitCode`.
- `src/lib.rs`: Library root exporting daemon, server, store, source, transfer, discovery, catalog, request, want, and xxh64 modules.
- `src/env.rs`: Centralized environment variable and Hugging Face token lookup.
- `src/cmd/`: CLI subcommand handling and local request API socket/TCP listener and probe.
- `src/catalog/`: Strict TOML parsing and validation for `catalog.toml` and `selection.toml`, plus glob path matching.
- `src/store/`: Content store (`manifests/`, `models/`, `state/`, `hashes/`, `requests/`), durable atomic metadata writes, hole punching, page-cache eviction, and disk accounting.
- `src/source/`: Origin fetchers (`huggingface`, `http`) and TLS/HTTP transport.
- `src/p2p/`: Peer-to-peer WAN distribution, metadata manifest builder, seeding, NAT-PMP port mapping, and streaming metadata publisher.
- `src/transfer/`: Resumable range-fetch engine, streaming whole-file SHA-256 verification, rate limiter, and peer HTTP client.
- `src/want.rs`: Resolves selections and local requests into required segments and consumer range checksums.
- `src/request.rs`: Persistent local consumer requests (`PUT/GET/DELETE /requests/{name}`).
- `src/xxh64.rs`: Seed-0 XXH64 verification for consumer byte ranges.
- `src/discovery/`: Peer discovery backends (`static`, `k8s` DNS via `hickory-resolver`, `mentat`).
- `src/server/`: `hyper` 1 LAN server (`/status`, `/manifest`, `/segments`, `/blob`) and local request API (`/catalog`, `/requests`).
- `src/daemon/`: Reconcile loop, pull-through coordination, relay, dedup copy, disk reservation, and fleet-safe eviction.
- `deploy/`: Deployment manifests for Docker Compose (`deploy/compose/`), Kubernetes Kustomize (`deploy/k8s/`), and kindling-spark-os systemd (`deploy/spark-os/`).

## CLI and TOML contract

- `model-loader --version`: Prints `model-loader <version>` to stdout (`MODEL_LOADER_VERSION` if set at compile time, otherwise `CARGO_PKG_VERSION`).
- `model-loader serve --mode <root|peer|both> --catalog <PATH> [OPTIONS]`: Runs a node daemon with double-dash flags (`--selection`, `--store`, `--listen`, `--node-id`, `--discovery`, `--peers`, `--k8s-service`, `--k8s-port`, `--mentat-url`, `--mentat-port`, `--mentat-prefer-tags`, `--reconcile-interval`, `--max-concurrent-transfers`, `--pull-workers`, `--origin-rate`, `--peer-rate`, `--origin-http2`, `--verify-on-start`, `--disk-budget`, `--min-free`, `--dedup`, `--local-listen`, `--relay`, `--no-p2p`, `--p2p-seed`, `--p2p-rate`, `--p2p-seed-rate`, `--p2p-port-map`, `--p2p-port`).
- `model-loader check <ADDR>`: Probes `GET /requests` on the local request API with a 3 s timeout and optional `MODEL_LOADER_LOCAL_TOKEN` bearer auth; exits 0 on HTTP 200 and 1 otherwise.
- `model-loader p2p-meta <DIR> --out <PATH>`: Builds peer-to-peer metadata for a model revision directory and prints its `magnet:` URI.
- `catalog.toml`: Uses `[[models]]` entries (`name`, `revision`, optional `size_hint`, `notes`, `[models.source]` with optional `type`, `repo`, `magnet`, or `url`, optional `[[models.segment_sizes]]` with `path` and `size`). Parsed with `#[serde(deny_unknown_fields)]`.
- `selection.toml`: Uses optional `wanted = [...]` and optional `[[partial]]` entries (`model`, optional `revision`, optional `include`, `exclude`, and `[[partial.ranges]]` with `path` and `ranges = [{ offset, length, xxh64? }]`) and optional `[[remove]]` entries (`id` of 12 lowercase alphanumerics, `model`, and a 40-digit lowercase `revision`) that purge a revision from the node's store. Parsed with `#[serde(deny_unknown_fields)]`.
- Environment variables (read only through `src/env.rs`):
  - `HF_TOKEN` (falls back to `$HF_HOME/token`, then `~/.cache/huggingface/token`)
  - `HF_ENDPOINT`
  - `MODEL_LOADER_LOCAL_TOKEN`

## Verification

Run these checks before committing:

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo nextest run --locked
cargo nextest run --locked --cargo-profile release -E 'test(/scale_/)'
```

When changing deployment manifests or TOML configs, also validate them:

```sh
kubectl kustomize deploy/k8s/base >/dev/null
kubectl kustomize deploy/k8s/examples/gr8 >/dev/null
kubectl kustomize deploy/k8s/examples/gr8-mentat >/dev/null
docker compose -f deploy/compose/docker-compose.yml config >/dev/null
docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/gr8.yml config >/dev/null
python3 -c 'import pathlib, tomllib; [tomllib.loads(p.read_text()) for p in pathlib.Path("deploy").rglob("*.toml")]'
```

## Code and prose rules

- Use plain, active, present-tense prose in comments, error messages, and documentation. Avoid em-dashes and historical narration.
- Keep source files under 1,000 lines and split cohesive submodules rather than growing monoliths.
- Keep dependencies minimal. `deny.toml` bans OpenSSL and C/C++ build systems (`cc` is permitted solely for `ring`).
- Follow `clippy.toml`: return `ExitCode` from `main()` instead of calling `std::process::exit`, and centralize environment reads in `src/env.rs`.
- Keep `rust-toolchain.toml` and `Dockerfile` `RUST_IMAGE` pinned to the same Rust version.

## Security and durability invariants

- Validate `model`, `revision`, and relative file paths at catalog, manifest, store, and HTTP boundaries. Reject empty values, `.`, `..`, backslashes, NUL bytes, leading or trailing slashes, and any path escaping the store root. Never follow symlinks when creating, truncating, or writing store files.
- Write manifests, state files, requests, and segment hash files atomically: create a unique temp file (`create_new`), write all bytes, `sync_all`, rename into place, and `fsync` the parent directory.
- Never attach `HF_TOKEN` to plaintext HTTP requests or cross-host redirects. Require `MODEL_LOADER_LOCAL_TOKEN` with constant-time comparison whenever the local API binds TCP, and keep the local unix socket mode `0660`.
- Serve only verified byte ranges from `/blob`. Create store files mode `0644` and directories mode `0755` so read-only consumers (`gr8`, `tessera`) read weights in place.
- Honor `X-No-Pull` and `X-Relayed` to prevent pull-through and relay loops.
