# model-loader image, published as ghcr.io/kindlingai/model-loader:<version>
# for linux/amd64 and linux/arm64.
#
# The binary is static (musl) and sits at /usr/local/bin/model-loader, so
# kindling-spark-os can COPY --from this image pinned by digest, the same way
# it takes mentatd. The runtime is alpine:3 (which ships /bin/sh and
# ca-certificates-bundle at /etc/ssl/cert.pem) because deploy/compose wraps
# the command in /bin/sh to expand env vars, and no fixed USER is set so both
# 0:1000 and 1000:1000 non-root containers work.
#
# The `binary` target holds only the static binary for `docker buildx build
# --target binary --output type=local,...`.
ARG RUST_IMAGE=rust:1.99.1-alpine
ARG RUNTIME_IMAGE=alpine:3

FROM ${RUST_IMAGE} AS build
ARG TARGETARCH
ARG VERSION=
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/target,id=model-loader-target-${TARGETARCH} \
    set -eu; \
    if [ -n "${VERSION}" ]; then export MODEL_LOADER_VERSION="${VERSION}"; fi; \
    cargo build --release --locked --bin model-loader --target-dir /target; \
    mkdir -p /out; \
    cp /target/release/model-loader /out/model-loader; \
    if ldd /out/model-loader 2>/dev/null | grep -q '=>'; then \
      echo "model-loader is not static" >&2; exit 1; \
    fi; \
    /out/model-loader --version

FROM scratch AS binary
COPY --from=build /out/model-loader /model-loader

FROM ${RUNTIME_IMAGE}
LABEL org.opencontainers.image.title="model-loader" \
      org.opencontainers.image.description="Fetch large model files once and fan out over LAN" \
      org.opencontainers.image.source="https://github.com/kindlingai/model-loader" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /out/model-loader /usr/local/bin/model-loader
RUN /usr/local/bin/model-loader --version
EXPOSE 7762
ENTRYPOINT ["model-loader"]
