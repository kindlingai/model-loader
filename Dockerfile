# model-loader image, published as ghcr.io/kindlingai/model-loader:<version>
# for linux/amd64 and linux/arm64.
#
# The binary is static (musl) and sits at /usr/local/bin/model-loader,
# so kindling-spark-os can COPY --from this image pinned by digest, the same
# way it takes mentatd. The runtime is alpine rather than distroless because
# deploy/compose wraps the command in /bin/sh to expand env vars.
#
# The `binary` target holds only the binary; the release workflow exports it
# with `docker buildx build --target binary --output type=local,...`.
ARG RUST_IMAGE=rust:1-alpine
ARG XX_IMAGE=tonistiigi/xx:1.6.1
ARG RUNTIME_IMAGE=alpine:3

FROM --platform=$BUILDPLATFORM ${XX_IMAGE} AS xx

# Cross-compile on the build platform with xx; no emulation needed.
FROM --platform=$BUILDPLATFORM ${RUST_IMAGE} AS build
COPY --from=xx / /
RUN apk add --no-cache clang lld
ARG TARGETPLATFORM
# ring (rustls) compiles C, so the target needs a C toolchain and libc too.
RUN xx-apk add --no-cache xx-c-essentials
ARG VERSION=dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/target,id=model-loader-target-$TARGETPLATFORM \
    MODEL_LOADER_VERSION=${VERSION} xx-cargo build --release --locked \
      --bin model-loader --target-dir /target && \
    mkdir -p /out && \
    cp "/target/$(xx-cargo --print-target-triple)/release/model-loader" /out/model-loader && \
    xx-verify --static /out/model-loader

FROM scratch AS binary
COPY --from=build /out/model-loader /model-loader

FROM ${RUNTIME_IMAGE}
LABEL org.opencontainers.image.title="model-loader" \
      org.opencontainers.image.description="Download model files once and copy them to every node on the LAN" \
      org.opencontainers.image.source="https://github.com/kindlingai/model-loader"
COPY --from=build /out/model-loader /usr/local/bin/model-loader
EXPOSE 7762
ENTRYPOINT ["model-loader"]
