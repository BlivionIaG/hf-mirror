# syntax=docker/dockerfile:1
#
# Minimal image: a statically linked (musl) binary on distroless/static.
# No shell, no package manager, runs as uid 10001.
#
# The builder always runs on the build machine's own architecture and
# cross-compiles with cargo-zigbuild, so multi-arch builds don't need QEMU:
#   docker buildx build --platform linux/amd64,linux/arm64 -t hf-mirror .

FROM --platform=$BUILDPLATFORM rust:1-trixie AS builder
ARG ZIG_VERSION=0.17.1
ARG CARGO_ZIGBUILD_VERSION=0.24.1
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && pip3 install --no-cache-dir --break-system-packages "ziglang==${ZIG_VERSION}" \
    && cargo install --locked "cargo-zigbuild@${CARGO_ZIGBUILD_VERSION}" \
    && rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
ARG TARGETARCH
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETARCH} \
    --mount=type=cache,target=/app/target,id=hf-mirror-target-${TARGETARCH} \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-musl ;; \
      arm64) target=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && cargo zigbuild --release --locked --target "$target" \
    && mkdir -p /out/var/lib/hf-mirror \
    && cp "target/$target/release/hf-mirror" /out/hf-mirror

# distroless/static ships CA certificates, /etc/passwd and tzdata, nothing else.
FROM gcr.io/distroless/static-debian13
COPY --from=builder /out/hf-mirror /usr/local/bin/hf-mirror
# Owned by the runtime user, so a fresh named volume is writable.
COPY --from=builder --chown=10001:10001 /out/var/lib/hf-mirror /var/lib/hf-mirror
USER 10001:10001
VOLUME ["/var/lib/hf-mirror"]
EXPOSE 8080
ENV HF_MIRROR_CACHE_DIR=/var/lib/hf-mirror \
    HF_MIRROR_LISTEN=0.0.0.0:8080
ENTRYPOINT ["/usr/local/bin/hf-mirror"]
