FROM rust:1-slim-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /var/lib/hf-mirror hf-mirror \
    && mkdir -p /var/lib/hf-mirror && chown hf-mirror /var/lib/hf-mirror
COPY --from=builder /app/target/release/hf-mirror /usr/local/bin/hf-mirror
USER hf-mirror
VOLUME ["/var/lib/hf-mirror"]
EXPOSE 8080
ENV HF_MIRROR_CACHE_DIR=/var/lib/hf-mirror \
    HF_MIRROR_LISTEN=0.0.0.0:8080
HEALTHCHECK --interval=30s --timeout=3s CMD ["/bin/bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080"]
ENTRYPOINT ["hf-mirror"]
