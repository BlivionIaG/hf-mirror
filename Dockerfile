FROM rust:1.86-slim AS builder

WORKDIR /app
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /app/target/release/hf-mirror /usr/local/bin/hf-mirror

RUN mkdir -p /var/lib/hf-mirror /etc/hf-mirror

VOLUME ["/var/lib/hf-mirror"]

EXPOSE 8080

ENV RUST_LOG=info

ENTRYPOINT ["hf-mirror"]
CMD ["serve", "--cache-dir", "/var/lib/hf-mirror", "--config", "/etc/hf-mirror/config.toml"]
