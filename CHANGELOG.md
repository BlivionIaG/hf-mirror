# Changelog

## Unreleased

### Added
- More Prometheus metrics at `/metrics`: bytes sent to clients by source (`hfmirror_served_bytes_total{source="cache"|"upstream"}`, XET ranges included), upstream errors by kind (`hfmirror_upstream_errors_total{kind=...}`: connect, timeout, request, body, status_4xx, status_5xx, verify), an upstream time-to-headers histogram (`hfmirror_upstream_request_duration_seconds`), in-flight downloads and XET range fetches, cache size gauges (`hfmirror_cache_blobs`, `_blob_bytes`, `_xet_ranges`, `_xet_bytes`, refreshed at most every minute or after an eviction pass), `hfmirror_max_cache_size_bytes`, `hfmirror_build_info` and `hfmirror_process_start_time_seconds`. Existing metric names are unchanged.
- `metrics_listen` (`--metrics-listen`, `HF_MIRROR_METRICS_LISTEN`): serve `/metrics` and `/health` on a separate address, without the `Host` check, and stop serving `/metrics` on the main port. Unset, `/metrics` stays on the main port as before. Graceful shutdown covers both listeners.
- `GET /_mirror/stats` counters include bytes served by source and in-flight downloads.

## 0.3.0

Upgrading from 0.2.0 needs no config change. The cache directory format is unchanged.

### Changed
- The `/api` response cache is now bounded. Entries older than 30 days are pruned first, then the oldest past 1 GiB. Each node prunes hourly and after writing 64 MiB of new entries.
- Over HTTP/1 the server now requires request headers within 30 s, which also closes idle kept-alive connections; HTTP/2 connections get keep-alive pings. On `SIGTERM` (`docker stop`, systemd) it shuts down gracefully, giving in-flight requests up to 8 s.
- TLS now uses the `ring` backend instead of `aws-lc-rs`. With a size-optimized release profile (hashing and crypto crates still at `opt-level = 3`), the binary is about half its previous size.
- `RUST_LOG` takes a level or `target=level` pairs. An invalid value falls back to `hf_mirror=info`.
- The minimum supported Rust version is now 1.88.

### Performance
- Checksums are computed while the file is written, so there is no second pass over the file.
- Concurrent HEADs for the same file share one upstream lookup.
- XET verification of the same file is coalesced.
- Readers on the same node are woken as soon as data arrives instead of polling the partial file.
- Eviction skips its full scan while the cache is well under `max_cache_size`, and rescans at least every 10 minutes.

### Security
- All RustSec advisories are fixed, and `cargo audit` runs in CI on pull requests, pushes to master and daily.
- GitHub Actions are pinned by commit SHA. CodeQL runs on the Rust code and the workflows. Images carry build provenance attestations.
- Temporary file names are unique per process, so nodes sharing a cache directory never collide, even when every container runs as PID 1.
- Dependabot keeps Cargo, Actions and Docker dependencies up to date.

### Internal
- `regex` and `chrono` were replaced by small in-tree modules (`glob.rs`, `localtime.rs`). Pattern syntax is unchanged: globs with `*`, plus `?` in include filters.

## 0.2.0

The first tagged release:
- stream-and-cache mirror with checksum-verified, content-addressed storage;
- multi-node support through lock-file leases;
- allow/deny lists and the host allowlist;
- admin API and MCP endpoint;
- replication projects;
- LRU eviction and disk usage reporting;
- chunk-level XET cache;
- distroless multi-arch image on GHCR.
