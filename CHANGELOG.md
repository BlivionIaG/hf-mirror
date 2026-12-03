# Changelog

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
