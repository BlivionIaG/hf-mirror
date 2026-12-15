# Changelog

## Unreleased

### Fixed
- An unverified XET range found expired (older than 6 h) is deleted under its `.lock` lease, and only if it is still expired then. A copy just published by another request or node can no longer be deleted by path.

### Added
- `max_idle` (`--max-idle`, `HF_MIRROR_MAX_IDLE`, e.g. `30d`; at least `1h`): delete cached files (blobs and XET chunk ranges) not used for that long, whatever the cache size, plus abandoned partial downloads. Works alone or with `max_cache_size` (idle files go first, then least recently used ones while still over the limit). Same safety rules as size eviction: files pinned by a replication project, held by a live lock or used since the scan are kept, and the mtime is re-checked under the file's lock before deleting. With `max_idle` alone the cache is scanned at most once an hour. `POST /_mirror/evict` reports `max_idle_secs`, `expired_idle_blobs` and `expired_idle_bytes`, and `GET /_mirror/stats` shows `max_idle_secs`.
- `xet_http_from_chunks` (`--xet-http-from-chunks`, `HF_MIRROR_XET_HTTP_FROM_CHUNKS`, default `false`): with `xet = true`, plain HTTP downloads of XET-backed files (llama.cpp, `curl`, `huggingface_hub` without `hf_xet`, `hf_transfer`…) are rebuilt from the chunk cache instead of downloaded a second time, whole, into `blobs/`. A file used by both `hf_xet` and plain clients is then stored and downloaded once. `Range` requests decode only the chunks they need. A response reaching the end of the file gets its last bytes only once the file's XET hash matches the chunks it actually sent (not range markers), and each term's chunk sizes must match its length in the reconstruction. A cached range whose data no longer matches its index is dropped so the next request refetches it. The whole-file path is used when no reconstruction can be had, or when only the cached layout is available and needed chunks are missing. No new range fetch starts after the client disconnects. Enable it on every node sharing a cache. A copy already in `blobs/` is still served first. Prefetch and replication projects are unchanged. See [Plain HTTP from the chunk cache](docs/architecture.md#plain-http-from-the-chunk-cache-xet_http_from_chunks).

## 0.4.0

0.3.0 was never tagged, so this is the first release since 0.2.0 and includes the 0.3.0 changes below. Upgrading from 0.2.0 needs no config change: `project_storage` defaults to `shared`, which keeps today's layout, and the cache directory format is unchanged.

### Added
- `project_storage` (`HF_MIRROR_PROJECT_STORAGE`): keep each replication project's pinned files in `stores/<project>/`. `directories` works on any filesystem (local, NFS, iSCSI). `datasets` uses a ZFS dataset per project, so ZFS enforces the quota and each sync can be snapshotted. Files are still downloaded and verified in `blobs/`, then moved in at the end of each sync; files a project stops pinning go back to `blobs/`. Projects show their store in `storage`, and `GET /_mirror/usage` reports `project_store_bytes` per repo.
- `hf-mirror zfs init` and `hf-mirror zfs sync`: a host-side command (and a systemd timer in `deploy/systemd/`) that creates the per-project datasets with `recordsize=1M`, `compression=off`, `atime=off` and the project quota as `refquota`, hands them to uid 10001, and snapshots after each finished sync. The container stays unprivileged: no root, no capabilities, no `/dev/zfs`. See [docs/zfs.md](docs/zfs.md#per-project-datasets).
- More Prometheus metrics at `/metrics`: bytes sent to clients by source (`hfmirror_served_bytes_total{source="cache"|"upstream"}`, XET ranges included), upstream errors by kind (`hfmirror_upstream_errors_total{kind=...}`: connect, timeout, request, body, status_4xx, status_5xx, verify), an upstream time-to-headers histogram (`hfmirror_upstream_request_duration_seconds`), in-flight downloads and XET range fetches, cache size gauges (`hfmirror_cache_blobs`, `_blob_bytes`, `_xet_ranges`, `_xet_bytes`, refreshed at most every minute or on the next scrape after an eviction pass), `hfmirror_project_store_blobs` / `_bytes` for replication project stores (kept apart so the fill ratio against `max_cache_size` stays in the eviction scope), `hfmirror_max_cache_size_bytes`, `hfmirror_build_info` and `hfmirror_process_start_time_seconds`. Existing metric names are unchanged.
- `metrics_listen` (`--metrics-listen`, `HF_MIRROR_METRICS_LISTEN`): serve `/metrics` and `/health` on a separate address, without the `Host` check, and stop serving `/metrics` on the main port. Unset, `/metrics` stays on the main port as before. Graceful shutdown covers both listeners.
- `GET /_mirror/stats` counters include bytes served by source and in-flight downloads.

### Fixed
- With `xet = false`, `xetHash` is now removed from every JSON answer, not only from cached `GET`s: `POST …/paths-info`, listings sent without a `Content-Length`, and stale cached answers served while upstream is down (cached when XET was on) used to pass it through, so XET-aware clients tried XET and failed. A JSON answer over 32 MiB, or one that may hold `xetHash` but is not valid JSON, is refused (502) in that mode rather than passed through or cached unfiltered.

### Changed
- The admin token is checked by one middleware in front of every admin route (`/_mirror/*`, `/mcp`) instead of by each handler, so a new route can't miss it. Requests without the token now get 401 (or 404 with admin off) before their body is parsed: a malformed body no longer gets a 400/422 first.

### Performance
- A reconstruction request for an XET file found fully verified in the last 5 minutes no longer re-reads every range's `.hashes` to verify it again. Downloading one of its ranges resets that.
- Cache hits open the blob first and read its size and age from the open file, and only create directories when a download starts: fewer filesystem calls per hit.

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
