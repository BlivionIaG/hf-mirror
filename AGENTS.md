# Agent notes

hf-mirror is a single Rust binary (axum + reqwest) that caches the Hugging Face Hub for a home/lab network. Read README.md and docs/architecture.md first; update docs/architecture.md when behaviour changes.

- `src/hub.rs`: Hub URL parsing (`resolve` paths, `/api/{models,datasets,spaces}/…`). Validates every path segment, so nothing user-controlled reaches the filesystem unchecked.
- `src/store.rs`: on-disk layout, metadata cache, blob download coordination (lock file + lease), checksum verification, and tailing readers.
- `src/xet.rs`: chunk-level XET cache (`xet = true`): token route, the mirror's CAS endpoints (reconstructions, xorb ranges), sealed tokens/URLs, chunk parsing and XET hashing, file-level verification, and rebuilding whole files from cached chunks for plain HTTP clients (`xet_http_from_chunks`).
- `src/server.rs`: HTTP handlers. Resolve metadata (upstream HEAD, or cache when offline), background download task, `/api` proxy + cache.
- `src/access.rs` + `src/glob.rs`: allow/deny rules (case-insensitive globs); `src/hosts.rs`: `Host` allowlist.
- `src/admin.rs` + `src/mcp.rs`: admin API (`/_mirror/*`) and the MCP tools over it. `src/projects.rs`: replication projects (pins, quota, schedule via `src/localtime.rs`). `src/evict.rs`: LRU eviction. `src/usage.rs`: disk usage.
- `src/main.rs`: config merge, serve loop with header timeout and graceful SIGTERM shutdown.
- `tests/mirror.rs`: end-to-end tests against an in-process fake Hub. Add a case there for any behaviour change. `tests/xet.rs` does the same for the XET chunk cache, with a fake XET CAS.

Invariants to keep:
- Never relay upstream's XET headers (`X-Xet-*`, `Link`) or XET tokens to clients, or `hf_xet` will bypass the mirror (and get a token made from `HF_TOKEN`). With `xet = true` the mirror sends its *own* `X-Xet-Hash` / `X-Xet-Refresh-Route` pointing at itself; with it off, `xetHash` is stripped from API listings.
- XET tokens and fetch URLs handed to clients are sealed (`Xet::seal`): never put an upstream URL or token in them in clear, and never fetch a URL a client supplied.
- A cached XET range is only reused once its chunks parsed (`Check::XetChunks`); it is `.verified` only after a whole file built from it matched its XET hash.
- HEAD on a resolve URL must answer 200 with `X-Repo-Commit`, `ETag` and size, without downloading.
- A blob only appears in `blobs/` after its checksum is verified. Readers of an in-progress download don't get the last bytes until then.
- Everything in `cache_dir` must stay safe for several processes or nodes sharing it (temp + rename, `create_new` locks).

Checks: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`. MSRV is Rust 1.88 (`rust-version` in Cargo.toml). Add user-visible changes to CHANGELOG.md.
