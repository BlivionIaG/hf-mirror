# Agent notes

hf-mirror is a single Rust binary (axum + reqwest) that caches the Hugging Face Hub for a home/lab network. Read README.md and docs/architecture.md first; update docs/architecture.md when behaviour changes.

- `src/hub.rs`: Hub URL parsing (`resolve` paths, `/api/{models,datasets,spaces}/…`). Validates every path segment, so nothing user-controlled reaches the filesystem unchecked.
- `src/store.rs`: on-disk layout, metadata cache, blob download coordination (lock file + lease), checksum verification, and tailing readers.
- `src/server.rs`: HTTP handlers. Resolve metadata (upstream HEAD, or cache when offline), background download task, `/api` proxy + cache.
- `tests/mirror.rs`: end-to-end tests against an in-process fake Hub. Add a case there for any behaviour change.

Invariants to keep:
- Never return XET headers (`X-Xet-*`, `Link`) to clients, or `hf_xet` will bypass the mirror.
- HEAD on a resolve URL must answer 200 with `X-Repo-Commit`, `ETag` and size, without downloading.
- A blob only appears in `blobs/` after its checksum is verified. Readers of an in-progress download don't get the last bytes until then.
- Everything in `cache_dir` must stay safe for several processes or nodes sharing it (temp + rename, `create_new` locks).

Checks: `cargo fmt --check && cargo clippy --all-targets && cargo test`.
