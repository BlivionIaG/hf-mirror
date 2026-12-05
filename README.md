# hf-mirror

A small, single-binary cache for the Hugging Face Hub. Point every machine on your network at it, and each model gets downloaded from Hugging Face **once**. After that it's served from your own disk.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/how-it-works-dark.svg">
  <img alt="How hf-mirror works: your machines ask the mirror; a cache hit is served from shared storage, a miss is downloaded once from Hugging Face, checked against its sha256, then stored" src="docs/img/how-it-works-light.svg" width="100%">
</picture>

- **Works with the official tools.** `huggingface_hub`, `hf download`, `transformers`, `diffusers`, vLLM, etc. You just set `HF_ENDPOINT`.
- **XET-backed repos supported.** Most of the Hub is stored on XET now. The mirror acts as the XET storage server for `hf_xet` clients by default, caching deduplicated chunk ranges so a new revision or a fine-tune that shares most of its weights with something already cached only downloads the chunks that changed. Chunks are checked against the file's XET hash, and plain HTTP clients (or mirrors run with `xet = false` / `--no-xet` / `HF_MIRROR_XET=false`) still download whole verified files over HTTP so nothing bypasses the mirror.
- **Integrity checked.** Each file is verified against the Hub's checksum before it's cached (sha256 for LFS/XET files, git sha1 for regular files). A corrupt download is thrown away and never served as complete.
- **Streams while downloading.** The first client gets bytes as they arrive. Other clients asking for the same file at the same time join the same download, and range requests work too.
- **Resumable.** Interrupted downloads continue from the partial file.
- **Deduplicated storage.** Files are stored by content hash, so an identical file in two repos or revisions is only stored once.
- **Offline fallback.** If Hugging Face is unreachable, anything already cached (files and API metadata) is still served. `--offline` forces this mode.
- **Shared storage ready.** Several nodes can share one cache directory (for example NFS behind a VIP). Nodes coordinate through lock files, so each file is downloaded once in total.

## Quick start

```bash
# Docker: ghcr.io/blivioniag/hf-mirror (distroless, ~5 MB, amd64 + arm64)
# Cache in ./hf-cache, or set HF_MIRROR_DATA=/tank/hf-mirror for a ZFS dataset.
mkdir -p hf-cache && sudo chown 10001:10001 hf-cache   # the container runs as uid 10001
docker compose -f docker/docker-compose.yml up -d

# Or without compose
docker run -d -p 8080:8080 -v /tank/hf-mirror:/var/lib/hf-mirror ghcr.io/blivioniag/hf-mirror:latest

# Or from source
cargo run --release -- --cache-dir ./hf-cache --listen 0.0.0.0:8080
```

On each client machine:

```bash
export HF_ENDPOINT=http://mirror.lan:8080
hf download Qwen/Qwen3-0.6B          # or snapshot_download / from_pretrained ...
```

## Configuration

Everything works without a config file. Settings come from flags, environment variables, or an optional TOML file (`--config`, see [`config.example.toml`](config.example.toml)).

| Flag | Env | Default | |
|---|---|---|---|
| `--listen` | `HF_MIRROR_LISTEN` | `0.0.0.0:8080` | |
| `--metrics-listen` | `HF_MIRROR_METRICS_LISTEN` | none | Separate address (e.g. `0.0.0.0:9101`) for `/metrics` and `/health`; `/metrics` then leaves the main port |
| `--cache-dir` | `HF_MIRROR_CACHE_DIR` | `/var/lib/hf-mirror` | Any local or shared filesystem |
| `--upstream` | `HF_MIRROR_UPSTREAM` | `https://huggingface.co` | |
| `--hf-token` | `HF_TOKEN` | none | Used for gated/private repos when the client sends no token |
| `--offline` | `HF_MIRROR_OFFLINE` | `false` | Serve from cache only |
| `--max-cache-size` | `HF_MIRROR_MAX_CACHE_SIZE` | none | Size limit for cached files (`2TB`, `500GiB`); least recently used, unpinned files are evicted past it |
| `--admin-token` | `HF_MIRROR_ADMIN_TOKEN` | none | Enables the admin API and MCP endpoint (16+ chars) |
| `--allowed-hosts` | `HF_MIRROR_ALLOWED_HOSTS` | none | Extra host names clients use in `HF_ENDPOINT` (comma-separated, `*.example.com` ok) |
| `--xet` | `HF_MIRROR_XET` | `true` | Chunk-level XET cache for `hf_xet` clients (`--no-xet` or `HF_MIRROR_XET=false` disables) |
| `--public-url` | `HF_MIRROR_PUBLIC_URL` | none | URL clients reach the mirror at, for XET URLs behind a TLS reverse proxy |
| `--project-storage` | `HF_MIRROR_PROJECT_STORAGE` | `shared` | Where replication projects keep their files: `shared`, `directories` (`stores/<project>/`, any filesystem), `datasets` (one ZFS dataset per project, see [docs/zfs.md](docs/zfs.md#per-project-datasets)) |
| `--config` | `HF_MIRROR_CONFIG` | none | TOML file: also `revision_ttl_secs`, `max_concurrent_downloads`, `[access]`, `[[projects]]` |

### Access control (allow/deny lists)

Restrict which repos the mirror will fetch and serve, in the config file:

```toml
[access]
allow = ["meta-llama/*", "Qwen/*", "datasets/HuggingFaceFW/*"]
deny  = ["*/private-*", "spaces/*"]
```

- Patterns are globs on `org/name` (`*` matches anything) and are anchored: `microsoft/*` doesn't match `not-microsoft/x`.
- Matching is **case-insensitive**, like the Hub, so `Meta-Llama/…` can't slip past a `meta-llama/*` rule.
- Optional `models/`, `datasets/`, `spaces/` or `kernels/` prefixes limit a rule to one repo type. A rule without a prefix applies to all types.
- **Deny wins.** An empty allow list means "everything not denied".
- Rules apply to file downloads (`resolve`) **and** every repo-scoped `/api` call, before any cache lookup, so a denied repo isn't served even if it's already cached. Malformed repo ids (encoded slashes, `..`, `--`) are rejected outright, and any URL shape the mirror doesn't know returns 404.
- Denials return `403` with `X-Error-Code: RepoNotAllowed`, are logged with the rule that matched, and are counted in `hfmirror_access_denied_total`.

The mirror is also **read-only**: uploads, commits, repo creation and settings changes are refused with `405`. Your `HF_TOKEN` is only used for reading repos that pass the rules, never for account endpoints like `whoami`.

> **Host names:** to stop web pages from reaching the mirror through DNS rebinding, it only answers requests addressed to an IP address, `localhost`, a single-label name (`http://mirror:8080`) or a private-use domain (`.lan`, `.local`, `.home`, `.internal`, `.home.arpa`, `.localdomain`). If your clients use a real DNS name (`hf.example.com`, a Tailscale `*.ts.net` name…), add it with `HF_MIRROR_ALLOWED_HOSTS` (which, like other env vars, replaces `allowed_hosts` from the config file); other names get `421 HostNotAllowed`.

> **Note:** the mirror is meant for a trusted home or lab network. Anything it has cached, including gated models fetched with your `HF_TOKEN`, is served to anyone who can reach it. Don't expose it to the internet.

### Hugging Face kernels

Kernel repos (the [`kernels`](https://github.com/huggingface/kernels) library, `get_kernel("kernels-community/activation", version=1)`) work through the mirror like models: point the machine at it with `HF_ENDPOINT` and the version branches, build variant listings and files all come from the mirror, cached once for every machine. Use the `kernels/` prefix in access rules and `type = "kernel"` in projects and prefetch.

Kernels are **compiled native code** (`.so` files) that run inside your Python process, so treat them like executables. By default, `kernels` only loads repos whose publisher the Hub marks as trusted (`trustedKernelPublisher`, checked through the mirror), unless the caller passes `trust_remote_code`. The mirror adds no check of its own on top. To limit kernels on the mirror too, deny the publishers you don't want (`deny = ["kernels/*"]` blocks all of them), or use an allow list that names the kernel publishers you trust:

```toml
[access]
allow = ["Qwen/*", "kernels/kernels-community/*"]
```

To keep one build variant ready offline, pin it in a project, for example `{ repo = "kernels-community/activation", type = "kernel", revision = "v1", include = ["build/torch29-cxx11-cu128-x86_64-linux/*"] }`.

## Prefetch, admin API and MCP

Set an admin token (`HF_MIRROR_ADMIN_TOKEN`, at least 16 characters) to enable a small management API and an [MCP](https://modelcontextprotocol.io) endpoint. Both are off when it isn't set, and every call needs `Authorization: Bearer <token>`.

```bash
# Download a model into the mirror ahead of time (e.g. overnight), only the files you want
curl -H "Authorization: Bearer $TOKEN" -X POST http://mirror.lan:8080/_mirror/prefetch \
     -d '{"repo": "Qwen/Qwen3-32B", "include": ["*.safetensors", "*.json"]}' -H 'content-type: application/json'
curl -H "Authorization: Bearer $TOKEN" http://mirror.lan:8080/_mirror/jobs            # progress
curl -H "Authorization: Bearer $TOKEN" "http://mirror.lan:8080/_mirror/repo?repo=Qwen/Qwen3-32B"   # what's cached
curl -H "Authorization: Bearer $TOKEN" http://mirror.lan:8080/_mirror/cached          # everything cached
curl -H "Authorization: Bearer $TOKEN" http://mirror.lan:8080/_mirror/stats           # disk + counters
curl -H "Authorization: Bearer $TOKEN" http://mirror.lan:8080/_mirror/usage           # free space, size per model
```

The same operations are available as MCP tools at `POST /mcp` (streamable HTTP): `list_cached`, `is_cached`, `prefetch`, `download_status`, `cache_stats`, `disk_usage`, `search_hub`, and `list_projects`, `set_project`, `sync_project` for replication projects (below). For example, in Claude Code:

```bash
claude mcp add --transport http hf-mirror http://mirror.lan:8080/mcp --header "Authorization: Bearer $TOKEN"
```

Then ask things like "is Qwen3-32B in the mirror?" or "prefetch the Q4_K_M GGUF of Llama 3.1 8B tonight". The MCP surface can't read model files, delete anything, change access rules or write to the Hub, and prefetch and search both respect the allow/deny lists.

## Replication projects

A project is a named set of repos you always want in the mirror, for example the models your GPU box serves. Each repo has a revision (default `main`) and optional include patterns. A project can have:

- a **quota**: before downloading anything, the sync lists every repo and skips (as `over_quota`) the ones that would push the project past it;
- a **schedule**: a daily window in the server's local time (`"01:00-06:00"`). The sync starts when the window opens and starts no new file after it closes; a file in flight finishes, and the next window picks up the rest (`"03:00"` alone means start at 3 AM and run to the end);
- a **bandwidth limit** (`"20MB/s"`) for its downloads. A sync also uses at most half of `max_concurrent_downloads`, so clients are never starved.

Synced files are **pinned**: the cache size limit / eviction will never remove them. When `main` moves, a sync that fetches the new revision completely replaces the pins; until then the old files stay pinned.

Define projects in the config file (`[[projects]]`, see [config.example.toml](config.example.toml)) or at runtime:

```bash
curl -H "Authorization: Bearer $TOKEN" -X PUT http://mirror.lan:8080/_mirror/projects/llms \
     -H 'content-type: application/json' -d '{
       "quota": "500GB", "schedule": "01:00-06:00", "bandwidth_limit": "20MB/s",
       "repos": [{"repo": "Qwen/Qwen3-32B", "include": ["*.safetensors", "*.json"]},
                 {"repo": "HuggingFaceFW/fineweb-edu", "type": "dataset", "include": ["sample/10BT/*"]}]}'
curl -H "Authorization: Bearer $TOKEN" -X POST http://mirror.lan:8080/_mirror/projects/llms/sync   # sync now
curl -H "Authorization: Bearer $TOKEN" http://mirror.lan:8080/_mirror/projects                     # status, pinned bytes
curl -H "Authorization: Bearer $TOKEN" -X DELETE http://mirror.lan:8080/_mirror/projects/llms      # unpin (files stay cached)
```

Set `TZ` (e.g. `TZ=Europe/Paris`) so schedules follow your local time; the Docker image ships the time zone data.

With `project_storage = "directories"` or `"datasets"`, each project's pinned files live in a store of their own, `stores/<project>/`. On ZFS, `hf-mirror zfs sync` (run on the host, never in the container) makes each store a dataset with the project's quota as `refquota`, `recordsize=1M` and compression off, and snapshots it after each sync. See [docs/zfs.md](docs/zfs.md#per-project-datasets).

## Cache size limit

Set `HF_MIRROR_MAX_CACHE_SIZE=2TB` (or `max_cache_size` in the config file) and the mirror keeps the cache (full files in `blobs/` and the XET chunk cache) under it. Once a minute, if the cache is over the limit, it deletes the least recently used files until it is back under 90% of the limit. It never deletes:

- files pinned by a replication project (including what a running sync just fetched);
- files used in the last 10 minutes, downloads in progress, and their partial files.

An evicted file is simply downloaded again the next time someone asks for it. If pinned files alone exceed the limit, the mirror logs a warning and `GET /_mirror/stats` shows it; `POST /_mirror/evict` runs a pass immediately and reports what it freed.

## Documentation

- [docs/architecture.md](docs/architecture.md): cache layout, request flow, XET handling, integrity checks, multi-node design.
- [docs/deployment.md](docs/deployment.md): single ZFS host, client setup, offline use, HA with a VIP and shared storage, monitoring.
- [docs/zfs.md](docs/zfs.md): ZFS dataset properties, a named Docker volume on a dataset, Kubernetes with OpenEBS ZFS LocalPV, and one dataset per replication project (ZFS quotas and snapshots, `hf-mirror zfs`).

## How it works

The diagram at the top shows the whole path. A file that is already in `blobs/` is served from disk. On a miss, one node takes the `.lock`, downloads once from Hugging Face (or the XET bridge), checks the checksum and renames the file into `blobs/`. A repo blocked by the deny or allow list gets a 403 before anything is fetched.

The second machine that asks for a model gets it from disk at LAN speed. Only a miss uses your internet link, and only once.

Storage layout:

```
cache_dir/
  blobs/<sha256|sha1>      file contents, verified
  blobs/<…>.part / .lock   in-progress download + owner lease
  meta/refs/…              branch -> commit
  meta/files/…             (commit, path) -> etag, size
  meta/api/…               cached /api JSON
  xet/xorbs/…              XET chunk ranges (with xet = true)
  xet/recon/…, xet/bind/…  XET file layouts, which repo holds which file
```

1. `HEAD /{repo}/resolve/{rev}/{file}`: the mirror asks the Hub (or its cache, for pinned commits and when offline) for the commit, etag and size. It answers with the headers `huggingface_hub` expects and drops the XET ones.
2. `GET` on the same URL: the file is served from `blobs/` if present. Otherwise one node takes the `.lock`, downloads into `.part`, verifies the checksum and atomically renames it into place. Meanwhile every requester, on any node, streams from the `.part` file. The final bytes are only released once verification has passed.
3. `/api/*` is proxied. Successful JSON `GET`s are saved and reused when the Hub is down. That cache is bounded: entries older than 30 days, then the oldest past 1 GiB, are pruned.
4. With `xet = true`, the HEAD also carries `X-Xet-Hash` and a token route on the mirror. `hf_xet` then asks the mirror for the file's reconstruction (its list of chunk ranges) and fetches each range from the mirror, which downloads it from the Hub once. See [XET chunk cache](docs/architecture.md#xet-chunk-cache).

Branch names such as `main` are re-checked upstream at most every `revision_ttl_secs`. Pinned commit hashes never need upstream once cached.

### Running several nodes

Each node is stateless. Mount the same `cache_dir` on all of them (NFS, CephFS, …) and put them behind a VIP or load balancer. Downloads are coordinated with lock files whose lease is refreshed every 5 s. If a node dies, its lock goes stale after 30 s and another node resumes from the partial file. The filesystem needs atomic `rename` and `O_EXCL` create, which NFSv3+ and any local filesystem provide.

## Endpoints

| Path | |
|---|---|
| `HEAD/GET /{org}/{repo}/resolve/{rev}/{path}` | Files (also `/datasets/…`, `/spaces/…`, `/kernels/…`), with `Range` support |
| `/api/*` | Hub API passthrough with JSON response cache |
| `GET /api/{type}s/{repo}/xet-read-token/{rev}` | XET token for `hf_xet`, pointing it at the mirror (with `xet = true`) |
| `GET /_xet/v{1,2}/reconstructions/{hash}`, `GET /_xet/fetch/…` | The mirror's XET CAS endpoints (with `xet = true`) |
| `GET /health` | Liveness |
| `GET /metrics` | Prometheus metrics: hits/misses, bytes served and fetched, cache size, upstream errors and latency, in-flight downloads ([details](docs/deployment.md#6-monitoring)). On `metrics_listen` instead when it is set |
| `/_mirror/*` | Admin API (prefetch, catalog, stats, search), needs the admin token |
| `POST /mcp` | MCP endpoint, needs the admin token |

## Development

Needs Rust 1.88 or newer.

```bash
cargo test     # unit + end-to-end tests against a fake Hub (no network needed)
cargo clippy --all-targets -- -D warnings
cargo audit    # RustSec advisories (CI runs it on pull requests, pushes to master and daily)
```

Changes per release are in [CHANGELOG.md](CHANGELOG.md).

## License

GPL-3.0, see [LICENSE](LICENSE).
