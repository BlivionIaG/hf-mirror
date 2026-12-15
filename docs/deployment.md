# Deployment

## 1. Single Docker host (ZFS)

Create a dataset for the cache. Model weights are already compressed, so ZFS compression gains little; large records help sequential reads.

```bash
zfs create -o recordsize=1M -o compression=lz4 -o atime=off tank/hf-mirror
chown 10001:10001 /tank/hf-mirror    # the container runs as uid 10001
```

To use the dataset as a named Docker volume instead of a host path, or to run on Kubernetes with OpenEBS ZFS LocalPV, see [zfs.md](zfs.md).

Run it with the prebuilt image from GitHub Container Registry:

```bash
git clone https://github.com/BlivionIaG/hf-mirror && cd hf-mirror
HF_MIRROR_DATA=/tank/hf-mirror docker compose -f docker/docker-compose.yml up -d
curl http://localhost:8080/health
```

### The image

`ghcr.io/blivioniag/hf-mirror` is built by GitHub Actions ([`.github/workflows/docker.yml`](../.github/workflows/docker.yml)) for `linux/amd64` and `linux/arm64`:

- A statically linked (musl) binary on `gcr.io/distroless/static-debian13`: CA certificates and tzdata, no shell, no package manager. About 5 MB compressed.
- Runs as uid/gid `10001`, so the cache directory must be writable by that uid.
- Tags: `latest` and `master` follow the default branch, `sha-<commit>` for every build, and a `vX.Y.Z` git tag publishes `X.Y.Z` and `X.Y`. Pin a version or sha tag for reproducible deploys.
- No `HEALTHCHECK` (there is no shell or curl in the image). Probe `GET /health` from your orchestrator or load balancer instead.

The package's visibility is set separately from the repository's. If it is private, run `docker login ghcr.io` with a token that has `read:packages` first.

To build it yourself, for one or both architectures (no QEMU needed, the builder cross-compiles):

```bash
docker build -t hf-mirror .
docker buildx build --platform linux/amd64,linux/arm64 -t registry.lan/hf-mirror --push .
```

For gated models (Llama, Gemma, …), accept the license on huggingface.co and set `HF_TOKEN` in the compose file. Clients then don't need their own token.

Without Docker:

```bash
cargo build --release
./target/release/hf-mirror --cache-dir /tank/hf-mirror --listen 0.0.0.0:8080
```

A systemd unit is straightforward: `ExecStart=/usr/local/bin/hf-mirror --cache-dir /tank/hf-mirror`, `Environment=HF_TOKEN=…`, `Restart=always`.

### Stopping and timeouts

- On `SIGTERM` (`docker stop`, systemd) or Ctrl-C the mirror stops accepting connections and gives in-flight requests up to 8 s to finish, inside Docker's default 10 s. A download cut short is resumed from its partial file by the next request, on any node.
- Over HTTP/1, clients must send their request headers within 30 s, which is also how long an idle kept-alive connection stays open. HTTP/2 connections are kept in check with keep-alive pings instead. Responses themselves have no time limit, so slow downloads of large files are fine.

## 2. Clients

Set this once per machine, for example in `~/.bashrc`, `/etc/environment` or the container env:

```bash
export HF_ENDPOINT=http://mirror.lan:8080
```

That covers `hf` / `huggingface-cli`, `huggingface_hub`, `transformers`, `diffusers`, `datasets`, `sentence-transformers`, vLLM, TGI, and anything else built on `huggingface_hub`. Nothing else needs to change. `hf_xet` can stay installed: by default (`xet = true`) it fetches deduplicated chunks from the mirror (see below), or with `xet = false` it falls back to plain HTTP whole files.

Each client still keeps its own `~/.cache/huggingface`. To avoid duplicating weights on the client too, point several tools at the same `HF_HOME`.

Check that a client really goes through the mirror:

```bash
HF_ENDPOINT=http://mirror.lan:8080 hf download hf-internal-testing/tiny-random-gpt2
curl -s http://mirror.lan:8080/metrics | grep hfmirror_
```

### Chunk-level XET cache

`xet = true` (`HF_MIRROR_XET=true`, enabled by default) turns on the [XET chunk cache](architecture.md#xet-chunk-cache). Clients with `hf_xet` (installed by default with recent `huggingface_hub`) then download XET files chunk by chunk from the mirror, and anything sharing chunks with what is already cached, such as the next revision of a model or a fine-tune of it, only costs the chunks that differ. Clients without `hf_xet` keep getting whole files; set `xet = false` (or `HF_MIRROR_XET=false` / `--no-xet`) to disable chunk caching and serve all clients whole files over plain HTTP.

- The URLs given to `hf_xet` are built from the `Host` the client used, over `http://`. Behind a TLS reverse proxy, set `public_url = "https://hf.example.com"`.
- Nodes sharing `cache_dir` share the key in `xet/secret`, so a token issued by one node works on the others. Keep that file private: it seals the upstream XET tokens handed out to clients.
- The two caches are separate: a file fetched whole over HTTP isn't reused for `hf_xet` clients, and the other way round.
- Watch `hfmirror_xet_*` in `/metrics`. `hfmirror_xet_verify_failures_total` should stay at 0.

## 3. Offline / air-gapped use

- When upstream is down, everything already cached keeps working automatically. That covers pinned commits, branches as last resolved, API metadata, and XET files whose chunks are cached.
- `--offline` (or `HF_MIRROR_OFFLINE=1`) never contacts upstream, which is useful for a mirror that was filled elsewhere. Copying `cache_dir` between machines is a supported way to seed one.

## 4. Two front nodes + VIP + shared storage (HA)

```
             clients (HF_ENDPOINT=http://10.0.0.10:8080)
                         │
                 VIP 10.0.0.10 (keepalived / VRRP)
                 ┌───────┴────────┐
           node-a:8080       node-b:8080     ← identical hf-mirror, no state
                 └───────┬────────┘
              NFS export /tank/hf-mirror      ← ZFS on the storage box
```

1. Export the dataset over NFS (v4 recommended):
   `zfs set sharenfs="rw=@10.0.0.0/24,no_root_squash" tank/hf-mirror`
2. On each front node, mount it at the same path and run the same container with `HF_MIRROR_DATA=/mnt/hf-mirror`.
3. Put keepalived on both nodes for the VIP, with a health check on `GET /health`. An active/active load balancer (HAProxy, Traefik) works too; requests can land on any node.

Nodes coordinate downloads through lock files in the shared directory (see [architecture.md](architecture.md#multi-node--ha)): each file is still downloaded from Hugging Face once. If a node dies mid-download, the other takes over after 30 s and resumes from the partial file.

Notes:
- Keep node clocks in sync (chrony/NTP). Lock staleness compares mtimes with the local clock.
- Avoid NFS client attribute caching that is too aggressive (`actimeo` over a few seconds), or followers notice new data and lock changes late.

## 5. Prefetch and MCP

Generate a token and enable the admin features:

```bash
openssl rand -hex 24      # put it in HF_MIRROR_ADMIN_TOKEN
```

- Warm the cache before you need it, for example from cron at night:
  `curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' -d '{"repo":"Qwen/Qwen3-32B"}' http://mirror.lan:8080/_mirror/prefetch`
- Add it to an agent as an MCP server (Claude Code: `claude mcp add --transport http hf-mirror http://mirror.lan:8080/mcp --header "Authorization: Bearer $TOKEN"`), then ask what's cached or to prefetch a model.
- For repos that must always be there, define a replication project instead of a cron job: it syncs in a nightly window with a bandwidth cap, enforces a quota and pins the files (see the README). Set `TZ` on the container so the window is in your local time.
- Treat the admin token like a password: anyone holding it can make the mirror download (allowed) repos and spend your bandwidth.

## 6. Monitoring

`GET /metrics` exposes Prometheus metrics (text format 0.0.4). Counters are per process: they restart from 0 when the mirror restarts, and with several nodes each node reports its own (sum them in queries).

| Metric | Type | Meaning |
|---|---|---|
| `hfmirror_cache_hits_total` | counter | File requests served from a complete blob |
| `hfmirror_cache_misses_total` | counter | File requests that needed (or joined) a download |
| `hfmirror_served_bytes_total{source="cache"\|"upstream"}` | counter | Bytes actually sent to clients (files and XET ranges): from a complete cached object, or streamed while it downloads |
| `hfmirror_upstream_bytes_total` | counter | Bytes pulled from Hugging Face, files and XET ranges (your cap) |
| `hfmirror_downloads_completed_total` / `_failed_total` | counter | Upstream downloads verified and stored / given up |
| `hfmirror_upstream_errors_total{kind=...}` | counter | Failed upstream requests: `connect`, `timeout`, `request` (other failures before a response), `body` (download cut off), `status_4xx`, `status_5xx`, `verify` (checksum or XET chunk check failed). 4xx includes ordinary not-found answers for optional files |
| `hfmirror_upstream_request_duration_seconds` | histogram | Upstream time to response headers (metadata, API, downloads, XET); buckets 0.05 s to 30 s |
| `hfmirror_downloads_in_flight` | gauge | File downloads from upstream running on this node |
| `hfmirror_xet_range_fetches_in_flight` | gauge | XET xorb range downloads running on this node |
| `hfmirror_cache_blobs` / `hfmirror_cache_blob_bytes` | gauge | Complete files in the shared cache (`blobs/`, what eviction and `max_cache_size` cover) and their size |
| `hfmirror_project_store_blobs` / `hfmirror_project_store_bytes` | gauge | Files in replication project stores (`project_storage = directories` or `datasets`), outside eviction; a file in two stores counts twice |
| `hfmirror_cache_xet_ranges` / `hfmirror_cache_xet_bytes` | gauge | Cached XET ranges and their size (with their indexes) |
| `hfmirror_max_cache_size_bytes` | gauge | `max_cache_size`, only when set |
| `hfmirror_offline_fallbacks_total` | counter | Answers served from cache because upstream was down |
| `hfmirror_access_denied_total` | counter | Requests blocked by allow/deny lists |
| `hfmirror_evicted_blobs_total` / `_bytes_total` | counter | Files and XET chunk ranges, and bytes, removed by eviction (to stay under `max_cache_size`, or idle past `max_idle`) |
| `hfmirror_xet_reconstructions_total` | counter | XET file reconstructions served to `hf_xet` clients |
| `hfmirror_xet_range_hits_total` / `_misses_total` | counter | XET chunk ranges served from cache / fetched upstream |
| `hfmirror_xet_files_verified_total` / `hfmirror_xet_verify_failures_total` | counter | Whole files checked against their XET hash / that failed (should stay 0) |
| `hfmirror_build_info{version="..."}` | gauge | Always 1 |
| `hfmirror_process_start_time_seconds` | gauge | Process start, Unix time |

The cache size gauges read the disk, so they are not recomputed on every scrape: at most once a minute, and on the next scrape after an eviction pass. Partial downloads are not included. `GET /_mirror/usage` has the exact, per-repo picture.

**Separate metrics port.** By default `/metrics` is on the mirror port, so anyone who can download through the mirror can read it. Set `metrics_listen = "0.0.0.0:9101"` (`HF_MIRROR_METRICS_LISTEN`, `--metrics-listen`) to serve `/metrics` and `/health` on their own port and drop `/metrics` from the main one. That listener has no `Host` check (Prometheus scrapes by `IP:port`, and it only serves read-only numbers), so publish it only to your monitoring network: in Docker, don't map it on the host, or bind it to an internal address (`"10.0.0.2:9101:9101"`).

Scrape config:

```yaml
scrape_configs:
  - job_name: hf-mirror
    scrape_interval: 30s
    static_configs:
      - targets: ["mirror.lan:9101"]   # or mirror.lan:8080 without metrics_listen
```

In Kubernetes, uncomment the `metrics` port and the `prometheus.io/*` annotations in `deploy/k8s/deployment.yaml` (for annotation-based discovery), or point a `PodMonitor` at the `metrics` port.

Useful queries:

```promql
# Cache hit ratio (whole files), last hour
sum(rate(hfmirror_cache_hits_total[1h]))
  / (sum(rate(hfmirror_cache_hits_total[1h])) + sum(rate(hfmirror_cache_misses_total[1h])))

# Bandwidth saved: share of bytes served that didn't come from upstream
sum(rate(hfmirror_served_bytes_total{source="cache"}[1h]))
  / sum(rate(hfmirror_served_bytes_total[1h]))

# Upstream p95 time to headers
histogram_quantile(0.95, sum by (le) (rate(hfmirror_upstream_request_duration_seconds_bucket[5m])))

# Upstream failures per second (ignoring 4xx, mostly normal not-found answers)
sum by (kind) (rate(hfmirror_upstream_errors_total{kind!="status_4xx"}[5m]))

# Cache fill against the limit (project stores are outside it)
(hfmirror_cache_blob_bytes + hfmirror_cache_xet_bytes) / hfmirror_max_cache_size_bytes
```

Alert ideas: `hfmirror_xet_verify_failures_total` or `hfmirror_upstream_errors_total{kind="verify"}` increasing, a high `status_5xx`/`connect`/`timeout` rate (Hugging Face unreachable, clients served from cache only), cache fill above 1 (pinned data alone exceeds the limit).

Logs go to stdout. Use `RUST_LOG=hf_mirror=debug` for per-request detail. `RUST_LOG` takes a level or comma-separated `target=level` pairs (`hf_mirror=debug,reqwest=info`); an invalid value falls back to `hf_mirror=info`.

## 7. Disk usage

Set a size limit and the mirror evicts the least recently used files past it:

```bash
HF_MIRROR_MAX_CACHE_SIZE=2TB
```

`GET /_mirror/usage` (or the `disk_usage` MCP tool) shows the free space on the cache filesystem, how much room is left before the limit, and how much each model takes, largest first, with what is pinned and what could be evicted.

Leave some room under the ZFS quota or disk size, because a limit is enforced once a minute and only down to 90% of it. While the cache is well under the limit, the mirror skips the full scan and only counts what it writes, rescanning at least every 10 minutes. Models you always want are best kept in a replication project: they are pinned and never evicted. `GET /_mirror/stats` shows the limit and how much is pinned, and `POST /_mirror/evict` runs a pass now.

Without a limit, watch `du -sh cache_dir/blobs` or set a ZFS quota. You can also delete blobs by hand: a deleted file is simply downloaded again the next time someone asks for it.
