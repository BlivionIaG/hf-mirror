# HF-Mirror

A simple, efficient Hugging Face mirror with whitelist/blacklist support.

## Quick Start

```bash
# Create config
cp config.example.toml config.toml

# Edit config.toml to set your whitelist/blacklist

# Run with Docker
docker compose -f docker/docker-compose.yml up -d

# Or run directly
cargo run -- serve --config config.toml

# Run in passthrough mode (no local caching)
cargo run -- serve --config config.toml --passthrough
```

## Configuration

Create `config.toml`:

```toml
listen = "0.0.0.0:8080"
cache_dir = "/var/lib/hf-mirror"
upstream = "https://huggingface.co"

[access]
# Only allow these organizations (empty = allow all)
whitelist = [
    "meta-llama/*",
    "microsoft/*",
    "google/*",
]

# Always block these patterns
blacklist = [
    "*/private-*",
    "banned-org/*",
]
```

### Pattern Matching

- `*` wildcard matches any characters (converted to `.*` regex)
- Patterns are anchored: `microsoft/*` matches `microsoft/phi-4` but not `not-microsoft/phi-4`
- Blacklist is checked first, then whitelist
- Empty whitelist = allow all repos

## Docker

The cache directory is mounted as a volume at `/var/lib/hf-mirror`.

```bash
# Start
docker compose -f docker/docker-compose.yml up -d

# View logs
docker compose -f docker/docker-compose.yml logs -f

# Stop
docker compose -f docker/docker-compose.yml down
```

Cache files are stored in `./hf-cache/` on the host.

## API

### Health & Readiness

Health endpoints are always accessible regardless of whitelist/blacklist settings.

- `GET /` - Health check (returns `{"status": "ok", "service": "hf-mirror"}`)
- `GET /health` - Health check (same as `/`)
- `GET /ready` - Readiness probe
- `GET /live` - Liveness probe
- `GET /metrics` - Prometheus metrics (see [Metrics](#metrics))

### Download Endpoints

- `GET /_hf/download?repo=org/name&file=file.bin` - Download file
  - Optional: `&repo_type=model|dataset|space` (default: model)
  - Optional: `&revision=main` (default: main)
- `GET /_hf/files?repo=org/name` - List cached files
  - Optional: `&repo_type=model|dataset|space` (default: model)
  - Optional: `&revision=main` (default: main)
- `GET /_hf/catalog` - Global cache inventory: everything this node has cached (access-filtered)

### Proxy Endpoints

- `GET /{*path}` - Proxy to Hugging Face Hub
- `HEAD /{*path}` - Check cache without downloading (returns `Content-Length` if cached)

Supports Hugging Face Hub URL formats:
- Models: `/org/name/resolve/main/file.bin`
- Datasets: `/datasets/org/name/resolve/main/file.bin`
- Spaces: `/spaces/org/name/resolve/main/file.bin`

### Range Requests

`GET` requests support HTTP range requests for partial content:

```bash
curl -H "Range: bytes=0-1023" http://localhost:8080/org/name/resolve/main/file.bin
```

Returns `206 Partial Content` with `Content-Range` header.

## Architecture

```
Client → hf-mirror → Local Cache (SSD)
                ↓
          Hugging Face Hub (on miss)
```

See [docs/architecture.md](docs/architecture.md) for the full architecture with
diagrams (components, module structure, request/swarm flows, deployment
topologies, and data layout). For horizontal scaling and distributed deployments,
see [docs/advanced.md](docs/advanced.md).

## Passthrough Mode

Run as a pure proxy without local caching. Useful for:
- Low-disk environments
- Temporary access without persistence
- Testing before enabling cache

```bash
# Set in config.toml (recommended)
passthrough = true

# Or use CLI flag to override config
cargo run -- serve --config config.toml --passthrough
```

In passthrough mode:
- Files are streamed directly from upstream to client
- No local disk usage for cache
- Access control still enforced
- Concurrent request limiting still applies

## P2P Swarm (optional)

Run the same binary as a master mirror *and* as a client on end nodes. A client
asks the master for a model; the master returns a chunk manifest and a peer list,
and the client pulls verified chunks in parallel from other clients (falling back
to the master seed). The master can also "regen from outside" by downloading from
Hugging Face on a miss and seeding the swarm.

```bash
# Master: set swarm.enabled = true in config.toml, then serve as usual
cargo run -- serve --config config.toml

# Client: fetch a file from the swarm into a local store
cargo run -- client get --master http://master:8080 \
  --repo hf-internal-testing/tiny-random-gpt2 --file config.json \
  --store ./hf-swarm --out ./config.json

# Peer daemon: serve + announce what this node holds
cargo run -- client daemon --listen 0.0.0.0:8091 \
  --advertise http://this-node:8091 --master http://master:8080 --store ./hf-swarm

# Ask the mirror what it already has cached
cargo run -- client catalog --master http://master:8080

# Search models (local cache matches first, blended with Hugging Face)
cargo run -- client search --master http://master:8080 --query llama

# Typeahead autocomplete for repo ids (ranked: exact, prefix, substring)
cargo run -- client autocomplete --master http://master:8080 --query lla

# Find/select quantizations of a model (GGUF levels, AWQ/GPTQ/EXL2)
cargo run -- client quants --master http://master:8080 --repo Qwen/Qwen2-0.5B-Instruct-GGUF
cargo run -- client quants --master http://master:8080 --repo org/Model-GGUF --format gguf --json

# Model Intelligence + Agentic scores (data: Artificial Analysis)
export ARTIFICIAL_ANALYSIS_API_KEY=...   # free key from artificialanalysis.ai
cargo run -- client scores --query llama          # ranked by intelligence
cargo run -- client scores --repo Qwen/Qwen2-0.5B-Instruct-GGUF   # match one repo
```

Scores are fetched from [Artificial Analysis](https://artificialanalysis.ai) (free
API, requires `ARTIFICIAL_ANALYSIS_API_KEY`); attribution is required when
displaying them.

Peers can hold and serve partial files, downloads are resumable and rarest-first,
and chunks are content-verified with BLAKE3 so a faulty/malicious peer cannot
corrupt the assembled file. See [docs/p2p-swarm.md](docs/p2p-swarm.md) for the design
and [docs/roadmap.md](docs/roadmap.md) for feature status and how each is verified.

## Advanced Deployment

For advanced deployment options including:
- Distributed cache with JuiceFS
- S3 backend for persistence
- Passthrough mode
- Kubernetes deployment

See [docs/advanced.md](docs/advanced.md).

## Metrics

`GET /metrics` exposes Prometheus-format counters (always accessible, like the
health endpoints):

- `hfmirror_cache_hits_total` / `hfmirror_cache_misses_total` - cache hit rate
- `hfmirror_access_denied_total` - access-control denials
- `hfmirror_swarm_manifests_total` - swarm manifests built/served
- `hfmirror_swarm_chunks_served_total` - chunks served by the master seed
- `hfmirror_swarm_announces_total` - peer announcements received

```bash
curl http://localhost:8080/metrics
```

## Module Structure

```
src/
├── main.rs      # CLI entry point
├── config.rs    # Configuration parsing
├── access.rs    # Access control (whitelist/blacklist)
├── download.rs  # Download streaming and cache operations
└── proxy.rs     # HTTP routing and middleware
```

## Testing

```bash
# Run all tests (unit + integration, offline)
cargo test

# Run with logging
RUST_LOG=debug cargo test

# Reproducible multi-instance (multi-process) swarm end-to-end test:
# launches a real master + two peer daemons on localhost and asserts
# multi-peer download, integrity, resume, catalog, and search.
scripts/swarm-e2e.sh
```

## License

MIT
