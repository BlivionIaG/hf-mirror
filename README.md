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

### Download Endpoints

- `GET /_hf/download?repo=org/name&file=file.bin` - Download file
  - Optional: `&repo_type=model|dataset|space` (default: model)
  - Optional: `&revision=main` (default: main)
- `GET /_hf/files?repo=org/name` - List cached files
  - Optional: `&repo_type=model|dataset|space` (default: model)
  - Optional: `&revision=main` (default: main)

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

For horizontal scaling, run multiple instances behind HAProxy:

```
                       ┌─→ hf-mirror-1 → Local Cache
Client → HAProxy ──────┼─→ hf-mirror-2 → Local Cache
                       └─→ hf-mirror-N → Local Cache
```

Each instance has independent local cache on fast SSD. Cache is bind-mounted to host directory for persistence.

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

## Advanced: S3 Backend (Optional)

For cross-instance cache sharing or persistence across node failures:

```
Client → hf-mirror → Local Cache (hot)
                ↓
          S3 Bucket (cold/persistent)
                ↓
          Hugging Face Hub (on miss)
```

Sync local cache to S3 periodically:

```bash
# Backup to S3
aws s3 sync /var/lib/hf-mirror s3://my-hf-cache/

# Restore from S3
aws s3 sync s3://my-hf-cache/ /var/lib/hf-mirror
```

## Metrics (TODO)

Planned metrics endpoints:
- `GET /metrics` - Prometheus metrics
- Cache hit/miss rates
- Download throughput
- Access control denials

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
# Run all tests
cargo test

# Run with logging
RUST_LOG=debug cargo test
```

## License

MIT
