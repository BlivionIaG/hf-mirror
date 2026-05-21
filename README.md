# HF-Mirror

A simple, efficient Hugging Face mirror with whitelist/blacklist support.

## Quick Start

```bash
# Create config
cp config.example.toml config.toml

# Edit config.toml to set your whitelist/blacklist

# Run with Docker
docker compose up -d

# Or run directly
cargo run -- serve --config config.toml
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

## Docker

The cache directory is mounted as a volume at `/var/lib/hf-mirror`.

```bash
# Start
docker compose up -d

# View logs
docker compose logs -f

# Stop
docker compose down
```

Cache files are stored in `./hf-cache/` on the host.

## API

- `GET /_hf/download?repo=org/name&file=file.bin` - Download file
- `GET /_hf/files?repo=org/name` - List cached files
- `GET /{*path}` - Proxy to Hugging Face Hub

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