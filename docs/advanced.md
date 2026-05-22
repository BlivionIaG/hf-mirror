# Advanced Deployment Options

This document covers advanced deployment scenarios for hf-mirror.

## Table of Contents

- [Distributed Cache with JuiceFS](#distributed-cache-with-juicefs)
- [S3 Backend for Persistence](#s3-backend-for-persistence)
- [Passthrough Mode](#passthrough-mode)
- [Kubernetes Deployment](#kubernetes-deployment-todo)
- [Testing](#testing)

## Distributed Cache with JuiceFS

For production multi-node deployments, use JuiceFS to provide a shared POSIX filesystem backed by S3-compatible storage.

### Why JuiceFS?

- **Shared cache**: All hf-mirror instances access the same cache directory
- **No code changes**: hf-mirror sees a normal local filesystem at `/var/lib/hf-mirror`
- **Fast**: Hot data cached on local SSD via JuiceFS client cache
- **Persistent**: Data stored in S3, metadata in Valkey/Redis
- **Flexible**: Works with any S3-compatible storage (Garage, MinIO, Ceph, AWS S3, etc.)

### Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  hf-mirror  │     │  hf-mirror  │     │  hf-mirror  │
│   (node 1)  │     │   (node 2)  │     │   (node N)  │
└──────┬──────┘     └──────┬──────┘     └──────┬──────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌──────▼──────┐
                    │   JuiceFS   │
                    │   (mount)   │
                    └──────┬──────┘
                           │
              ┌────────────┴────────────┐
              │                         │
        ┌─────▼──────┐           ┌──────▼──────┐
        │  Valkey/   │           │  Garage/    │
        │   Redis    │           │   MinIO/    │
        │ (Metadata) │           │    S3       │
        └────────────┘           │  (Storage)  │
                                 └─────────────┘
```

### Docker Swarm Deployment

See `docker/docker-compose.swarm.yml` for a complete example using Garage:

```bash
# Initialize swarm
docker swarm init

# Create overlay network
docker network create --driver overlay --attachable hf-mirror-net

# Create HAProxy config as Docker config
docker config create haproxy_cfg docker/haproxy-juicefs.cfg

# Build and publish/load the hf-mirror image for every Swarm node
docker build -t hf-mirror:latest .

# Label nodes for JuiceFS placement
docker node update --label-add juicefs=true $(docker info -f '{{.Swarm.NodeID}}')

# Deploy stack
docker stack deploy -c docker/docker-compose.swarm.yml hf-mirror
```

**Services:**
- **garage**: S3-compatible object storage (lightweight, single binary)
- **valkey**: High-performance metadata engine (Redis-compatible)
- **juicefs**: JuiceFS mount service
- **hf-mirror**: Multiple instances sharing the JuiceFS mount
- **haproxy**: Load balancer in front of hf-mirror instances

### Manual Setup

If you prefer to set up JuiceFS manually:

```bash
# 1. Install JuiceFS client
wget https://github.com/juicedata/juicefs/releases/download/v1.2.0/juicefs-1.2.0-linux-amd64.tar.gz
tar -xzf juicefs-1.2.0-linux-amd64.tar.gz
sudo install juicefs /usr/local/bin

# 2. Format a new filesystem (one-time setup)
juicefs format \
  --storage s3 \
  --bucket http://localhost:3900/hf-mirror \
  --access-key your-key \
  --secret-key your-secret \
  redis://localhost:6379/1 \
  hf-mirror-cache

# 3. Mount on each node
juicefs mount \
  --cache-dir /var/jfsCache \
  --cache-size 102400 \
  redis://localhost:6379/1 \
  /var/lib/hf-mirror

# 4. Run hf-mirror (cache_dir should be /var/lib/hf-mirror)
hf-mirror serve --config config.toml
```

### Metadata Engine

JuiceFS supports: SQLite, BadgerDB, Valkey, Redis, PostgreSQL, MySQL, MariaDB, etcd, TiKV. Use a distributed engine (Valkey, Redis Cluster, PostgreSQL, etcd, TiKV) if you need multi-node access or high availability.

### Object Storage

Any S3-compatible storage works (Garage, MinIO, Ceph, AWS S3, Wasabi, Backblaze B2, etc.).

### Performance Tuning

JuiceFS mount options for ML workloads:

```bash
juicefs mount \
  --cache-dir /var/jfsCache \
  --cache-size 102400 \              # 100GB local cache
  --free-space-ratio 0.1 \           # Keep 10% disk free
  --writeback \                      # Async writes to S3
  --prefetch 3 \                     # Prefetch 3 blocks ahead
  --block-size 16384 \               # 16MB blocks for large files
  redis://localhost:6379/1 \
  /var/lib/hf-mirror
```

### Migration from Local Cache

To migrate existing local cache to JuiceFS:

```bash
# 1. Stop hf-mirror
# 2. Mount JuiceFS at /var/lib/hf-mirror
# 3. Copy existing cache
rsync -av /old/hf-cache/ /var/lib/hf-mirror/
# 4. Start hf-mirror
```

## S3 Backend for Persistence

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

## Kubernetes Deployment (TODO)

> **Status: TODO** - Example Kubernetes deployment to be added.

## Testing

### Docker Swarm (Planned)

For multi-node testing on a single device:

```bash
# Initialize swarm
docker swarm init

# Deploy stack
docker stack deploy -c docker/docker-compose.swarm.yml hf-mirror

# Test cross-node cache sharing
```

**What we need to test:**
1. **Concurrent downloads**: Multiple nodes downloading same model simultaneously
2. **File locking**: Verify hf-hub's flock() works correctly over JuiceFS
3. **Cache consistency**: File written on node 1 is immediately readable on node 2
4. **Symlink resolution**: `snapshots/` → `../../blobs/` works across nodes
5. **Performance**: Compare local SSD vs JuiceFS cache hit latency
6. **Node failure**: Kill a node, verify cache still accessible on remaining nodes

### Kubernetes (TODO)

Example deployment to be added.
