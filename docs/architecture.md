# Architecture

HF-Mirror is a single Rust binary that runs in two roles:

- Master mirror (`hf-mirror serve`): a transparent proxy + cache for the Hugging
  Face Hub, with access control, a Prometheus metrics endpoint, and an optional
  P2P swarm tracker + seed.
- Client (`hf-mirror client ...`): fetches files from the swarm as verified
  chunks, runs a peer daemon that re-serves what it holds, and inspects a mirror
  (catalog / search / autocomplete).

For the P2P design specifically see [p2p-swarm.md](p2p-swarm.md); for deployment
recipes see [advanced.md](advanced.md); for feature status and how each is
verified see [roadmap.md](roadmap.md).

## System overview

```mermaid
flowchart LR
    HubClient["hf_hub client / curl"]
    MirrorClient["hf-mirror client (downloader + peer daemon)"]

    subgraph master [Master mirror: hf-mirror serve]
        direction TB
        Router["axum router"]
        ACL["access control middleware"]
        Health["health + /metrics"]
        HfApi["/_hf/download, /_hf/files, /_hf/catalog"]
        Swarm["/_swarm/* tracker + seed"]
        Proxy["catch-all proxy /{*path}"]
        Cache[("local cache (hf-hub layout)")]
        Router --> ACL
        ACL --> Health
        ACL --> HfApi
        ACL --> Swarm
        ACL --> Proxy
        HfApi --> Cache
        Swarm --> Cache
        Proxy --> Cache
    end

    Upstream["Hugging Face Hub"]
    Peers["Peer nodes (hf-mirror client daemon)"]

    HubClient -->|"HTTP"| Router
    MirrorClient -->|"manifest / peers"| Swarm
    MirrorClient -->|"chunks (verified)"| Peers
    MirrorClient -->|"chunks (fallback)"| Swarm
    Peers -->|"announce have-set"| Swarm
    Cache -->|"on miss / regen"| Upstream
```

The master is on the data path for classic proxy/cache requests; in the swarm,
it is primarily a tracker and a fallback seed while peers exchange chunks
directly.

## Module structure

```mermaid
flowchart TD
    main["main.rs (CLI: serve / client)"]
    proxy["proxy.rs (router, ACL middleware, path parsing)"]
    download["download.rs (ProxyState, cache, range/HEAD, dedup)"]
    access["access.rs (whitelist/blacklist regex)"]
    config["config.rs (Config, AccessConfig, SwarmConfig)"]
    swarm["swarm.rs (Tracker, manifest/announce/peers/chunk, catalog handler)"]
    chunk["chunk.rs (chunking, BLAKE3 manifest, verify)"]
    catalog["catalog.rs (scan cache inventory)"]
    client["client.rs (swarm_get, peer daemon, search, autocomplete)"]
    metrics["metrics.rs (atomic counters, /metrics)"]

    main --> proxy
    main --> client
    main --> config
    proxy --> download
    proxy --> access
    proxy --> swarm
    proxy --> metrics
    swarm --> chunk
    swarm --> catalog
    swarm --> download
    download --> config
    download --> metrics
    client --> chunk
    client --> catalog
    client --> swarm
```

`ProxyState` (in `download.rs`) is the shared application state threaded through
every master handler: config, HTTP client, cache handle, compiled access rules,
a download-dedup map, the swarm `Tracker`, and the `Metrics` registry.

## Request lifecycle: cached download

```mermaid
sequenceDiagram
    participant C as Client
    participant M as Mirror (axum)
    participant A as Access control
    participant K as Cache (hf-hub)
    participant U as Upstream HF

    C->>M: GET /org/name/resolve/main/file.bin
    M->>A: extract repo + check rules
    alt denied
        A-->>C: 403 Forbidden (metrics: access_denied++)
    else allowed
        M->>K: cached?
        alt hit
            K-->>C: 200 stream from disk (metrics: cache_hits++)
        else miss
            M->>U: download via hf-hub (dedup per key)
            U-->>K: store into cache (metrics: cache_misses++)
            K-->>C: 200 stream from disk
        end
    end
```

Concurrent requests for the same file are de-duplicated (a per-key mutex in
`download.rs`) so only one upstream download happens. Range requests return `206`
with `Content-Range`; `HEAD` reports cached size without downloading.

## Access control

Access control is fail-closed and applies to every repo-scoped path (proxy Hub
URLs, `/_hf/*`, and `/_swarm/*`); health and `/metrics` bypass it.

```mermaid
flowchart TD
    Start["request path + query"] --> Extract{"repo id?"}
    Extract -->|"health / metrics"| Allow["allow"]
    Extract -->|"none"| Allow
    Extract -->|"repo"| Black{"matches blacklist?"}
    Black -->|"yes"| Deny["403 Forbidden"]
    Black -->|"no"| White{"whitelist empty?"}
    White -->|"yes"| Allow
    White -->|"no"| InList{"matches whitelist?"}
    InList -->|"yes"| Allow
    InList -->|"no"| Deny
```

## P2P swarm download

```mermaid
sequenceDiagram
    participant B as Downloader
    participant M as Master tracker and seed
    participant P as Peers

    B->>M: GET /_swarm/manifest, regen from HF if missing
    M-->>B: Manifest with chunk hashes and root
    B->>M: GET /_swarm/peers
    M-->>B: peers and their have-sets
    loop each chunk, rarest-first
        B->>P: GET /_swarm/chunk, preferred, per-chunk timeout
        alt peer slow or hung or missing
            B->>M: GET /_swarm/chunk, fallback seed
        end
        Note over B: verify BLAKE3, write at offset, resume-safe
    end
    B->>M: POST /_swarm/announce with have-set
```

Peers can hold partial files; downloads are resumable (sparse `data.bin` +
`have.json`), rarest-first, and content-verified so a bad peer cannot corrupt the
result. A peer daemon re-announces on a keepalive interval so it does not expire
from the tracker.

## Deployment topologies

```mermaid
flowchart TB
    subgraph single [1. Single mirror]
        c1["clients"] --> m1["hf-mirror"] --> disk1[("SSD cache")]
        m1 --> hf1["HF Hub"]
    end

    subgraph shared [2. Shared-filesystem cluster]
        lb["HAProxy"] --> ma["hf-mirror x N"]
        ma --> jfs[("JuiceFS mount")]
        jfs --> s3[("S3 + metadata")]
    end

    subgraph swarmtopo [3. P2P swarm]
        master2["master (tracker + seed)"]
        pa["peer A"]
        pb["peer B"]
        pc["peer C"]
        master2 --- pa
        master2 --- pb
        master2 --- pc
        pa --- pb
        pb --- pc
        pa --- pc
    end
```

1. Single mirror: simplest; one cache on local SSD (see [README](../README.md)).
2. Shared-filesystem cluster: many mirror replicas over one JuiceFS/S3 cache
   (see [advanced.md](advanced.md)).
3. P2P swarm: the master coordinates while peers exchange chunks directly (see
   [p2p-swarm.md](p2p-swarm.md)).

## Data layout

Cache uses the native `hf-hub` layout; the swarm client store adds a sparse data
file plus a have-set bitset per object.

```mermaid
flowchart TD
    subgraph cachefs [Master cache - hf-hub layout]
        repo["models--org--name/"]
        repo --> refs["refs/main points to a commit"]
        repo --> snaps["snapshots/COMMIT/file symlinks to blobs/HASH"]
        repo --> blobs["blobs/HASH"]
    end

    subgraph store [Client swarm store - objects/BLAKE3-of-key/]
        man["manifest.json - chunks and root hash"]
        data["data.bin - sparse, full size"]
        have["have.json - chunk indices held"]
    end
```

A `Manifest` splits a file into fixed-size shards (`swarm.chunk_size`, identical
cluster-wide), each with a BLAKE3 hash, plus a `root` hash over all shard hashes
that identifies the exact content.

## API surface

| Method | Path | Role | Purpose |
|---|---|---|---|
| GET | `/`, `/health`, `/ready`, `/live` | master | Health / probes |
| GET | `/metrics` | master | Prometheus counters |
| GET | `/_hf/download` | master | Download a file (query params) |
| GET | `/_hf/files` | master | List cached files for a repo |
| GET | `/_hf/catalog` | master | Global cache inventory (access-filtered) |
| GET | `/_swarm/manifest` | master | Build/return a chunk manifest |
| GET | `/_swarm/peers` | master | Peers holding chunks |
| POST | `/_swarm/announce` | master | Peer announces its have-set |
| GET | `/_swarm/chunk` | master + peer | Serve a single chunk |
| GET | `/_swarm/have` | peer | Chunks a peer currently holds |
| GET/HEAD | `/{*path}` | master | Transparent proxy (cached for `resolve`) |

## Observability

`GET /metrics` exposes lock-free atomic counters: `hfmirror_cache_hits_total`,
`hfmirror_cache_misses_total`, `hfmirror_access_denied_total`,
`hfmirror_swarm_manifests_total`, `hfmirror_swarm_chunks_served_total`, and
`hfmirror_swarm_announces_total`.
