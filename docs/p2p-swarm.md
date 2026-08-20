# P2P Swarm (MVP)

This document describes the peer-to-peer swarm feature: an optional layer that
lets client nodes fetch a model file as verified chunks from each other, with
the master mirror acting as a tracker and a fallback seed. For the whole-system
picture see [architecture.md](architecture.md).

It complements the shared-filesystem approach in [advanced.md](advanced.md).
JuiceFS gives every mirror the *same* cache over a shared POSIX mount; the swarm
instead distributes bytes *between nodes* over HTTP, so end nodes offload each
other's downloads without a shared filesystem.

## Goals

- Run the same binary as a master mirror and as a client on an end node.
- A client asks the master for a model; the master returns a chunk manifest and
  a list of peers that already hold chunks.
- The client pulls chunks in parallel from multiple peers, falling back to the
  master seed for anything no peer has (Option C: hybrid, direct P2P + relay).
- Every chunk is content-verified (BLAKE3), so a faulty or malicious peer cannot
  corrupt the assembled file.
- The master can "regen from outside": on a manifest miss it downloads the file
  from upstream Hugging Face, then seeds the swarm.
- A client can ask the master what it already has in cache (catalog), and search
  for models (thin wrapper today; richer autocompletion is future work).

## Non-goals (MVP)

- NAT traversal / hole punching. Nodes are assumed mutually reachable (LAN,
  Docker overlay, VPN). Cross-internet NAT is future work.
- Peer authentication / signed manifests. Integrity is covered (BLAKE3), but the
  master is currently the source of truth for manifests.

## Implemented beyond the first cut

- Partial-file peers: a peer can hold and serve any subset of chunks. Holdings
  are tracked as a `have` set and advertised to the tracker, and downloads
  assemble a file from multiple partial peers.
- Resumable downloads: the local store is a sparse `data.bin` plus a `have.json`
  bitset, so an interrupted download continues where it left off.
- Rarest-first scheduling: chunks that fewer peers hold are fetched first;
  sources are load-balanced with peers preferred and the master as fallback.
- Peer health/backoff: a peer that fails repeatedly for a download is skipped for
  its remaining chunks (falling back to another peer or the master).
- Peer keepalive: the daemon periodically re-announces its holdings so it does
  not expire from the tracker's peer TTL.
- Per-chunk timeout + failover: a slow or hung source is failed after
  `--chunk-timeout-secs` and the chunk is retried from another source (the
  master as a last resort), so one bad peer cannot stall a download.
- Local-first search + typeahead: `client search` shows locally-cached matches
  first, then blends in Hugging Face results (`--local-only` for offline);
  `client autocomplete` ranks candidates for typeahead (exact, then prefix, then
  substring).

## Architecture

```mermaid
flowchart LR
    subgraph master [Master mirror]
        Tracker[Tracker: manifests + peer have-sets]
        Seed[Fallback seed: serve any chunk from cache]
        Upstream[Regen from upstream HF]
    end
    HF[Hugging Face Hub]
    ClientB[Client B: downloader]
    PeerA[Client A: peer daemon]

    ClientB -->|"1 GET /_swarm/manifest"| Tracker
    ClientB -->|"2 GET /_swarm/peers"| Tracker
    ClientB -->|"3 GET /_swarm/chunk (some)"| PeerA
    ClientB -->|"3 GET /_swarm/chunk (fallback)"| Seed
    ClientB -->|"4 POST /_swarm/announce"| Tracker
    Upstream -->|on manifest miss| HF
```

Data flow for a download:

1. `GET /_swarm/manifest?repo=..&file=..` -> the master ensures the file is
   cached (downloading from upstream if `regen_from_upstream`), splits it into
   fixed-size shards, and returns a `Manifest` (per-chunk offset/size/BLAKE3 plus
   a `root` hash over all chunk hashes).
2. `GET /_swarm/peers?repo=..&file=..` -> peers currently holding chunks.
3. The client assigns each chunk to the least-loaded source that holds it
   (peers preferred; master as fallback), fetches in parallel, and verifies each
   shard's BLAKE3 against the manifest before writing it at its offset.
4. If the node runs a peer daemon, it `POST /_swarm/announce`s its `have` set so
   future downloaders can pull from it.

## Chunking and integrity

- Fixed shard size (`swarm.chunk_size`, default 4 MiB), identical cluster-wide.
- Each shard is hashed with BLAKE3 (fast, content-addressed).
- `Manifest.root` = BLAKE3 over the concatenation of shard hashes; identical file
  content yields an identical `root` regardless of the logical key.
- The downloader verifies every shard against `Manifest.chunks[i].hash`; on
  mismatch it retries from another source (ultimately the master seed).

See [src/chunk.rs](../src/chunk.rs).

## HTTP API

Master (mounted under `/_swarm/*` when `swarm.enabled`; all take `repo`,
`file`, and optional `repo_type`/`revision`, so access control applies):

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/_swarm/manifest` | Build/return the chunk manifest (regen if missing) |
| GET | `/_swarm/peers` | Peers holding chunks (`exclude=<peer_id>` optional) |
| POST | `/_swarm/announce` | Body `{peer_id, addr, have:[u32]}` |
| GET | `/_swarm/chunk` | Master seed serves chunk `index` from its cache |
| GET | `/_hf/catalog` | Everything this node has cached (access-filtered) |

Peer daemon (`hf-mirror client daemon`): serves `/_swarm/chunk`, `/_swarm/have`,
`/_hf/catalog`, and `/health` from its local object store.

See [src/swarm.rs](../src/swarm.rs) (master) and [src/client.rs](../src/client.rs)
(client + daemon).

## Configuration

```toml
[swarm]
enabled = false          # expose /_swarm/* tracker+seed endpoints
chunk_size = 4194304     # 4 MiB shards; must match across the cluster
regen_from_upstream = true  # master downloads from HF on a manifest miss
```

## CLI

```bash
# Master (tracker + seed): set swarm.enabled = true in config.toml
hf-mirror serve --config config.toml

# Client: download a file from the swarm into a local store
hf-mirror client get \
  --master http://master:8080 \
  --repo hf-internal-testing/tiny-random-gpt2 --file config.json \
  --store /var/lib/hf-swarm --out ./config.json

# Peer daemon: announce + serve everything in the store
hf-mirror client daemon \
  --listen 0.0.0.0:8091 --advertise http://this-node:8091 \
  --master http://master:8080 --store /var/lib/hf-swarm

# What does the mirror already have?
hf-mirror client catalog --master http://master:8080

# Search: local cache matches first, blended with Hugging Face
hf-mirror client search --master http://master:8080 --query llama --limit 20
hf-mirror client search --master http://master:8080 --query llama --local-only

# Autocomplete / typeahead (ranked: exact, then prefix, then substring)
hf-mirror client autocomplete --master http://master:8080 --query lla --limit 10

# Find/select quantizations of a model (GGUF levels, AWQ/GPTQ/EXL2)
hf-mirror client quants --master http://master:8080 --repo Qwen/Qwen2-0.5B-Instruct-GGUF
hf-mirror client quants --master http://master:8080 --repo org/Model-GGUF --format gguf
```

## Testing

Two complementary layers:

- In-process integration tests (`tests/swarm.rs`, run with `cargo test`) spin up a
  swarm-enabled master, peer daemons, and downloaders inside one process. They
  cover manifests, announce/peers, the master seed, prefer-peers vs master
  fallback, two partial peers assembling a file, resume, keepalive announce, and
  byte-exact reassembly. Fully offline and deterministic.

- Multi-instance (multi-process) harness: `scripts/swarm-e2e.sh` launches the
  real binary as separate master + two peer daemon processes on localhost and
  asserts multi-peer download (master offloaded to 0), integrity, resume, the
  partial-have API, catalog, and local-first search. It is offline (the master
  cache is seeded; `regen_from_upstream = false`) and reproducible:

  ```bash
  scripts/swarm-e2e.sh
  # overrides: BIN=<prebuilt> FILE_SIZE=<bytes> CHUNK_SIZE=<bytes> KEEP=1
  ```

  It picks free ports, builds if needed, cleans up all processes on exit, and
  exits non-zero on any failed check (suitable for CI).

## Roadmap

Feature status and per-feature verification are tracked in [roadmap.md](roadmap.md).

- Peer-to-peer NAT traversal / relay for cross-internet swarms.
- Signed manifests and peer identity (currently the master is the manifest
  source of truth; integrity is via BLAKE3).
- Interactive search autocompletion (incremental/typeahead) on top of the
  current local-first blended search.
- Endgame mode / smarter piece selection under high concurrency.
