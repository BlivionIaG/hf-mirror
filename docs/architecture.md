# Architecture

hf-mirror is a single Rust binary (axum + reqwest + tokio) that sits between Hugging Face clients and `huggingface.co`. It speaks just enough of the Hub protocol for `huggingface_hub` to use it as `HF_ENDPOINT`. All of its state lives in one directory, `cache_dir`.

```mermaid
flowchart LR
    subgraph home [Home network]
        C1["workstation<br/>hf download / transformers"]
        C2["GPU box<br/>vLLM / diffusers"]
        C3["laptop"]
        M["hf-mirror"]
        D[("cache_dir<br/>ZFS dataset / NFS")]
    end
    HF["huggingface.co"]
    CDN["HF CDN / XET bridge<br/>(cas-bridge.xethub.hf.co)"]

    C1 & C2 & C3 -->|"HF_ENDPOINT=http://mirror:8080"| M
    M <--> D
    M -->|"metadata (HEAD, /api)"| HF
    HF -.->|"302"| CDN
    M -->|"file bytes, once per file"| CDN
```

## Modules

| File | Responsibility |
|---|---|
| `src/main.rs` | CLI, env and config-file merge, server startup (main listener, optional `metrics_listen`): header/idle timeouts, graceful shutdown of both on SIGTERM / Ctrl-C |
| `src/config.rs` | `Config` with defaults; TOML parsing |
| `src/hub.rs` | Parsing and validating Hub URLs (`/{repo}/resolve/{rev}/{file}`, `/api/{type}s/{repo}`), building upstream URLs |
| `src/server.rs` | HTTP handlers: resolve metadata, serve files, background downloads, `/api` proxy and cache, error format |
| `src/store.rs` | On-disk layout, metadata and API cache, blob locking, checksum verification, readers that follow an in-progress download |
| `src/access.rs` | Allow/deny rules on repo ids (case-insensitive globs, optional repo-type prefix) |
| `src/glob.rs` | Anchored glob matching (`*`, and `?` for file paths) for access rules and include filters |
| `src/hosts.rs` | `Host` header allowlist against DNS rebinding (`allowed_hosts`) |
| `src/metrics.rs` | Prometheus metrics for `/metrics`: atomic counters, gauges and the upstream latency histogram, the `upstream()` helper every upstream request goes through, served-bytes body wrapper |
| `src/admin.rs` | Admin operations: catalog, repo status, prefetch jobs, stats, search; `/_mirror/*` routes |
| `src/mcp.rs` | MCP endpoint (`/mcp`) exposing the admin operations as tools |
| `src/usage.rs` | Disk usage: filesystem free space, cache vs limit, size per repo and per project |
| `src/evict.rs` | Cache size limit: LRU eviction of unpinned blobs and XET chunk ranges |
| `src/localtime.rs` | Local calendar time (date + minute) for project schedules, via the C library's `localtime_r` |
| `src/projects.rs` | Replication projects: definitions, quota, daily schedule, bandwidth limit, sync runs and pins |
| `src/xet.rs` | XET chunk cache: token route, CAS endpoints (reconstructions, xorb ranges), sealed tokens, chunk parsing, XET hashing and verification, whole files rebuilt from chunks for plain HTTP clients (`xet_http_from_chunks`) |

## Cache layout

```
cache_dir/
├── blobs/
│   ├── 3f1a…e9            # file contents, named by etag: sha256 (LFS/XET files) or git sha1 (small files)
│   ├── 7c02…41.part       # download in progress (kept on failure, used to resume)
│   └── 7c02…41.lock       # owner of that download; mtime is the lease
└── meta/
    ├── refs/models--Qwen--Qwen3-0.6B/main                       # -> commit id
    ├── files/models--Qwen--Qwen3-0.6B/<commit>/<sha256(path)>.json  # {commit, etag, size, file}
    ├── api/<sha256(identity + url)>                             # content-type line + JSON body
    └── evict.lock                                               # held by the node running eviction
└── projects/<name>/
    ├── project.json        # definition (projects created through the API)
    ├── state.json          # last run, last scheduled window
    ├── pins.json           # blobs pinned by the last sync of each repo
    └── sync.lock           # held by the node running a sync (lease)
└── stores/<name>/blobs/<etag>   # a project's pinned files, with project_storage = directories
                                  # or datasets (then each stores/<name> is a ZFS dataset)
└── xet/                   # only used with xet = true, see "XET chunk cache"
    ├── secret             # key sealing tokens and fetch URLs (shared by all nodes)
    ├── xorbs/ab/ab12…/0-250            # chunks [0, 250) of xorb ab12…, as served by the CAS
    ├── xorbs/ab/ab12…/0-250.hashes     # per chunk: hash, size, serialized size
    ├── xorbs/ab/ab12…/0-250.verified   # chunks matched a file's XET hash
    ├── recon/e6/e68b….json             # reconstruction of a file, without URLs
    └── bind/models--org--name/shared/e68b…   # this repo contains that XET file
```

- **Blobs are content-addressed**, so the same file in two repos, or in two revisions of one repo, is stored once. They are only ever created by an atomic `rename` from a verified `.part`, so whatever is in `blobs/` is complete and correct.
- **Metadata** maps what clients ask for (repo, revision, path) to what's stored (etag, size). Pinned commits never change, so a `files/` entry stays valid forever. `refs/` remembers the last commit each branch or tag pointed to, for offline use.
- **API cache** entries are keyed by caller identity (a hash of the `Authorization` header, or "anonymous") plus the URL, so one user's private answers are never replayed to another.
- Every write goes to a temp file and is then renamed into place, so a crash or a concurrent reader never sees half a file.
- Repo ids are validated the way the Hub does it (no `--` or `..`, and only `[A-Za-z0-9._-]` segments). File paths reject `..`, `.` and empty segments. Nothing a client sends can escape `cache_dir`.
- To back up, copy the directory. To wipe it, delete it.

## Request flow

### 1. `HEAD /{repo}/resolve/{rev}/{file}`: metadata

`huggingface_hub` always starts with a HEAD to learn the commit, etag and size, and it fails without them. The mirror answers it without downloading anything:

```mermaid
flowchart TD
    A["HEAD resolve"] --> ACL{"allowed by<br/>allow/deny?"}
    ACL -- no --> F403["403"]
    ACL -- yes --> P{"rev is a<br/>commit hash and<br/>meta/files has it?"}
    P -- yes --> OK["200 + headers"]
    P -- no --> T{"resolved in the last<br/>revision_ttl_secs?"}
    T -- yes --> OK
    T -- no --> OFF{"offline?"}
    OFF -- yes --> CM
    OFF -- no --> U["HEAD upstream<br/>(no redirect follow)"]
    U -- "2xx/302 with X-Repo-Commit" --> S["save ref + meta"] --> OK
    U -- "4xx / rename redirect" --> R["relay status + X-Error-* headers"]
    U -- "5xx / 429 / unreachable" --> CM{"meta/refs + meta/files<br/>cached?"}
    CM -- yes --> OK
    CM -- no --> G504["504 OfflineCacheMiss"]
```

Concurrent lookups of the same file (and token scope) on one node are coalesced: the first one asks upstream, the others wait for it and reuse its answer.

Response headers: `X-Repo-Commit`, `ETag` and `X-Linked-Etag` (both set to the etag), `X-Linked-Size`, `Content-Length` and `Accept-Ranges: bytes`. It returns 200 with no `Location`, so the client's next GET comes back to the mirror instead of going to the CDN.

### 2. `GET` on the same URL: bytes

```mermaid
sequenceDiagram
    participant C as client
    participant M as mirror (any node)
    participant FS as cache_dir
    participant H as huggingface.co / CDN

    C->>M: GET resolve (maybe Range)
    M->>M: metadata (as above)
    alt blobs/<etag> exists
        M->>FS: open blob
        M-->>C: 200/206 stream from disk
    else not cached
        M->>FS: create blobs/<etag>.lock (O_EXCL)
        alt lock acquired
            M->>FS: create/open .part
            M-)H: background task: GET resolve/<commit> (+Range to resume)
            H--)FS: append bytes, flush every 1 MiB
        else another request/node owns it
            Note over M,FS: just follow the .part
        end
        M-->>C: stream from .part as it grows
        Note over M,FS: owner verifies checksum, then renames .part → blob
        M-->>C: last bytes released only after the rename
    end
```

- **One download per file, no matter how many requesters.** Every requester reads the `.part` file, polling for new data every 50 ms. Only the lock owner talks to upstream.
- **The download continues even if the client disconnects**, so a cancelled `hf download` still warms the cache.
- **Resume.** If `.part` already exists (crash, restart, network drop), the owner asks upstream for `Range: bytes=<len>-` and appends. The checksum always covers the whole file at the end. Up to 4 attempts are made, each resuming where the previous one stopped.
- **Ranges** (`a-b`, `a-`, `-n`) work on both cached and in-progress files. Parallel range downloaders such as `hf_transfer` work.
- `max_concurrent_downloads` limits upstream downloads per node. Readers waiting on a queued download simply wait.

### 3. `/api/*`

Proxied to upstream, with the request body streamed and no redirect following. A successful JSON `GET` up to 32 MiB is saved to `meta/api/`. When upstream answers 5xx or 429, can't be reached, or `--offline` is set, the saved copy is served with `X-Mirror-Cache: stale`. This is what lets `snapshot_download` work offline: it calls `/api/models/{repo}/revision/{rev}` and `/tree/…` before downloading files.

With `xet = false`, every successful JSON answer (including `paths-info` POSTs and listings sent without a length) is read in full so `xetHash` can be removed before it reaches the client. That buffering uses the same 32 MiB limit: a larger JSON answer gets a 502 instead of being relayed with hashes in it, and so does a JSON body that can't be parsed but might hold a hash. A `HEAD` is sent upstream as a `GET`, so its `Content-Length` is that of the filtered body. With `xet = true`, JSON over 32 MiB streams through uncached.

Every distinct URL (query string included) is its own entry, so `meta/api/` is bounded: entries older than 30 days, then the oldest entries past 1 GiB, are deleted. Each node prunes hourly and after writing 64 MiB of new entries.

Other paths return 404. The mirror doesn't proxy the Hub website.

## Access control

`src/access.rs`, applied in `src/server.rs` before anything else:

```mermaid
flowchart LR
    R["request"] --> K{"known shape?<br/>resolve / /api/..."}
    K -- no --> N404["404"]
    K -- "malformed repo id" --> N400["400"]
    K -- yes --> D{"matches a deny rule?"}
    D -- yes --> F403["403 RepoNotAllowed"]
    D -- no --> A{"allow list empty<br/>or matches?"}
    A -- no --> F403
    A -- yes --> W{"write method?"}
    W -- yes --> F405["405 MirrorReadOnly"]
    W -- no --> OK["metadata / cache / upstream"]
```

- **Inputs:** the repo type plus `org/name`, from `parse_resolve` (file routes) or `api_target` (`/api/{models,datasets,spaces}/{org}/{name}/…`). Both validate every segment against the Hub's repo-id rules before any decision, so `%2F`, `..`, `--` and empty segments are rejected instead of being interpreted. The type segment must be spelled exactly (`/api/MODELS/…`, `/api//models/…`, `/api/models%2F…` are refused), since a server or proxy upstream could normalize them back to a repo path.
- **Ambiguous paths:** `/api/models/x/tree/main` is either the legacy repo `x` or the repo `x/tree`; both readings must pass. `/x/resolve/resolve/…` is refused outright.
- **Matching:** anchored, case-insensitive globs, with an optional `models/`, `datasets/` or `spaces/` prefix. Deny rules first, then allow rules.
- **Fail-closed routing:** only `resolve` and `/api/*` are proxied. Website paths (`/org/name`, `/blob/`, `/tree/`, `/raw/`) aren't, so there's no unchecked route to a repo.
- **Before the cache:** the check runs before any lookup in memory or on disk, so changing the rules takes effect immediately for already-cached repos (after a restart, since config is read at startup).
- **Read-only:** `/api` only accepts `GET`/`HEAD`, plus `POST …/paths-info/…`, which is a read. A home client can never use the mirror (and its token) to push, delete or create repos.
- **Token lending:** the configured `HF_TOKEN` is attached only to file downloads and repo-scoped `/api` reads that passed the check. Global endpoints (`/api/whoami-v2`, …) only ever see the client's own token.
- **XET tokens:** `xet-read-token` / `xet-write-token` are never proxied: upstream would answer with a CAS token made from `HF_TOKEN`. Write tokens are refused; read tokens are issued by the mirror itself (with `xet = true`), with upstream's token sealed inside.
- **Private metadata:** file metadata learned with a client's *own* token is stored with a `scope` (hash of that token), in a per-token copy (`<commit>/scoped/<scope>/`, plus that token's own branch refs under `meta/refs-scoped/<scope>/`), and only reused for that token: another client goes back to upstream with its own credentials, by branch or by pinned commit, online or offline. Metadata learned anonymously or with the mirror's token is shared (every LAN client gets the mirror's token anyway). Blobs stay content-addressed and shared.
- **Host check:** every request must be addressed to an IP, `localhost`, a single-label or private-use name, or an `allowed_hosts` entry. This blocks DNS rebinding, where a web page in a LAN browser would otherwise read private repos through the mirror's token.
- **Admin pagination:** `Link: rel="next"` URLs from upstream are only followed on the upstream origin (they carry the mirror's token), and listed file paths with `..`/empty segments are skipped.
- Repo renames are relayed as redirects, and the client's follow-up request for the new name is checked again.

## XET handling

Most Hub repos now store large files in XET: files are cut into content-defined chunks (~64 KB), and chunks are packed, compressed, into "xorbs" (up to 64 MB) shared by every file that contains them. For such a file, the Hub's resolve response carries `X-Xet-Hash` and a token route (`Link: <…xet-read-token…>; rel="xet-auth"`). If `hf_xet` is installed and sees them, the client gets a token, asks the XET CAS for the file's *reconstruction* (which chunk ranges of which xorbs, in order, with a presigned URL for each) and downloads those ranges.

The mirror never relays upstream's XET headers or tokens, from resolve or from `/api` (a token would be made from the mirror's `HF_TOKEN`, and the client would then bypass the mirror). What happens instead depends on `xet`:

- **`xet = true` (default): chunk-level XET cache.** The mirror plays the XET CAS server for `hf_xet` clients, below.
- **`xet = true` with `xet_http_from_chunks = true`:** plain HTTP clients are served from that chunk cache too, rebuilding the file from its xorb ranges (see [Plain HTTP from the chunk cache](#plain-http-from-the-chunk-cache-xet_http_from_chunks)).
- **`xet = false`: whole files.** `huggingface_hub` treats the file as a normal HTTP download and GETs it from the mirror. `xetHash` is removed from every JSON API answer too (listings, `paths-info`, cached or not), because recent `huggingface_hub` versions use them to skip the HEAD. Upstream, the mirror downloads the file through the Hub's XET bridge (the resolve URL redirects there and serves the reassembled file over plain HTTP). The etag is still the file's sha256, so verification works as for LFS.

## XET chunk cache

```mermaid
sequenceDiagram
    participant C as hf_xet client
    participant M as hf-mirror
    participant H as Hub + XET CAS
    C->>M: HEAD resolve
    M->>H: HEAD resolve
    M-->>C: X-Xet-Hash + X-Xet-Refresh-Route (mirror)
    C->>M: GET /api/…/xet-read-token/{rev}
    M->>H: same, with the client's or the mirror's token
    M-->>C: casUrl = mirror/_xet, mirror token (upstream token sealed inside)
    C->>M: GET /_xet/v1/reconstructions/{file}
    M->>H: reconstruction (upstream token)
    M-->>C: same terms, each fetch URL rewritten to mirror/_xet/fetch/{xorb}/{chunks}?c=…
    C->>M: GET /_xet/fetch/… (Range)
    alt range cached
        M-->>C: from xet/xorbs/
    else miss
        M->>H: presigned URL (once, whichever node / client)
        M-->>C: streamed while it lands
    end
```

- **Tokens and URLs are sealed.** The token given to the client and the `c=` capability in each fetch URL are XChaCha20-Poly1305 ciphertexts made with the key in `xet/secret` (created on first start, shared by nodes using the same `cache_dir`). They carry the repo, the token scope, an expiry, and the upstream CAS token or presigned URL. Clients can't read or alter them, so the mirror only ever fetches URLs upstream gave it, and the mirror's `HF_TOKEN` never leaks. Allow/deny rules are checked again on every reconstruction and fetch. An expired fetch URL gets a 403, which makes `hf_xet` ask for a fresh reconstruction.
- **Cache unit: a xorb chunk range.** `xet/xorbs/<xx>/<xorb>/<start>-<end>` holds chunks `[start, end)` of a xorb exactly as upstream serves them (compressed). A request for chunks `[a, b)` is served from any cached ranges of that xorb that together cover it, so a file sharing chunks with an already cached one only downloads what's new. Downloads reuse the blob machinery: a `.lock` lease, a `.part` that other requests (on any node) stream from, resume after errors.
- **Integrity.** Before a range is published, every chunk is parsed and decompressed (LZ4 / byte-grouped LZ4) and must match its declared size and the expected chunk count; each chunk's hash goes to `<range>.hashes`. Chunk hashes can only be checked as a whole: once every chunk of a file is in the cache, the mirror recomputes the file's XET hash (the Merkle tree over its chunk hashes) and compares it to the hash the client asked for. On a match the ranges get a `.verified` marker; on a mismatch the unverified ranges are deleted. An unverified range (for example one only fetched by a client reading part of a file) is reused for 6 h, then fetched again. Verification is attempted after every range download and reconstruction request, so it is coalesced per file (one pass at a time, rerun once if a range lands meanwhile), and a node remembers the first term it found missing and checks that one first, so passes made while a file is still downloading stop after one lookup. A file found fully verified is not checked again on reconstruction requests for 5 minutes, unless one of its ranges is downloaded meanwhile.
- **Offline and upstream down.** Each reconstruction is stored without its URLs (`xet/recon/`), and `xet/bind/<repo>/<scope>/<file>` records which repo, for which token scope, contains which file (learned from upstream's answers). When upstream can't be reached, the token route still issues a short-lived token, and a reconstruction is served from the cache only to a caller whose repo is known to hold that file. Ranged reconstruction requests are cut locally at chunk boundaries, the way the CAS does it.
- **Protocol coverage.** Read-only: reconstructions (`v1` and `v2`, with `Range`) and range fetches. Uploads, shard and global-dedup queries are not served, and `xet-write-token` is refused like every other write. The mirror asks upstream for `v1` reconstructions.
- **Eviction.** A range with its `.hashes`/`.verified` siblings is the unit: deleting one only means the next request downloads it again. `xet/recon/` and `xet/bind/` are small and can be kept.

By default, plain HTTP clients (no `hf_xet`) keep using the whole-file path, and the two caches are separate: a file in `blobs/` isn't reused for XET clients, and cached chunks aren't used to rebuild a file for HTTP clients. With `xet_http_from_chunks`, they are, see below.

### Plain HTTP from the chunk cache (`xet_http_from_chunks`)

With `xet = true` and `xet_http_from_chunks = true`, a plain `GET` on a resolve URL for a file that has an XET hash is answered from the chunk cache, so a file used by both kinds of clients is stored (and downloaded) once:

```mermaid
sequenceDiagram
    participant C as HTTP client (llama.cpp, curl…)
    participant M as hf-mirror
    participant H as Hub + XET CAS
    C->>M: GET resolve (maybe Range)
    M->>M: metadata, as for any file
    alt blobs/<etag> exists
        M-->>C: from blobs/ (as before)
    else
        M->>H: xet-read-token + reconstruction (or xet/recon/ when offline / upstream down)
        loop terms covering the requested bytes, 4 ahead
            M->>M: cover() the term from xet/xorbs/
            opt missing
                M->>H: fetch the xorb range (open_object, shared with hf_xet clients and nodes)
            end
            M-->>C: chunks decompressed in order, cut to the requested bytes
        end
    end
```

- **Same machinery as for `hf_xet` clients.** The reconstruction is asked for with the client's own token, or the mirror's (`upstream_token`, as the token route does). It is stored in `xet/recon/` and the repo bound to the file. Missing ranges are downloaded with `open_object` + `Check::XetChunks` into `xet/xorbs/`, under the same `.lock` lease that `hf_xet` clients and other nodes use, so a range is fetched once whoever asks. Fetch URLs older than the reconstruction TTL are refreshed before a range is downloaded, so long files outlive presigned URLs.
- **Streaming.** Ranges are made available in reconstruction order, up to 4 ahead of the one being sent. Serialized chunks are read from the cached range files, decompressed on a blocking thread in batches of at most 2 MiB serialized and 4 MiB decoded (or one chunk), size-checked against `.hashes`, and cut to the requested bytes. For a slow client, up to 4 decoded batches wait in the queue, plus the one waiting to enter it (or held back at the end of the file) and the one being decoded: about 24 MiB, more only for a single oversized chunk. A range download isn't started for a client known to have left, even for a term it had already picked up (checked just before `open_object`). One that has started runs to completion and stays cached, like any other. A `Range` request only reads and decodes the chunks that overlap it, using the chunk sizes in `.hashes`.
- **Integrity.** Same rules as the blob path. Every chunk must decompress to its indexed size.
  - **Offsets.** Each term's indexed chunk sizes must add up to the length the reconstruction gives it, since offsets into the file are computed from those lengths. The file hash covers the chunks and their order, not where a term starts. Every term a response reads is checked, and a response reaching the end of the file reads (or checks) all of them. A response that ends before the end of the file positions itself with the lengths of the terms before it, uncached ones included, as an `hf_xet` client would.
  - **End of file.** A response reaching the end of the file hashes each chunk as it decodes it, and holds back its last bytes until the file's XET hash matches the chunks it actually sent, followed by the stored hashes (`.hashes`) of the chunks before its first byte. This doesn't rely on `.verified` markers, which cover a whole range while only the chunks of the file that verified it were hashed. It also doesn't rely on the cache's state at the end: a range replaced mid-response can't vouch for bytes already sent, and neither can a layout listing the right chunks in the wrong order.
  - **Failures.** A decoded chunk that doesn't match its own `.hashes` entry means the range went bad after it was cached. That range is deleted, markers and all, under its `.lock` lease, and the response fails, so the next request fetches a good copy. Any other mismatch fails the response and `verify_file` drops the unverified ranges involved. Either way no client receives a complete-looking corrupt file.
  - **Mid-file ranges.** A response that ends before the end of the file is sent from parse-checked chunks, like a mid-file range of an in-progress `.part` on the blob path.
- **Expired ranges** (unverified past 6 h) are deleted under their `.lock` lease and only if still expired once it is held, here and for `hf_xet` fetches, so a copy just published by another request or node isn't removed by path.
- **Credentials.** As on the token route, the reconstruction is asked for with the caller's token (or the mirror's), and reused for 10 minutes per file, repo and token scope. Within that window, chunks already cached are served without asking upstream again, as cached blobs are (allow/deny rules are still checked on every request).
- **Fallback.** If no reconstruction can be had (upstream refuses the token or the reconstruction, or offline / upstream down without one cached for this repo), the request takes the whole-file path, which still works. The same happens when the only layout is the cached one (no fetch URLs) and a chunk the response needs is missing: the whole-file path answers 504 when offline instead of a response cut short. A copy already in `blobs/` is always preferred.
- **Interrupted responses.** No new range fetch starts once the client is gone, including the fetches of the chunks before a suffix range's first byte (needed for its hash). Fetches already started finish, for whoever else reads them. Ranges already fetched stay cached, and the rest is fetched when the file is asked for again. Unlike the blob path, the download doesn't continue for the whole file after the client leaves.
- **Mixed nodes.** A file served this way may only exist as chunks. A node sharing the cache without `xet_http_from_chunks` (an older version, or the setting off) downloads it whole from upstream on a plain HTTP request, and can't serve it while upstream is down. Enable the setting on every node behind the same VIP. When turning it off, expect plain HTTP clients to fill `blobs/` again.
- **Not covered.** HEAD is unchanged. Prefetch and replication projects still store whole files in `blobs/`.

## Integrity

| File kind | Hub etag | Check |
|---|---|---|
| LFS / XET (weights, large files) | sha256 of the content (64 hex) | sha256 of the downloaded file |
| Regular git file (config.json, tokenizer…) | git blob sha1 (40 hex) | sha1 of `"blob <size>\0" + content` |
| Unknown etag shape (not seen on the Hub) | — | refused (`502`), never cached |

- The checksum is computed while the bytes are written. After a resume, only the part already on disk is read back first, so a finished download is never re-read in full before it is published.
- The size is also enforced: upstream sending more bytes than `X-Linked-Size` aborts the download.
- On a mismatch the `.part` is deleted and the download retried. Readers get an error instead of the last bytes, so no client ever receives a complete-looking corrupt file, and nothing bad lands in `blobs/`.
- `sync_all` runs before the rename, so a power cut can't leave a truncated blob behind.

## Multi-node / HA

Nodes keep no state in memory that matters for correctness; the in-memory revision cache is only an optimization. Any number of nodes can therefore share one `cache_dir`:

```mermaid
flowchart LR
    Clients --> VIP["VIP (keepalived)<br/>or load balancer"]
    VIP --> N1["hf-mirror node 1"]
    VIP --> N2["hf-mirror node 2"]
    N1 & N2 --> NFS[("shared cache_dir<br/>NFS / CephFS / ZFS over NFS")]
    N1 & N2 --> HF["huggingface.co"]
```

How the nodes coordinate:

- **Download ownership** is the `blobs/<etag>.lock` file, created with `O_EXCL`. The owner touches its mtime every 5 s.
- A lock whose mtime is **older than 30 s is stale**: its owner crashed or was partitioned. The next requester deletes it, takes over, and resumes from the `.part`.
- Readers on the owner's node are woken by the download itself (an in-process channel bumped on every 1 MiB flush and at the end). Readers on other nodes follow the owner's `.part` through the shared filesystem, polling every 50 ms. If the owner's lease expires mid-stream, they return an error, and the client's retry picks up the new owner.
- Metadata and API cache files are written with temp files and `rename`, so concurrent writers just last-write-win with identical content.

What the shared filesystem must provide: atomic `rename` within a directory, `O_EXCL` create, and mtime updates. NFSv3/v4, CephFS, and any local filesystem do. Object storage mounted through FUSE (s3fs) generally doesn't. Hard links are needed once, to create `xet/secret` so that nodes starting together agree on one key. Use NFS or JuiceFS in front of it.

The worst case is a race at the exact moment a stale lock is taken over. Two nodes could then write the same `.part` together, the checksum would fail, and the download would be retried. Correctness never depends on the lock, only efficiency.

## Configuration precedence

defaults → TOML file (`--config`) → environment variables → CLI flags. See the table in the README.

## Admin API and MCP

Both are enabled only when `admin_token` is set, and both check it on every request (constant-time comparison). `src/admin.rs` implements each operation once; the HTTP routes and the MCP tools are thin wrappers around it.

| Operation | HTTP | MCP tool | Notes |
|---|---|---|---|
| Catalog | `GET /_mirror/cached` | `list_cached` | Scans `meta/` and checks `blobs/`, entirely local |
| Repo status | `GET /_mirror/repo` | `is_cached` | Uses the Hub's file list when online, so it sees files never requested; otherwise falls back to local metadata |
| Prefetch | `POST /_mirror/prefetch` | `prefetch` | Background job; see below |
| Jobs | `GET /_mirror/jobs[/{id}]` | `download_status` | In memory, last 100 jobs, per node |
| Stats | `GET /_mirror/stats` | `cache_stats` | Blob count/bytes, in-progress downloads, counters |
| Search | `GET /_mirror/search` | `search_hub` | Hub search with denied repos removed, flagged when cached |
| Projects | `GET /_mirror/projects[/{name}]` | `list_projects` | Definitions, pinned files/bytes, last run with per-repo progress |
| Set project | `PUT /_mirror/projects/{name}` | `set_project` | Create or replace (API projects only; config ones are read-only) |
| Delete project | `DELETE /_mirror/projects/{name}` | (none) | Unpins; blobs stay in the cache |
| Sync project | `POST /_mirror/projects/{name}/sync` | `sync_project` | Runs now, ignoring the window |
| Disk usage | `GET /_mirror/usage[?limit=&repo=]` | `disk_usage` | Filesystem free space, cache used vs `max_cache_size` and room left, pinned vs evictable, quota left per project, bytes per repo (largest first). A blob shared by two repos counts for each; `cache.blob_bytes` is the real total. The XET chunk cache (`cache.xet_ranges`, `cache.xet_bytes`) is shared by all repos and counted in `used_bytes` |
| Evict | `POST /_mirror/evict` | (none) | One eviction pass now; needs `max_cache_size` or `max_idle` |

**Prefetch** resolves the revision to a commit (`/api/{type}s/{repo}/revision/{rev}`) and lists files with the paginated `/tree/{commit}?recursive=true` endpoint (following `Link: rel="next"`). It filters by `include` patterns (fnmatch, like `allow_patterns` in `huggingface_hub`) and then runs the same `ensure_cached` path a client download would: access check, metadata, lock, download, verify, publish. Up to `max_concurrent_downloads` files run at once. Prefetching a repo that's already cached costs only metadata calls. An identical prefetch that is still running is returned instead of started twice, and files being downloaded by a client (or another node) are joined, not repeated.

**MCP** uses the streamable HTTP transport with plain JSON responses: `POST /mcp` handles `initialize`, `ping`, `tools/list` and `tools/call`; notifications get `202`; `GET` returns `405` because there is no server-initiated stream. It's stateless, so any node behind the VIP can answer. Tools carry `readOnlyHint` and related annotations.

What MCP deliberately can't do: read file contents (weights belong on HTTP), delete cache data, change allow/deny rules, or touch the Hub on your behalf beyond reads.

## Replication projects

A project (`src/projects.rs`) is a list of `{repo, type, revision, include}` plus an optional `quota`, `schedule` and `bandwidth_limit`. Config-file projects are validated at startup (a denied or malformed repo stops the mirror from starting); API projects are validated on `PUT` and stored in `projects/<name>/project.json`, so every node sharing the cache sees them.

A sync, manual or scheduled:

1. takes `projects/<name>/sync.lock` with the same lease mechanism as downloads, so only one node runs a given project at a time;
2. resolves and lists every repo (the prefetch listing code), applying include patterns;
3. checks the quota on the listed sizes, in repo order: a repo that doesn't fit is marked `over_quota` and not downloaded (sizes are summed per repo, so a file shared by two repos counts twice: the check is conservative);
4. downloads each remaining repo as a prefetch job tagged with the project (`GET /_mirror/jobs` shows them), through `ensure_cached`, with one shared `RateLimit` for the whole project and at most half of `max_concurrent_downloads` in parallel, shared by every project syncing on the node (so syncs need it to be at least 2: clients always keep half the slots). Past the window's end, files that haven't started are skipped (`stopped`); in-flight ones finish, and `.part` files resume next time;
5. updates `pins.json`: a repo synced completely replaces its pinned file list (old revision released), an incomplete one only adds to it, unless old and new files together would exceed the quota, in which case only the old revision stays pinned. If the project is still over its quota (for example after the quota was lowered), repos that didn't complete this sync drop their old pins: what did complete fits, since its size was checked against the quota. If `pins.json` can't be written, the node lost the sync lease meanwhile (it stalled and another node took over), or the project's definition was changed during the run, the run is `failed` and the pins are left as they were;
6. with `project_storage` other than `shared`, settles the project's store (`src/stores.rs`): unpinned files go back to `blobs/`, pinned ones move in (hard link on the same filesystem, else copy + fsync + rename, then the shared copy is removed under its lock). With `datasets`, only if `stores/<name>` is a separate mount; the mirror never creates it. Readers look in `blobs/` first, then in the stores; downloads only ever go to `blobs/`. Every 5 minutes each node also settles projects not syncing anywhere and empties stores of deleted projects. The host-side `hf-mirror zfs sync` (`src/zfs.rs`) creates the datasets, keeps `refquota` in line with the quota and snapshots after each finished run (see [zfs.md](zfs.md#per-project-datasets));
7. writes `state.json` (also at the start, so other nodes see `running`; if the lock is gone they report `interrupted`).

The scheduler checks every 30 s on each node. When a project's window is open and `state.json` doesn't record this window yet, it takes the lock, re-checks, records the window and starts. A window therefore runs at most once, even with several nodes, and a node that was down when the window opened still starts it while it is open. Windows use the server's local time (`TZ`); a window like `22:00-04:00` crosses midnight.

**Pins** are what eviction must keep: `Projects::pinned()` returns every etag in `pins.json` whose repo is still listed in its project, so removing a repo from a project (or deleting the project) releases its files without touching the blobs.

While a sync runs, every fetched file is also appended to `pins.json`'s `pending` list (flushed every 10 s), so eviction can't remove it before the sync ends; the end of the sync folds them into the repo entries and clears the list. Pending entries only count while the project's `sync.lock` lease is alive, and the next sync clears what a dead one left behind.

## Eviction

With `max_cache_size` or `max_idle` set, `src/evict.rs` runs a pass every minute on each node (skipped as described below). A pass takes `meta/evict.lock` (lease), so only one node evicts at a time, then:

1. scans `blobs/` and `xet/xorbs/<xx>/<xorb>/`: complete blobs, XET ranges and their `.part` files. Usage counts all of them; an XET range counts with its `.hashes` and `.verified` siblings, and is deleted with them as one unit. `xet/recon`, `xet/bind` and `xet/secret` are small metadata and never deleted;
2. with `max_idle`: deletes `.part` files with no live lock that nobody has written for 24 h, then every unpinned blob and XET range whose mtime is older than `max_idle`, under its `.lock` lease with the mtime checked again first, whatever the usage;
3. if usage is (still) over the limit: deletes `.part` files with no live lock that nobody has written for 24 h, then sorts unpinned blobs and XET ranges together by mtime and deletes the oldest until usage is under 90% of the limit. Each one is deleted while holding its `.lock` lease (a live lock skips it; a stale one left by a crash is taken over), with its mtime checked again first, and blobs used in the last 10 minutes are kept (the check allows for the 5-minute touch interval).

**Skipped scans.** Scanning stats every cached file, which is slow on NFS once there are many XET ranges. After a pass, a node estimates usage as "what the pass left + bytes this node has written into downloads since, finished or not" and skips the next passes while that stays under 90% of the limit, for at most 10 minutes (other nodes' downloads aren't in its estimate). With `max_idle` and no size limit, a node scans once an hour (idle files can't appear faster than that matters). `POST /_mirror/evict` always runs a full pass.

**Last used = mtime.** `atime` is usually off (and is off in the recommended ZFS setup), so the mirror bumps a blob's (or XET range's) mtime itself when it serves it or a prefetch finds it cached, at most every 5 minutes per blob, and again every 5 minutes during a long transfer. When the mtime is old, the bump happens under the blob's `.lock` lease, the one eviction takes, so a node never starts reading (or pins) a blob another node is deleting at that moment. A freshly downloaded blob's mtime is its download time. Nothing else depends on blob mtimes (integrity is the content hash, and readers compare inode numbers).

**Why it's safe with in-flight work:**
- a download in progress is a `.part` plus a live `.lock`, never a candidate;
- a just-published blob is younger than the 10-minute grace period, so the request or prefetch that waited for it gets to open it;
- a client already streaming a blob keeps its open file handle on a local filesystem (the inode lives until closed). On NFS, the same node's client keeps it too (silly rename); a client on another node could see `ESTALE` if a blob it is streaming for more than the grace period is evicted under it, which needs a cache that is over its limit with nothing older to remove;
- if a request finds the blob gone between `HEAD` and `GET`, `open_blob` just downloads it again. Metadata is never evicted, so offline answers keep working for files that are still on disk.

Pinned bytes count toward the limit but are never removed. If they alone exceed it, the pass logs a warning and reports `over_limit`.

## Metrics

`src/metrics.rs` renders the Prometheus text format (0.0.4) by hand from atomics (`Relaxed`; no locks or allocation on the request path). Labels are small fixed sets (`source`, `kind`, `le`, `version`), never repo names or URLs, so cardinality is constant.

- **Upstream requests** all go through `Metrics::upstream(request)`: Hub `HEAD`s, `/api` proxying, file and XET range downloads (each attempt), XET tokens and reconstructions, admin listings and search. It records time to response headers in a fixed-bucket histogram (redirects followed by the download client are included) and counts connect/timeout/request failures and 4xx/5xx answers. A 4xx is often expected (a missing optional file is a 404), so it is a separate `kind`. Bodies that break off mid-download count as `body`, content failing its checksum or XET chunk parsing as `verify` (seen by `fetch_with_retries` through `Download::integrity_failures`).
- **Served bytes** are counted by wrapping the response body stream (`count_served`), so they are what was actually sent, not `Content-Length`. `source="upstream"` is a request that started while the object was still downloading (a miss); `"cache"` a complete blob or XET range.
- **Cache size gauges** need the disk, so they are never computed per scrape: a scrape recomputes them (`blob_stats_split` + `xet::stats`, in their own task, one at a time) only when they are older than a minute, and an eviction pass that deleted something marks them stale (bumping a generation, so a scan already running doesn't publish its pre-eviction view) and the next scrape rescans. They count complete objects only (`.part` files are not included), with the shared `blobs/` (eviction's scope, what `max_cache_size` covers) apart from project stores (`stores/<project>/blobs/`, `hfmirror_project_store_*`); XET bytes include each range's `.hashes`/`.verified` siblings, like eviction.
- **`metrics_listen`** builds a second router (`server::apps`) over the same state with only `/metrics` and `/health`, and the main router then drops `/metrics`. That listener skips the `Host` allowlist: it only serves read-only numbers, with no credentials, CORS or side effects for a DNS-rebinding page to abuse, and Prometheus scrapes by `IP:port` or a discovered name. Keep it on an internal interface or network.

## Out of scope (by design)

- Writing to the Hub (uploads, commits, PRs). Those go to `huggingface.co` directly.
- Serving the Hub website.
- Authentication of mirror users. Run it on a trusted network, or put a reverse proxy with auth in front.
