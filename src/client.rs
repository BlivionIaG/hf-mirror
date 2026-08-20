//! Client-side swarm: fetch a file as chunks from peers (and the master seed as
//! fallback), verify each shard, reassemble, and re-serve as a peer.
//!
//! Built on the existing `reqwest`/`axum` stack. A node can act as:
//! - a downloader (`swarm_get`) that pulls shards from multiple sources, or
//! - a peer daemon (`run_daemon`) that serves the shards it already holds.
//!
//! The local object store is partial-aware: each object is a sparse `data.bin`
//! plus a `have.json` bitset of which chunks are present, so a peer can hold and
//! serve part of a file, and an interrupted download can resume.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::Deserialize;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::catalog::CatalogFile;
use crate::chunk::{self, ChunkInfo, Manifest};

/// A peer is skipped for a chunk after this many failures during one download.
const PEER_FAIL_THRESHOLD: u32 = 2;
/// How often a running daemon re-announces its holdings (must be < tracker TTL).
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(45);

/// Identity of a logical file, mirrored across all swarm requests.
#[derive(Clone, Debug)]
pub struct FileParams {
    pub repo: String,
    pub file: String,
    pub repo_type: String,
    pub revision: String,
}

impl FileParams {
    pub fn new(
        repo: String,
        file: String,
        repo_type: Option<String>,
        revision: Option<String>,
    ) -> Self {
        Self {
            repo,
            file,
            repo_type: repo_type.unwrap_or_else(|| "model".to_string()),
            revision: revision.unwrap_or_else(|| "main".to_string()),
        }
    }

    fn query(&self) -> Vec<(&'static str, String)> {
        vec![
            ("repo", self.repo.clone()),
            ("file", self.file.clone()),
            ("repo_type", self.repo_type.clone()),
            ("revision", self.revision.clone()),
        ]
    }
}

fn content_key(p: &FileParams) -> String {
    chunk::content_key(&p.repo_type, &p.repo, &p.revision, &p.file)
}

fn params_from_manifest(m: &Manifest) -> FileParams {
    FileParams::new(
        m.repo.clone(),
        m.file.clone(),
        Some(m.repo_type.clone()),
        Some(m.revision.clone()),
    )
}

/// Append URL-encoded query pairs to a base URL.
fn with_query(base: &str, pairs: &[(&str, String)]) -> String {
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in pairs {
        ser.append_pair(k, v);
    }
    format!("{}?{}", base, ser.finish())
}

pub struct SwarmGetOptions {
    pub master: String,
    pub params: FileParams,
    pub store: PathBuf,
    pub out: Option<PathBuf>,
    pub concurrency: usize,
    pub self_id: Option<String>,
    pub self_addr: Option<String>,
    /// Per-chunk fetch timeout. A source that is too slow (or hung) is failed
    /// and the chunk is retried from another source, mitigating a slow tail.
    pub chunk_timeout: Duration,
}

#[derive(Debug, Default)]
pub struct DownloadStats {
    pub total_chunks: usize,
    pub total_bytes: u64,
    /// Chunks fetched this run, by source id. Chunks already present (resume)
    /// are not counted.
    pub per_source: BTreeMap<String, u32>,
    /// Chunks that were already in the local store before this run.
    pub already_present: usize,
}

struct Source {
    id: String,
    base: String,
    have: HashSet<u32>,
    is_master: bool,
}

/// Shared scheduler state: per-source in-flight load and failure counts.
struct Sched {
    load: Vec<u32>,
    fails: Vec<u32>,
}

impl Sched {
    /// Pick the best source for `index`. Prefer a healthy peer that holds the
    /// chunk (least-loaded first) to offload the master; only fall back to the
    /// master seed when no healthy peer can serve it. `exclude` holds sources
    /// already tried for this chunk.
    fn select(
        &mut self,
        sources: &[Source],
        index: u32,
        exclude: &HashSet<usize>,
    ) -> Option<usize> {
        let eligible = |i: usize, s: &Source| {
            !exclude.contains(&i) && s.have.contains(&index) && self.fails[i] < PEER_FAIL_THRESHOLD
        };

        // First choice: a peer (non-master). Fallback: the master seed.
        let peer = sources
            .iter()
            .enumerate()
            .filter(|(i, s)| !s.is_master && eligible(*i, s))
            .min_by_key(|(i, _)| self.load[*i])
            .map(|(i, _)| i);
        let chosen = peer.or_else(|| {
            sources
                .iter()
                .enumerate()
                .filter(|(i, s)| s.is_master && eligible(*i, s))
                .min_by_key(|(i, _)| self.load[*i])
                .map(|(i, _)| i)
        });

        if let Some(i) = chosen {
            self.load[i] += 1;
        }
        chosen
    }
}

/// Download a file from the swarm: manifest -> peers -> parallel verified chunk
/// fetch (rarest-first, multi-source, resumable) -> save to store (and announce).
pub async fn swarm_get(opts: SwarmGetOptions) -> anyhow::Result<DownloadStats> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        .build()?;

    let manifest = fetch_manifest(&client, &opts.master, &opts.params).await?;
    let manifest = Arc::new(manifest);
    let n = manifest.chunks.len() as u32;
    let key = content_key(&opts.params);

    // Resume: keep chunks we already have.
    prepare_store(&opts.store, &manifest).await?;
    let existing = load_have(&opts.store, &key);

    let peers = fetch_peers(&client, &opts.master, &opts.params, opts.self_id.as_deref()).await?;

    let mut sources: Vec<Source> = peers
        .into_iter()
        .filter(|p| !p.addr.is_empty())
        .map(|p| Source {
            id: p.peer_id,
            base: p.addr,
            have: p.have.into_iter().collect(),
            is_master: false,
        })
        .collect();
    sources.push(Source {
        id: "master".to_string(),
        base: opts.master.clone(),
        have: (0..n).collect(),
        is_master: true,
    });
    let sources = Arc::new(sources);

    // Rarest-first: fetch chunks that few peers have before common ones.
    let mut needed: Vec<u32> = (0..n).filter(|i| !existing.contains(i)).collect();
    needed.sort_by_key(|i| {
        let availability = sources
            .iter()
            .filter(|s| !s.is_master && s.have.contains(i))
            .count();
        (availability, *i)
    });

    let queue = Arc::new(Mutex::new(VecDeque::from(needed.clone())));
    let sched = Arc::new(Mutex::new(Sched {
        load: vec![0; sources.len()],
        fails: vec![0; sources.len()],
    }));
    let have = Arc::new(Mutex::new(existing.clone()));
    let stats_sources = Arc::new(Mutex::new(BTreeMap::<String, u32>::new()));

    let worker_count = opts.concurrency.max(1).min(needed.len().max(1));
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..worker_count {
        let client = client.clone();
        let manifest = manifest.clone();
        let params = opts.params.clone();
        let store = opts.store.clone();
        let key = key.clone();
        let queue = queue.clone();
        let sched = sched.clone();
        let sources = sources.clone();
        let have = have.clone();
        let stats_sources = stats_sources.clone();
        let chunk_timeout = opts.chunk_timeout;
        workers.spawn(async move {
            loop {
                let index = { queue.lock().await.pop_front() };
                let Some(index) = index else { break };
                let info = &manifest.chunks[index as usize];

                let mut tried: HashSet<usize> = HashSet::new();
                loop {
                    let src_idx = { sched.lock().await.select(&sources, index, &tried) };
                    let Some(src_idx) = src_idx else {
                        return Err(anyhow!("no source has chunk {index}"));
                    };
                    let src = &sources[src_idx];
                    let fetch = fetch_and_verify(&client, &src.base, &params, index, &info.hash);
                    let result = match tokio::time::timeout(chunk_timeout, fetch).await {
                        Ok(r) => r,
                        Err(_) => Err(anyhow!("timeout after {:?}", chunk_timeout)),
                    };
                    match result {
                        Ok(bytes) => {
                            write_chunk_to_store(&store, &manifest, index, &bytes).await?;
                            {
                                let mut h = have.lock().await;
                                h.insert(index);
                                save_have(&store, &key, &h).await?;
                            }
                            *stats_sources
                                .lock()
                                .await
                                .entry(src.id.clone())
                                .or_insert(0) += 1;
                            break;
                        }
                        Err(e) => {
                            warn!("chunk {} from {} failed: {}", index, src.id, e);
                            sched.lock().await.fails[src_idx] += 1;
                            tried.insert(src_idx);
                        }
                    }
                }
            }
            Ok::<(), anyhow::Error>(())
        });
    }

    while let Some(joined) = workers.join_next().await {
        joined.context("swarm worker panicked")??;
    }

    // Every chunk must be present now.
    let final_have = have.lock().await.clone();
    if final_have.len() != n as usize {
        return Err(anyhow!(
            "incomplete download: have {}/{} chunks",
            final_have.len(),
            n
        ));
    }

    if let Some(out) = &opts.out {
        if let Some(parent) = out.parent() {
            tokio::fs::create_dir_all(parent).await.ok();
        }
        tokio::fs::copy(data_path(&opts.store, &key), out).await?;
    }

    if let (Some(id), Some(addr)) = (opts.self_id, opts.self_addr) {
        let have_vec: Vec<u32> = (0..n).collect();
        announce(&client, &opts.master, &opts.params, &id, &addr, &have_vec).await?;
        info!("announced {} chunks of {} to master as {}", n, key, id);
    }

    let per_source = stats_sources.lock().await.clone();
    Ok(DownloadStats {
        total_chunks: n as usize,
        total_bytes: manifest.size,
        per_source,
        already_present: existing.len(),
    })
}

async fn fetch_manifest(
    client: &reqwest::Client,
    master: &str,
    params: &FileParams,
) -> anyhow::Result<Manifest> {
    let url = format!("{}/_swarm/manifest", master.trim_end_matches('/'));
    let resp = client
        .get(with_query(&url, &params.query()))
        .send()
        .await
        .context("requesting manifest")?;
    if !resp.status().is_success() {
        return Err(anyhow!("manifest request failed: HTTP {}", resp.status()));
    }
    Ok(resp.json::<Manifest>().await?)
}

async fn fetch_peers(
    client: &reqwest::Client,
    master: &str,
    params: &FileParams,
    exclude: Option<&str>,
) -> anyhow::Result<Vec<crate::swarm::PeerInfo>> {
    let url = format!("{}/_swarm/peers", master.trim_end_matches('/'));
    let mut query = params.query();
    if let Some(id) = exclude {
        query.push(("exclude", id.to_string()));
    }
    let resp = client.get(with_query(&url, &query)).send().await?;
    if !resp.status().is_success() {
        return Ok(Vec::new());
    }
    Ok(resp.json::<Vec<crate::swarm::PeerInfo>>().await?)
}

async fn fetch_and_verify(
    client: &reqwest::Client,
    base: &str,
    params: &FileParams,
    index: u32,
    expected_hash: &str,
) -> anyhow::Result<Vec<u8>> {
    let url = format!("{}/_swarm/chunk", base.trim_end_matches('/'));
    let mut query = params.query();
    query.push(("index", index.to_string()));
    let resp = client.get(with_query(&url, &query)).send().await?;
    if !resp.status().is_success() {
        return Err(anyhow!("HTTP {}", resp.status()));
    }
    let bytes = resp.bytes().await?.to_vec();
    if !chunk::verify_chunk(&bytes, expected_hash) {
        return Err(anyhow!("chunk {} hash mismatch", index));
    }
    Ok(bytes)
}

async fn announce(
    client: &reqwest::Client,
    master: &str,
    params: &FileParams,
    peer_id: &str,
    addr: &str,
    have: &[u32],
) -> anyhow::Result<()> {
    let url = format!("{}/_swarm/announce", master.trim_end_matches('/'));
    let resp = client
        .post(with_query(&url, &params.query()))
        .json(&serde_json::json!({
            "peer_id": peer_id,
            "addr": addr,
            "have": have,
        }))
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(anyhow!("announce failed: HTTP {}", resp.status()));
    }
    Ok(())
}

// --------------------------------------------------------------------------
// Local object store: sparse data.bin + have.json + manifest.json (partial-aware)
// --------------------------------------------------------------------------

fn object_dir(store: &Path, key: &str) -> PathBuf {
    store
        .join("objects")
        .join(blake3::hash(key.as_bytes()).to_hex().to_string())
}

fn data_path(store: &Path, key: &str) -> PathBuf {
    object_dir(store, key).join("data.bin")
}

fn manifest_path(store: &Path, key: &str) -> PathBuf {
    object_dir(store, key).join("manifest.json")
}

fn have_path(store: &Path, key: &str) -> PathBuf {
    object_dir(store, key).join("have.json")
}

/// Ensure the object dir exists, the manifest is written, and `data.bin` is
/// allocated to the full size (sparse). Existing data is preserved (resume).
async fn prepare_store(store: &Path, manifest: &Manifest) -> anyhow::Result<()> {
    let dir = object_dir(store, &manifest.key);
    tokio::fs::create_dir_all(&dir).await?;
    tokio::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(manifest)?,
    )
    .await?;
    let data = dir.join("data.bin");
    if !data.exists() {
        let f = tokio::fs::File::create(&data).await?;
        f.set_len(manifest.size).await?;
    }
    Ok(())
}

async fn write_chunk_to_store(
    store: &Path,
    manifest: &Manifest,
    index: u32,
    bytes: &[u8],
) -> anyhow::Result<()> {
    let path = data_path(store, &manifest.key);
    let mut f = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .await?;
    f.seek(std::io::SeekFrom::Start(
        manifest.chunks[index as usize].offset,
    ))
    .await?;
    f.write_all(bytes).await?;
    f.flush().await?;
    Ok(())
}

fn load_have(store: &Path, key: &str) -> HashSet<u32> {
    std::fs::read(have_path(store, key))
        .ok()
        .and_then(|d| serde_json::from_slice::<Vec<u32>>(&d).ok())
        .map(|v| v.into_iter().collect())
        .unwrap_or_default()
}

async fn save_have(store: &Path, key: &str, have: &HashSet<u32>) -> anyhow::Result<()> {
    let mut v: Vec<u32> = have.iter().copied().collect();
    v.sort_unstable();
    tokio::fs::write(have_path(store, key), serde_json::to_vec(&v)?).await?;
    Ok(())
}

fn load_manifest(store: &Path, key: &str) -> Option<Manifest> {
    let data = std::fs::read(manifest_path(store, key)).ok()?;
    serde_json::from_slice(&data).ok()
}

fn list_manifests(store: &Path) -> Vec<Manifest> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(store.join("objects")) else {
        return out;
    };
    for entry in entries.flatten() {
        let mpath = entry.path().join("manifest.json");
        if let Ok(data) = std::fs::read(&mpath) {
            if let Ok(m) = serde_json::from_slice::<Manifest>(&data) {
                out.push(m);
            }
        }
    }
    out
}

/// Seed a (possibly partial) object into a store. Useful for tests and for
/// pre-populating a peer. `chunks` are `(index, bytes)` pairs to store.
#[allow(dead_code)]
pub async fn seed_object(
    store: &Path,
    manifest: &Manifest,
    chunks: &[(u32, Vec<u8>)],
) -> anyhow::Result<()> {
    prepare_store(store, manifest).await?;
    let mut have = load_have(store, &manifest.key);
    for (index, bytes) in chunks {
        write_chunk_to_store(store, manifest, *index, bytes).await?;
        have.insert(*index);
    }
    save_have(store, &manifest.key, &have).await?;
    Ok(())
}

// --------------------------------------------------------------------------
// Peer daemon: serve the chunks this node holds (partial-aware)
// --------------------------------------------------------------------------

#[derive(Clone)]
struct DaemonState {
    store: Arc<PathBuf>,
}

#[derive(Deserialize)]
struct DaemonFileQuery {
    repo: String,
    file: String,
    #[serde(default)]
    repo_type: Option<String>,
    #[serde(default)]
    revision: Option<String>,
}

impl DaemonFileQuery {
    fn params(self) -> FileParams {
        FileParams::new(self.repo, self.file, self.repo_type, self.revision)
    }
}

#[derive(Deserialize)]
struct DaemonChunkQuery {
    #[serde(flatten)]
    file: DaemonFileQuery,
    index: u32,
}

/// Build the peer daemon router. Exposed for integration testing.
pub fn daemon_router(store: PathBuf) -> Router {
    let state = DaemonState {
        store: Arc::new(store),
    };
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/_hf/catalog", get(daemon_catalog))
        .route("/_swarm/have", get(daemon_have))
        .route("/_swarm/chunk", get(daemon_chunk))
        .with_state(state)
}

async fn daemon_chunk(
    State(state): State<DaemonState>,
    Query(params): Query<DaemonChunkQuery>,
) -> Response {
    let index = params.index;
    let fp = params.file.params();
    let key = content_key(&fp);

    let Some(manifest) = load_manifest(&state.store, &key) else {
        return (StatusCode::NOT_FOUND, "not held").into_response();
    };
    let Some(info) = manifest.chunks.get(index as usize) else {
        return (StatusCode::RANGE_NOT_SATISFIABLE, "index out of range").into_response();
    };
    // Partial-aware: only serve chunks we actually hold.
    if !load_have(&state.store, &key).contains(&index) {
        return (StatusCode::NOT_FOUND, "chunk not held").into_response();
    }

    let info = ChunkInfo {
        index: info.index,
        offset: info.offset,
        size: info.size,
        hash: info.hash.clone(),
    };
    match chunk::read_chunk(&data_path(&state.store, &key), &info).await {
        Ok(bytes) => {
            let hash = blake3::hash(&bytes).to_hex().to_string();
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header("x-chunk-hash", hash)
                .body(Body::from(bytes))
                .unwrap_or_else(|_| {
                    (StatusCode::INTERNAL_SERVER_ERROR, "build error").into_response()
                })
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("read error: {e}"),
        )
            .into_response(),
    }
}

async fn daemon_have(
    State(state): State<DaemonState>,
    Query(params): Query<DaemonFileQuery>,
) -> Response {
    let key = content_key(&params.params());
    let mut have: Vec<u32> = load_have(&state.store, &key).into_iter().collect();
    have.sort_unstable();
    Json(have).into_response()
}

async fn daemon_catalog(State(state): State<DaemonState>) -> Response {
    let files: Vec<CatalogFile> = list_manifests(&state.store)
        .into_iter()
        .map(|m| CatalogFile {
            repo: m.repo,
            repo_type: m.repo_type,
            revision: m.revision,
            file: m.file,
            size: m.size,
        })
        .collect();
    Json(files).into_response()
}

/// Announce every locally-held object (with its current partial have-set) to the
/// master tracker. Returns the number of objects announced.
pub async fn announce_local(
    client: &reqwest::Client,
    store: &Path,
    master: &str,
    advertise: &str,
) -> usize {
    let mut announced = 0;
    for manifest in list_manifests(store) {
        let mut have: Vec<u32> = load_have(store, &manifest.key).into_iter().collect();
        have.sort_unstable();
        if have.is_empty() {
            continue;
        }
        let params = params_from_manifest(&manifest);
        if let Err(e) = announce(client, master, &params, advertise, advertise, &have).await {
            warn!("daemon announce failed for {}: {}", manifest.key, e);
        } else {
            announced += 1;
            info!(
                "announced {} ({}/{} chunks) to master",
                manifest.key,
                have.len(),
                manifest.chunks.len()
            );
        }
    }
    announced
}

/// Run the peer daemon: periodically announce holdings, and serve chunks.
pub async fn run_daemon(
    listen: std::net::SocketAddr,
    advertise: String,
    master: String,
    store: PathBuf,
) -> anyhow::Result<()> {
    // Background keepalive: re-announce before the tracker's peer TTL expires.
    let ka_store = store.clone();
    let ka_master = master.clone();
    let ka_advertise = advertise.clone();
    tokio::spawn(async move {
        let client = reqwest::Client::new();
        loop {
            announce_local(&client, &ka_store, &ka_master, &ka_advertise).await;
            tokio::time::sleep(KEEPALIVE_INTERVAL).await;
        }
    });

    let app = daemon_router(store);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    info!(
        "peer daemon listening on {} (advertising {})",
        listen, advertise
    );
    axum::serve(listener, app).await?;
    Ok(())
}

// --------------------------------------------------------------------------
// Read-only client helpers: catalog + search
// --------------------------------------------------------------------------

pub async fn fetch_catalog(master: &str) -> anyhow::Result<Vec<CatalogFile>> {
    let client = reqwest::Client::new();
    let url = format!("{}/_hf/catalog", master.trim_end_matches('/'));
    let resp = client.get(&url).send().await?;
    if !resp.status().is_success() {
        return Err(anyhow!("catalog request failed: HTTP {}", resp.status()));
    }
    Ok(resp.json::<Vec<CatalogFile>>().await?)
}

fn repo_type_segment(repo_type: &str) -> &'static str {
    match repo_type {
        "dataset" | "datasets" => "datasets",
        "space" | "spaces" => "spaces",
        _ => "models",
    }
}

/// Fetch a repo's file tree (path + size) via the mirror's proxy to the Hub
/// `/api/.../tree/<revision>` endpoint.
async fn fetch_tree(
    master: &str,
    repo: &str,
    repo_type: &str,
    revision: &str,
) -> anyhow::Result<Vec<(String, Option<u64>)>> {
    let client = reqwest::Client::new();
    let url = format!(
        "{}/api/{}/{}/tree/{}",
        master.trim_end_matches('/'),
        repo_type_segment(repo_type),
        repo,
        revision
    );
    let resp = client
        .get(with_query(&url, &[("recursive", "true".to_string())]))
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(anyhow!("tree request failed: HTTP {}", resp.status()));
    }
    let items = resp.json::<Vec<serde_json::Value>>().await?;
    Ok(items
        .iter()
        .filter(|v| v.get("type").and_then(|t| t.as_str()) == Some("file"))
        .filter_map(|v| {
            v.get("path")
                .and_then(|p| p.as_str())
                .map(|p| (p.to_string(), v.get("size").and_then(|s| s.as_u64())))
        })
        .collect())
}

/// Find the quantization options (GGUF levels, AWQ/GPTQ/EXL2 weights) available
/// in a repo, using the mirror as a proxy to the Hub.
pub async fn find_quants(
    master: &str,
    repo: &str,
    repo_type: &str,
    revision: &str,
) -> anyhow::Result<Vec<crate::quant::QuantFile>> {
    let files = fetch_tree(master, repo, repo_type, revision).await?;
    Ok(crate::quant::quant_files(repo, &files))
}

/// Merge locally-cached matches with remote (HF) results: local first, then
/// remote, de-duplicated while preserving order, truncated to `limit`.
pub fn merge_search_results(local: Vec<String>, remote: Vec<String>, limit: usize) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for id in local.into_iter().chain(remote.into_iter()) {
        if seen.insert(id.clone()) {
            out.push(id);
            if out.len() >= limit {
                break;
            }
        }
    }
    out
}

async fn search_remote(
    client: &reqwest::Client,
    master: &str,
    query: &str,
    limit: u32,
) -> anyhow::Result<Vec<String>> {
    let url = format!("{}/api/models", master.trim_end_matches('/'));
    let resp = client
        .get(with_query(
            &url,
            &[("search", query.to_string()), ("limit", limit.to_string())],
        ))
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(anyhow!("search request failed: HTTP {}", resp.status()));
    }
    let items = resp.json::<Vec<serde_json::Value>>().await?;
    Ok(items
        .into_iter()
        .filter_map(|v| {
            v.get("id")
                .or_else(|| v.get("modelId"))
                .and_then(|id| id.as_str())
                .map(|s| s.to_string())
        })
        .collect())
}

/// Search for models: matches from the mirror's local catalog are shown first
/// (available offline / already cached), then blended with Hugging Face results
/// unless `local_only`.
pub async fn search(
    master: &str,
    query: &str,
    limit: u32,
    local_only: bool,
) -> anyhow::Result<Vec<String>> {
    let client = reqwest::Client::new();

    let needle = query.to_lowercase();
    let mut local: Vec<String> = fetch_catalog(master)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|c| c.repo.to_lowercase().contains(&needle))
        .map(|c| c.repo)
        .collect();
    local.sort();
    local.dedup();

    let remote = if local_only {
        Vec::new()
    } else {
        search_remote(&client, master, query, limit)
            .await
            .unwrap_or_default()
    };

    Ok(merge_search_results(local, remote, limit as usize))
}

/// A search result annotated with model scores when a confident match exists.
#[derive(Debug, Clone, PartialEq)]
pub struct AnnotatedResult {
    pub repo: String,
    pub intelligence: Option<f64>,
    pub agentic: Option<f64>,
}

/// Run a search and annotate each result repo with Intelligence/Agentic scores
/// from Artificial Analysis (matched heuristically by name). If the scores fetch
/// fails (e.g. missing key), results are returned unannotated.
pub async fn search_with_scores(
    master: &str,
    query: &str,
    limit: u32,
    local_only: bool,
    scores_base: &str,
    api_key: &str,
) -> anyhow::Result<Vec<AnnotatedResult>> {
    let repos = search(master, query, limit, local_only).await?;
    let models = crate::scores::fetch_scores(scores_base, api_key)
        .await
        .unwrap_or_default();

    Ok(repos
        .into_iter()
        .map(|repo| {
            let matched =
                crate::scores::match_model(&crate::scores::query_from_repo(&repo), &models);
            AnnotatedResult {
                repo,
                intelligence: matched.and_then(|m| m.intelligence),
                agentic: matched.and_then(|m| m.agentic),
            }
        })
        .collect())
}

/// Match quality for autocomplete ranking (lower is better).
fn autocomplete_score(query_lc: &str, candidate: &str) -> Option<u8> {
    let cand_lc = candidate.to_lowercase();
    let name_lc = cand_lc.rsplit('/').next().unwrap_or(&cand_lc);
    if cand_lc == query_lc || name_lc == query_lc {
        Some(0) // exact
    } else if cand_lc.starts_with(query_lc) || name_lc.starts_with(query_lc) {
        Some(1) // prefix
    } else if cand_lc.contains(query_lc) {
        Some(2) // substring
    } else {
        None // no match
    }
}

/// Rank candidate repo ids for typeahead: exact matches first, then prefix, then
/// substring; ties broken alphabetically. Non-matches are dropped, duplicates
/// removed, and the result is truncated to `limit`.
pub fn rank_autocomplete(query: &str, candidates: Vec<String>, limit: usize) -> Vec<String> {
    let query_lc = query.to_lowercase();
    let mut scored: Vec<(u8, String)> = candidates
        .into_iter()
        .filter_map(|c| autocomplete_score(&query_lc, &c).map(|s| (s, c)))
        .collect();
    scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (_, id) in scored {
        if seen.insert(id.clone()) {
            out.push(id);
            if out.len() >= limit {
                break;
            }
        }
    }
    out
}

/// Typeahead autocomplete over repo ids: blends the mirror's local catalog with
/// Hugging Face results (unless `local_only`) and ranks them for prefix-style
/// completion. Locally-cached repos are preferred on ties.
pub async fn autocomplete(
    master: &str,
    query: &str,
    limit: u32,
    local_only: bool,
) -> anyhow::Result<Vec<String>> {
    let client = reqwest::Client::new();

    let mut candidates: Vec<String> = fetch_catalog(master)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|c| c.repo)
        .collect();

    if !local_only {
        candidates.extend(
            search_remote(&client, master, query, limit)
                .await
                .unwrap_or_default(),
        );
    }

    Ok(rank_autocomplete(query, candidates, limit as usize))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_prefers_local_and_dedups() {
        let local = vec!["org/a".to_string(), "org/b".to_string()];
        let remote = vec!["org/b".to_string(), "org/c".to_string()];
        let merged = merge_search_results(local, remote, 10);
        assert_eq!(merged, vec!["org/a", "org/b", "org/c"]);
    }

    #[test]
    fn merge_respects_limit() {
        let local = vec!["a".to_string(), "b".to_string()];
        let remote = vec!["c".to_string(), "d".to_string()];
        assert_eq!(merge_search_results(local, remote, 3), vec!["a", "b", "c"]);
    }

    #[test]
    fn autocomplete_ranks_exact_then_prefix_then_substring() {
        let candidates = vec![
            "meta-llama/Llama-2-7b".to_string(), // substring "llama"
            "llama/base".to_string(),            // prefix "llama"
            "llama".to_string(),                 // exact "llama"
            "org/unrelated".to_string(),         // no match -> dropped
        ];
        let ranked = rank_autocomplete("llama", candidates, 10);
        assert_eq!(ranked, vec!["llama", "llama/base", "meta-llama/Llama-2-7b"]);
    }

    #[test]
    fn autocomplete_matches_name_prefix_case_insensitive() {
        let candidates = vec![
            "microsoft/Phi-4".to_string(),
            "microsoft/phi-3".to_string(),
            "google/gemma".to_string(),
        ];
        // Query matches the name part (after '/') case-insensitively.
        let ranked = rank_autocomplete("PHI", candidates, 10);
        assert_eq!(ranked, vec!["microsoft/Phi-4", "microsoft/phi-3"]);
    }

    #[test]
    fn autocomplete_respects_limit() {
        let candidates = vec!["a/x".to_string(), "a/y".to_string(), "a/z".to_string()];
        assert_eq!(rank_autocomplete("a", candidates, 2), vec!["a/x", "a/y"]);
    }
}
