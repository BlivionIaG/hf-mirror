//! Client-side swarm: fetch a file as chunks from peers (and the master seed as
//! fallback), verify each shard, reassemble, and optionally re-serve as a peer.
//!
//! The client is deliberately thin and built on the existing `reqwest`/`axum`
//! stack. A node can act as:
//! - a downloader (`swarm_get`) that pulls shards from multiple sources, or
//! - a peer daemon (`run_daemon`) that serves the shards it already holds.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, Context};
use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use futures::stream::{FuturesUnordered, StreamExt};
use serde::Deserialize;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, Semaphore};
use tracing::{info, warn};

use crate::catalog::CatalogFile;
use crate::chunk::{self, Manifest};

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
}

#[derive(Debug, Default)]
pub struct DownloadStats {
    pub total_chunks: usize,
    pub total_bytes: u64,
    pub per_source: BTreeMap<String, u32>,
}

struct Source {
    id: String,
    base: String,
    have: HashSet<u32>,
}

/// Download a file from the swarm: manifest -> peers -> parallel verified chunk
/// fetch -> reassemble -> save to store (and optionally announce as a peer).
pub async fn swarm_get(opts: SwarmGetOptions) -> anyhow::Result<DownloadStats> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()?;

    let manifest = fetch_manifest(&client, &opts.master, &opts.params).await?;
    let manifest = Arc::new(manifest);
    let n = manifest.chunks.len() as u32;

    let peers = fetch_peers(&client, &opts.master, &opts.params, opts.self_id.as_deref()).await?;

    // Build source list: known peers plus the master as an all-chunks fallback.
    let mut sources: Vec<Source> = peers
        .into_iter()
        .filter(|p| !p.addr.is_empty())
        .map(|p| Source {
            id: p.peer_id,
            base: p.addr,
            have: p.have.into_iter().collect(),
        })
        .collect();
    sources.push(Source {
        id: "master".to_string(),
        base: opts.master.clone(),
        have: (0..n).collect(),
    });

    let master_idx = sources.len() - 1;

    // Assign each chunk to the least-loaded source that holds it (spreads load
    // across peers; master is used when no peer has the chunk).
    let mut load: Vec<u32> = vec![0; sources.len()];
    let mut assignments: Vec<(u32, usize)> = Vec::with_capacity(n as usize);
    for c in &manifest.chunks {
        let candidate = sources
            .iter()
            .enumerate()
            .filter(|(_, s)| s.have.contains(&c.index))
            .min_by_key(|(i, _)| load[*i])
            .map(|(i, _)| i)
            .unwrap_or(master_idx);
        load[candidate] += 1;
        assignments.push((c.index, candidate));
    }

    // Preallocate the assembly file.
    let assembly = opts.store.join(".partial");
    if let Some(parent) = assembly.parent() {
        tokio::fs::create_dir_all(parent).await.ok();
    }
    let file = tokio::fs::File::create(&assembly).await?;
    file.set_len(manifest.size).await?;
    let file = Arc::new(Mutex::new(file));

    let source_bases: Vec<(String, String)> = sources
        .iter()
        .map(|s| (s.id.clone(), s.base.clone()))
        .collect();
    let master_base = opts.master.clone();

    let sem = Arc::new(Semaphore::new(opts.concurrency.max(1)));
    let mut futs = FuturesUnordered::new();

    for (index, src_idx) in assignments {
        let client = client.clone();
        let manifest = manifest.clone();
        let params = opts.params.clone();
        let (src_id, src_base) = source_bases[src_idx].clone();
        let master_base = master_base.clone();
        let sem = sem.clone();
        futs.push(async move {
            let _permit = sem.acquire().await.unwrap();
            let info = &manifest.chunks[index as usize];
            // Try the assigned source, then fall back to the master seed.
            match fetch_and_verify(&client, &src_base, &params, index, &info.hash).await {
                Ok(bytes) => Ok((index, src_id, bytes)),
                Err(e) => {
                    warn!(
                        "chunk {} from {} failed ({}); falling back to master",
                        index, src_id, e
                    );
                    let bytes =
                        fetch_and_verify(&client, &master_base, &params, index, &info.hash).await?;
                    Ok::<_, anyhow::Error>((index, "master".to_string(), bytes))
                }
            }
        });
    }

    let mut stats = DownloadStats {
        total_chunks: n as usize,
        total_bytes: manifest.size,
        ..Default::default()
    };

    while let Some(result) = futs.next().await {
        let (index, src_id, bytes) = result?;
        let offset = manifest.chunks[index as usize].offset;
        {
            let mut f = file.lock().await;
            f.seek(std::io::SeekFrom::Start(offset)).await?;
            f.write_all(&bytes).await?;
        }
        *stats.per_source.entry(src_id).or_insert(0) += 1;
    }

    {
        let mut f = file.lock().await;
        f.flush().await?;
    }

    // Save into the local store so this node can serve as a peer.
    save_object(&opts.store, &manifest, &assembly).await?;
    tokio::fs::remove_file(&assembly).await.ok();

    if let Some(out) = &opts.out {
        if let Some(parent) = out.parent() {
            tokio::fs::create_dir_all(parent).await.ok();
        }
        tokio::fs::copy(data_path(&opts.store, &content_key(&opts.params)), out).await?;
    }

    // Announce that we now hold the whole file, so future peers can pull from us.
    if let (Some(id), Some(addr)) = (opts.self_id, opts.self_addr) {
        let have: Vec<u32> = (0..n).collect();
        announce(&client, &opts.master, &opts.params, &id, &addr, &have).await?;
        info!(
            "announced {} chunks of {} to master as {}",
            n,
            content_key(&opts.params),
            id
        );
    }

    Ok(stats)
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
// Local object store (per-file: data.bin + manifest.json)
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

async fn save_object(store: &Path, manifest: &Manifest, assembled: &Path) -> anyhow::Result<()> {
    let dir = object_dir(store, &manifest.key);
    tokio::fs::create_dir_all(&dir).await?;
    tokio::fs::copy(assembled, dir.join("data.bin")).await?;
    let json = serde_json::to_vec_pretty(manifest)?;
    tokio::fs::write(dir.join("manifest.json"), json).await?;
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

// --------------------------------------------------------------------------
// Peer daemon: serve the chunks this node holds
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

    match chunk::read_chunk(&data_path(&state.store, &key), info).await {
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
    match load_manifest(&state.store, &key) {
        Some(m) => {
            let have: Vec<u32> = (0..m.chunks.len() as u32).collect();
            Json(have).into_response()
        }
        None => Json(Vec::<u32>::new()).into_response(),
    }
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

/// Run the peer daemon: announce everything we already hold, then serve it.
pub async fn run_daemon(
    listen: std::net::SocketAddr,
    advertise: String,
    master: String,
    store: PathBuf,
) -> anyhow::Result<()> {
    let client = reqwest::Client::new();

    // Announce all locally-held objects to the master tracker.
    for manifest in list_manifests(&store) {
        let params = FileParams::new(
            manifest.repo.clone(),
            manifest.file.clone(),
            Some(manifest.repo_type.clone()),
            Some(manifest.revision.clone()),
        );
        let have: Vec<u32> = (0..manifest.chunks.len() as u32).collect();
        let peer_id = advertise.clone();
        if let Err(e) = announce(&client, &master, &params, &peer_id, &advertise, &have).await {
            warn!("daemon announce failed for {}: {}", manifest.key, e);
        } else {
            info!(
                "announced {} ({} chunks) to master",
                manifest.key,
                have.len()
            );
        }
    }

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

/// Search models via the mirror's proxy to Hugging Face's search API. This is a
/// thin wrapper today; richer autocompletion is a planned follow-up.
pub async fn search(master: &str, query: &str, limit: u32) -> anyhow::Result<Vec<String>> {
    let client = reqwest::Client::new();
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
