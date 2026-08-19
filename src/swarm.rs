//! Master-side swarm: a tracker (who has which chunks) plus a fallback seed
//! (serve any chunk from the master's own cache). Client nodes use these
//! endpoints to discover peers and fetch/verify shards.
//!
//! Endpoints (mounted under `/_swarm/*` when `swarm.enabled`):
//! - `GET  /_swarm/manifest` -> build/return the chunk manifest for a file
//! - `POST /_swarm/announce` -> a peer reports which chunks it holds
//! - `GET  /_swarm/peers`    -> list peers holding chunks for a file
//! - `GET  /_swarm/chunk`    -> master serves a single chunk (fallback seed)
//!
//! Access control is enforced by the shared middleware, which reads the `repo`
//! query parameter present on every swarm request.

use std::sync::Arc;
use std::time::{Duration, Instant};

/// Peers that have not re-announced within this window are treated as gone.
const PEER_TTL: Duration = Duration::from_secs(120);

use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::catalog::{scan_catalog, CatalogFile};
use crate::chunk::{self, Manifest};
use crate::download::{check_cache_exists, ensure_cached, parse_repo_type, ProxyState};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerInfo {
    pub peer_id: String,
    /// Reachable base URL of the peer, e.g. `http://10.0.0.5:8091`.
    pub addr: String,
    /// Chunk indices this peer currently holds.
    pub have: Vec<u32>,
}

struct PeerEntry {
    info: PeerInfo,
    last_seen: Instant,
}

/// In-memory tracker state. Keyed by content key
/// (`repo_type:repo@revision/file`).
#[derive(Default)]
pub struct Tracker {
    manifests: DashMap<String, Arc<Manifest>>,
    peers: DashMap<String, DashMap<String, PeerEntry>>,
}

impl Tracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_manifest(&self, key: &str) -> Option<Arc<Manifest>> {
        self.manifests.get(key).map(|m| m.clone())
    }

    pub fn put_manifest(&self, manifest: Manifest) -> Arc<Manifest> {
        let arc = Arc::new(manifest);
        self.manifests.insert(arc.key.clone(), arc.clone());
        arc
    }

    pub fn announce(&self, key: &str, info: PeerInfo) {
        let peer_id = info.peer_id.clone();
        self.peers.entry(key.to_string()).or_default().insert(
            peer_id,
            PeerEntry {
                info,
                last_seen: Instant::now(),
            },
        );
    }

    pub fn list_peers(&self, key: &str, exclude: Option<&str>) -> Vec<PeerInfo> {
        let Some(entry) = self.peers.get(key) else {
            return Vec::new();
        };
        entry
            .iter()
            .filter(|e| exclude != Some(e.key().as_str()))
            .filter(|e| e.value().last_seen.elapsed() < PEER_TTL)
            .map(|e| e.value().info.clone())
            .collect()
    }
}

#[derive(Deserialize)]
pub struct FileQuery {
    pub repo: String,
    pub file: String,
    #[serde(default)]
    pub repo_type: Option<String>,
    #[serde(default)]
    pub revision: Option<String>,
}

impl FileQuery {
    fn resolve(&self) -> Result<(hf_hub::RepoType, &'static str, String, String), String> {
        let repo_type = parse_repo_type(self.repo_type.as_deref())?;
        let repo_type_name = repo_type_name(repo_type);
        let revision = self.revision.clone().unwrap_or_else(|| "main".to_string());
        let key = chunk::content_key(repo_type_name, &self.repo, &revision, &self.file);
        Ok((repo_type, repo_type_name, revision, key))
    }
}

fn repo_type_name(repo_type: hf_hub::RepoType) -> &'static str {
    match repo_type {
        hf_hub::RepoType::Model => "model",
        hf_hub::RepoType::Dataset => "dataset",
        hf_hub::RepoType::Space => "space",
    }
}

pub async fn manifest_handler(
    State(state): State<ProxyState>,
    Query(params): Query<FileQuery>,
) -> Response {
    let (repo_type, repo_type_name, revision, key) = match params.resolve() {
        Ok(v) => v,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    if let Some(manifest) = state.tracker.get_manifest(&key) {
        state.metrics.inc_swarm_manifests();
        return Json(manifest.as_ref().clone()).into_response();
    }

    // Locate the file locally, optionally regenerating it from upstream.
    let path = if state.config.swarm.regen_from_upstream {
        match ensure_cached(&params.repo, repo_type, &params.file, &revision, &state).await {
            Ok(path) => path,
            Err(e) => {
                warn!("swarm manifest: failed to ensure {}: {}", key, e);
                return (
                    StatusCode::BAD_GATEWAY,
                    format!("Failed to fetch file: {e}"),
                )
                    .into_response();
            }
        }
    } else {
        match check_cache_exists(&params.repo, repo_type, &params.file, &revision, &state).await {
            Some(path) => path,
            None => return (StatusCode::NOT_FOUND, "File not cached").into_response(),
        }
    };

    let manifest = match chunk::build_manifest(
        &path,
        key.clone(),
        params.repo.clone(),
        repo_type_name.to_string(),
        revision,
        params.file.clone(),
        state.config.swarm.chunk_size,
    )
    .await
    {
        Ok(m) => m,
        Err(e) => {
            warn!("swarm manifest: failed to build for {}: {}", key, e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to build manifest",
            )
                .into_response();
        }
    };

    info!(
        "swarm manifest for {} ({} chunks, {} bytes)",
        key,
        manifest.chunks.len(),
        manifest.size
    );
    state.metrics.inc_swarm_manifests();
    let arc = state.tracker.put_manifest(manifest);
    Json(arc.as_ref().clone()).into_response()
}

#[derive(Deserialize)]
pub struct AnnounceBody {
    pub peer_id: String,
    pub addr: String,
    pub have: Vec<u32>,
}

pub async fn announce_handler(
    State(state): State<ProxyState>,
    Query(params): Query<FileQuery>,
    Json(body): Json<AnnounceBody>,
) -> Response {
    let (_repo_type, _name, _revision, key) = match params.resolve() {
        Ok(v) => v,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    let have_count = body.have.len();
    state.metrics.inc_swarm_announces();
    state.tracker.announce(
        &key,
        PeerInfo {
            peer_id: body.peer_id.clone(),
            addr: body.addr,
            have: body.have,
        },
    );

    info!(
        "swarm announce: peer {} has {} chunks of {}",
        body.peer_id, have_count, key
    );
    Json(serde_json::json!({ "ok": true })).into_response()
}

#[derive(Deserialize)]
pub struct PeersQuery {
    #[serde(flatten)]
    pub file: FileQuery,
    /// Optional peer id to exclude from the result (usually the requester).
    #[serde(default)]
    pub exclude: Option<String>,
}

pub async fn peers_handler(
    State(state): State<ProxyState>,
    Query(params): Query<PeersQuery>,
) -> Response {
    let (_repo_type, _name, _revision, key) = match params.file.resolve() {
        Ok(v) => v,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    let peers = state.tracker.list_peers(&key, params.exclude.as_deref());
    Json(peers).into_response()
}

#[derive(Deserialize)]
pub struct ChunkQuery {
    #[serde(flatten)]
    pub file: FileQuery,
    pub index: u32,
}

pub async fn chunk_handler(
    State(state): State<ProxyState>,
    Query(params): Query<ChunkQuery>,
) -> Response {
    let (repo_type, _name, revision, _key) = match params.file.resolve() {
        Ok(v) => v,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    let path = match check_cache_exists(
        &params.file.repo,
        repo_type,
        &params.file.file,
        &revision,
        &state,
    )
    .await
    {
        Some(path) => path,
        None => return (StatusCode::NOT_FOUND, "File not cached").into_response(),
    };

    let chunk_size = state.config.swarm.chunk_size as u64;
    let total = match tokio::fs::metadata(&path).await {
        Ok(m) => m.len(),
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "metadata error").into_response(),
    };
    let offset = params.index as u64 * chunk_size;
    if offset >= total {
        return (
            StatusCode::RANGE_NOT_SATISFIABLE,
            "chunk index out of range",
        )
            .into_response();
    }
    let size = chunk_size.min(total - offset) as u32;

    let info = chunk::ChunkInfo {
        index: params.index,
        offset,
        size,
        hash: String::new(),
    };
    let bytes = match chunk::read_chunk(&path, &info).await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("read error: {e}"),
            )
                .into_response()
        }
    };

    let hash = blake3::hash(&bytes).to_hex().to_string();
    state.metrics.inc_swarm_chunks_served();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header("x-chunk-hash", hash)
        .body(Body::from(bytes))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "build error").into_response())
}

/// `GET /_hf/catalog` -> everything this node holds, filtered by access rules.
pub async fn catalog_handler(State(state): State<ProxyState>) -> Response {
    let all = scan_catalog(&state.config.cache_dir);
    let filtered: Vec<CatalogFile> = all
        .into_iter()
        .filter(|c| state.access.is_allowed(&c.repo))
        .collect();
    Json(filtered).into_response()
}
