use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;
use tracing::{error, info};

use crate::access::AccessControl;
use crate::config::Config;

#[derive(Clone)]
pub struct ProxyState {
    pub config: std::sync::Arc<Config>,
    pub client: reqwest::Client,
    pub hub_cache: hf_hub::Cache,
    pub access: AccessControl,
    pub download_semaphore: Arc<Semaphore>,
    pub in_progress: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub tracker: Arc<crate::swarm::Tracker>,
    pub metrics: Arc<crate::metrics::Metrics>,
}

#[derive(Deserialize)]
pub struct DownloadQuery {
    pub repo: String,
    pub file: String,
    #[serde(default)]
    pub repo_type: Option<String>,
    #[serde(default)]
    pub revision: Option<String>,
}

#[derive(Serialize)]
pub struct FileInfo {
    pub repo: String,
    pub repo_type: String,
    pub file: String,
    pub revision: String,
    pub cached: bool,
    pub size: Option<u64>,
}

#[derive(Deserialize)]
pub struct ListFilesQuery {
    pub repo: String,
    #[serde(default)]
    pub repo_type: Option<String>,
    #[serde(default)]
    pub revision: Option<String>,
}

pub async fn list_hf_files(
    State(state): State<ProxyState>,
    Query(params): Query<ListFilesQuery>,
) -> impl IntoResponse {
    if state.config.passthrough {
        return Json(Vec::<FileInfo>::new()).into_response();
    }

    let revision = params.revision.as_deref().unwrap_or("main");
    let repo_type = match parse_repo_type(params.repo_type.as_deref()) {
        Ok(repo_type) => repo_type,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    info!("Listing files for {}/{} from cache", params.repo, revision);

    let mut files = Vec::new();
    let repo = hf_hub::Repo::with_revision(params.repo.clone(), repo_type, revision.to_string());
    let repo_type_name = match repo_type {
        hf_hub::RepoType::Model => "model",
        hf_hub::RepoType::Dataset => "dataset",
        hf_hub::RepoType::Space => "space",
    };
    let repo_cache_path = state.config.cache_dir.join(repo.folder_name());

    if let Some(snapshot_path) = snapshot_path_for_revision(&repo_cache_path, revision) {
        collect_cached_files(
            &snapshot_path,
            &snapshot_path,
            &params.repo,
            repo_type_name,
            revision,
            &mut files,
        );
    }

    Json(files).into_response()
}

pub async fn handle_hf_download(
    State(state): State<ProxyState>,
    Query(params): Query<DownloadQuery>,
) -> impl IntoResponse {
    let revision = params.revision.as_deref().unwrap_or("main");
    let repo_type = match parse_repo_type(params.repo_type.as_deref()) {
        Ok(repo_type) => repo_type,
        Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
    };

    info!(
        "HF download request: {}/{} @ {}",
        params.repo, params.file, revision
    );

    stream_hf_download(
        &params.repo,
        repo_type,
        &params.file,
        revision,
        &state,
        true,
        None,
    )
    .await
}

pub async fn stream_hf_download(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
    include_body: bool,
    range: Option<(u64, u64)>,
) -> Response {
    if state.config.passthrough {
        return stream_passthrough(repo, repo_type, file, revision, state, include_body, range)
            .await;
    }

    match download_with_dedup(repo, repo_type, file, revision, state).await {
        Ok(local_path) => match tokio::fs::File::open(&local_path).await {
            Ok(mut file) => {
                let metadata = match file.metadata().await {
                    Ok(m) => m,
                    Err(e) => {
                        error!("Failed to read metadata for {:?}: {}", local_path, e);
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Failed to read file metadata",
                        )
                            .into_response();
                    }
                };
                let total_size = metadata.len();

                // Handle empty files
                if total_size == 0 {
                    match Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/octet-stream")
                        .header(header::CONTENT_LENGTH, 0)
                        .body(Body::empty())
                    {
                        Ok(response) => return response.into_response(),
                        Err(e) => {
                            error!("Failed to build empty file response: {}", e);
                            return (StatusCode::INTERNAL_SERVER_ERROR, "Internal error")
                                .into_response();
                        }
                    }
                }

                let (start, end, content_length) = match range {
                    Some((start, end)) => {
                        if start > end {
                            return (
                                StatusCode::RANGE_NOT_SATISFIABLE,
                                format!("Invalid range: start {} > end {}", start, end),
                            )
                                .into_response();
                        }
                        if start >= total_size {
                            return (
                                StatusCode::RANGE_NOT_SATISFIABLE,
                                format!("Range start {} exceeds file size {}", start, total_size),
                            )
                                .into_response();
                        }
                        let end = end.min(total_size - 1);
                        (start, end, end - start + 1)
                    }
                    None => (0, total_size - 1, total_size),
                };

                let mut response_builder = Response::builder()
                    .status(if range.is_some() {
                        StatusCode::PARTIAL_CONTENT
                    } else {
                        StatusCode::OK
                    })
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header(header::CONTENT_LENGTH, content_length);

                if range.is_some() {
                    response_builder = response_builder.header(
                        header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", start, end, total_size),
                    );
                }

                let body = if include_body {
                    match file.seek(std::io::SeekFrom::Start(start)).await {
                        Ok(_) => {
                            let stream = ReaderStream::new(file.take(content_length));
                            Body::from_stream(stream)
                        }
                        Err(e) => {
                            error!("Failed to seek file: {}", e);
                            return (StatusCode::INTERNAL_SERVER_ERROR, "Failed to seek file")
                                .into_response();
                        }
                    }
                } else {
                    Body::empty()
                };

                match response_builder.body(body) {
                    Ok(resp) => resp.into_response(),
                    Err(e) => {
                        error!("Failed to build download response: {}", e);
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Internal error building response",
                        )
                            .into_response()
                    }
                }
            }
            Err(e) => {
                error!("Failed to open cached file {:?}: {}", local_path, e);
                (
                    StatusCode::BAD_GATEWAY,
                    format!("Failed to open cached file: {}", e),
                )
                    .into_response()
            }
        },
        Err(e) => {
            error!("Download failed: {}", e);
            (StatusCode::BAD_GATEWAY, format!("Download failed: {}", e)).into_response()
        }
    }
}

pub async fn check_cache_exists(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
) -> Option<PathBuf> {
    let repo_obj = hf_hub::Repo::with_revision(repo.to_string(), repo_type, revision.to_string());
    let cache_repo = state.hub_cache.repo(repo_obj);
    cache_repo.get(file)
}

/// Ensure a file is present in the local cache, downloading it from upstream if
/// necessary, and return its local path. Used by the swarm master to
/// "regen from outside" before building a manifest / seeding chunks.
pub async fn ensure_cached(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
) -> anyhow::Result<PathBuf> {
    download_with_dedup(repo, repo_type, file, revision, state).await
}

pub fn parse_range_header(range: &str) -> Option<(u64, u64)> {
    let range = range.strip_prefix("bytes=")?;
    let (start, end) = range.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    let end: u64 = end.parse().ok()?;
    Some((start, end))
}

async fn download_with_dedup(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
) -> anyhow::Result<PathBuf> {
    let key = format!("{}:{:?}:{}:{}", repo, repo_type, file, revision);

    // Fast path: check cache without locking
    if let Some(path) = check_cache_exists(repo, repo_type, file, revision, state).await {
        info!("Cache hit for {}/{} @ {}", repo, file, revision);
        state.metrics.inc_cache_hits();
        return Ok(path);
    }

    let our_mutex = Arc::new(tokio::sync::Mutex::new(()));
    let guard = our_mutex.lock().await;

    let their_mutex = match state.in_progress.entry(key.clone()) {
        dashmap::mapref::entry::Entry::Occupied(entry) => Some(entry.get().clone()),
        dashmap::mapref::entry::Entry::Vacant(entry) => {
            entry.insert(our_mutex.clone());
            None
        }
    };

    if let Some(mutex) = their_mutex {
        drop(guard);
        let _guard = mutex.lock().await;
        let result = check_cache_exists(repo, repo_type, file, revision, state)
            .await
            .ok_or_else(|| anyhow::anyhow!("Cache missing after concurrent download"));
        if result.is_ok() {
            state.metrics.inc_cache_hits();
        }
        return result;
    }

    let _permit = state.download_semaphore.acquire().await?;

    let result = async {
        // Double-check cache after acquiring lock
        if let Some(path) = check_cache_exists(repo, repo_type, file, revision, state).await {
            info!(
                "Cache hit for {}/{} @ {} (after lock)",
                repo, file, revision
            );
            state.metrics.inc_cache_hits();
            return Ok(path);
        }

        state.metrics.inc_cache_misses();
        let api = hf_hub::api::tokio::ApiBuilder::from_cache(state.hub_cache.clone())
            .with_endpoint(state.config.upstream.clone())
            .build()?;

        info!("Downloading {}/{} @ {} via hf-hub", repo, file, revision);

        let repo_obj =
            hf_hub::Repo::with_revision(repo.to_string(), repo_type, revision.to_string());

        let local_path = api.repo(repo_obj).get(file).await?;

        info!(
            "Downloaded {}/{} @ {} to {:?}",
            repo, file, revision, local_path
        );

        Ok(local_path)
    }
    .await;

    drop(guard);
    state.in_progress.remove(&key);

    result
}

async fn stream_passthrough(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
    include_body: bool,
    range: Option<(u64, u64)>,
) -> Response {
    let prefix = match repo_type {
        hf_hub::RepoType::Dataset => "datasets",
        hf_hub::RepoType::Space => "spaces",
        hf_hub::RepoType::Model => "",
    };
    let url = if prefix.is_empty() {
        format!(
            "{}/{}/resolve/{}/{}",
            state.config.upstream, repo, revision, file
        )
    } else {
        format!(
            "{}/{}/{}/resolve/{}/{}",
            state.config.upstream, prefix, repo, revision, file
        )
    };

    let _permit = state.download_semaphore.acquire().await;

    let mut request = if include_body {
        state.client.get(&url)
    } else {
        state.client.head(&url)
    };
    if let Some((start, end)) = range {
        request = request.header(header::RANGE, format!("bytes={}-{}", start, end));
    }

    match request.send().await {
        Ok(resp) => {
            let status = resp.status();
            let headers = resp.headers().clone();

            let body = if include_body {
                let stream = resp.bytes_stream();
                Body::from_stream(stream)
            } else {
                Body::empty()
            };

            match build_response(status, &headers, body) {
                Ok(response) => response.into_response(),
                Err(e) => {
                    error!("Failed to build passthrough response: {}", e);
                    (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
                }
            }
        }
        Err(e) => {
            error!("Passthrough request failed: {}", e);
            (StatusCode::BAD_GATEWAY, format!("Upstream error: {}", e)).into_response()
        }
    }
}

pub fn parse_repo_type(repo_type: Option<&str>) -> Result<hf_hub::RepoType, String> {
    match repo_type.unwrap_or("model") {
        "model" | "models" => Ok(hf_hub::RepoType::Model),
        "dataset" | "datasets" => Ok(hf_hub::RepoType::Dataset),
        "space" | "spaces" => Ok(hf_hub::RepoType::Space),
        other => Err(format!(
            "Invalid repo_type '{}'. Expected model, dataset, or space",
            other
        )),
    }
}

pub fn build_response(
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: Body,
) -> Result<Response, axum::http::Error> {
    let mut builder = Response::builder().status(status);
    for (key, value) in headers.iter() {
        if !is_hop_by_hop_header(key.as_str()) {
            builder = builder.header(key, value);
        }
    }
    builder.body(body)
}

fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn snapshot_path_for_revision(repo_cache_path: &Path, revision: &str) -> Option<PathBuf> {
    let ref_path = repo_cache_path.join("refs").join(revision);
    let commit = std::fs::read_to_string(ref_path)
        .map(|content| content.trim().to_string())
        .unwrap_or_else(|_| revision.to_string());
    let snapshot_path = repo_cache_path.join("snapshots").join(commit);
    snapshot_path.is_dir().then_some(snapshot_path)
}

fn collect_cached_files(
    root: &Path,
    dir: &Path,
    repo: &str,
    repo_type: &str,
    revision: &str,
    files: &mut Vec<FileInfo>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_cached_files(root, &path, repo, repo_type, revision, files);
            continue;
        }

        if path.is_file() {
            let Ok(relative) = path.strip_prefix(root) else {
                continue;
            };
            let file = relative
                .components()
                .map(|component| component.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let size = std::fs::metadata(&path).ok().map(|m| m.len());

            files.push(FileInfo {
                repo: repo.to_string(),
                repo_type: repo_type.to_string(),
                file,
                revision: revision.to_string(),
                cached: true,
                size,
            });
        }
    }
}
