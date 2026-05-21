use axum::{
    body::Body,
    extract::{Query, Request, State},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use tracing::{debug, error, info};

use crate::access::AccessControl;
use crate::config::Config;

#[derive(Clone)]
pub struct ProxyState {
    pub config: std::sync::Arc<Config>,
    pub client: reqwest::Client,
    pub hub_cache: hf_hub::Cache,
    pub access: AccessControl,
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
            &repo_type_name,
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
    match download_via_hf_hub(repo, repo_type, file, revision, state).await {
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

                let (start, end, content_length) = match range {
                    Some((start, end)) => {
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

                if let Some((start, end)) = range {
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
                            return (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "Failed to seek file",
                            )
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

pub fn parse_range_header(range: &str) -> Option<(u64, u64)> {
    let range = range.strip_prefix("bytes=")?;
    let (start, end) = range.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    let end: u64 = end.parse().ok()?;
    Some((start, end))
}

async fn download_via_hf_hub(
    repo: &str,
    repo_type: hf_hub::RepoType,
    file: &str,
    revision: &str,
    state: &ProxyState,
) -> anyhow::Result<PathBuf> {
    let api = hf_hub::api::tokio::ApiBuilder::from_cache(state.hub_cache.clone())
        .with_endpoint(state.config.upstream.clone())
        .build()?;

    debug!("Downloading {}/{} @ {} via hf-hub", repo, file, revision);

    let repo_obj = hf_hub::Repo::with_revision(repo.to_string(), repo_type, revision.to_string());

    let local_path = api.repo(repo_obj).get(file).await?;

    Ok(local_path)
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