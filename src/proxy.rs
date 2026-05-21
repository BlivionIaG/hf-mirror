use axum::{
    body::Body,
    extract::{Query, Request, State},
    http::{header, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{any, get},
    Json,
    Router,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::config::Config;

#[derive(Clone)]
pub struct ProxyState {
    pub config: Arc<Config>,
    pub client: reqwest::Client,
    pub hub_cache: hf_hub::Cache,
    pub whitelist: Vec<Regex>,
    pub blacklist: Vec<Regex>,
}

impl ProxyState {
    fn is_allowed(&self, repo: &str) -> bool {
        if !self.blacklist.is_empty() {
            for pattern in &self.blacklist {
                if pattern.is_match(repo) {
                    warn!("Repo {} matches blacklist pattern {}", repo, pattern.as_str());
                    return false;
                }
            }
        }

        if !self.whitelist.is_empty() {
            for pattern in &self.whitelist {
                if pattern.is_match(repo) {
                    return true;
                }
            }
            warn!("Repo {} does not match any whitelist pattern", repo);
            return false;
        }

        true
    }
}

pub fn compile_patterns(patterns: &[String]) -> Vec<Regex> {
    patterns
        .iter()
        .filter_map(|p| {
            let regex_str = p.replace("*", ".*");
            match Regex::new(&regex_str) {
                Ok(re) => Some(re),
                Err(e) => {
                    error!("Invalid regex pattern '{}': {}", p, e);
                    None
                }
            }
        })
        .collect()
}

pub fn router(config: Config) -> Router {
    let cache = hf_hub::Cache::new(config.cache_dir.clone());
    let whitelist = compile_patterns(&config.access.whitelist);
    let blacklist = compile_patterns(&config.access.blacklist);

    info!("Compiled {} whitelist patterns", whitelist.len());
    info!("Compiled {} blacklist patterns", blacklist.len());

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to build HTTP client: {}", e);
            panic!("Failed to build HTTP client: {}", e);
        }
    };

    let state = ProxyState {
        config: Arc::new(config),
        client,
        hub_cache: cache,
        whitelist,
        blacklist,
    };

    Router::new()
        .route("/", get(health_check))
        .route("/health", get(health_check))
        .route("/ready", get(ready_check))
        .route("/live", get(live_check))
        .route("/_hf/download", get(handle_hf_download))
        .route("/_hf/files", get(list_hf_files))
        .route("/{*path}", any(handle_proxy_request))
        .layer(middleware::from_fn_with_state(state.clone(), access_control_middleware))
        .with_state(state)
}

async fn access_control_middleware(
    State(state): State<ProxyState>,
    req: Request<Body>,
    next: middleware::Next,
) -> impl IntoResponse {
    let path = req.uri().path();
    let query = req.uri().query().unwrap_or("");

    let repo = extract_repo_from_path(path, query);

    if let Some(repo) = repo {
        if !state.is_allowed(&repo) {
            warn!("Access denied for repo: {}", repo);
            return (StatusCode::FORBIDDEN, "Repository access denied").into_response();
        }
    }

    next.run(req).await
}

fn extract_repo_from_path(path: &str, query: &str) -> Option<String> {
    if path.starts_with("/_hf/") {
        if let Some(repo_start) = query.find("repo=") {
            let repo_part = &query[repo_start + 5..];
            let repo = repo_part.split('&').next().unwrap_or(repo_part);
            return Some(repo.to_string());
        }
        return None;
    }

    if path.starts_with("/api/models/") {
        let rest = &path[12..];
        if let Some(idx) = rest.find('/') {
            let repo = &rest[..idx];
            return Some(repo.to_string());
        }
        return Some(rest.to_string());
    }

    if path.starts_with("/api/datasets/") {
        let rest = &path[14..];
        if let Some(idx) = rest.find('/') {
            let repo = &rest[..idx];
            return Some(repo.to_string());
        }
        return Some(rest.to_string());
    }

    None
}

async fn health_check() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "service": "hf-mirror"
    }))
}

async fn ready_check() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ready",
        "service": "hf-mirror"
    }))
}

async fn live_check() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "alive",
        "service": "hf-mirror"
    }))
}

#[derive(Deserialize)]
struct DownloadQuery {
    repo: String,
    file: String,
    #[serde(default)]
    revision: Option<String>,
}

#[derive(Serialize)]
struct FileInfo {
    repo: String,
    file: String,
    revision: String,
    cached: bool,
    size: Option<u64>,
}

#[derive(Deserialize)]
struct ListFilesQuery {
    repo: String,
    #[serde(default)]
    revision: Option<String>,
}

async fn list_hf_files(
    State(state): State<ProxyState>,
    Query(params): Query<ListFilesQuery>,
) -> impl IntoResponse {
    let revision = params.revision.as_deref().unwrap_or("main");

    info!("Listing files for {}/{} from cache", params.repo, revision);

    let mut files = Vec::new();

    for repo_type in [hf_hub::RepoType::Model, hf_hub::RepoType::Dataset, hf_hub::RepoType::Space] {
        let repo = hf_hub::Repo::with_revision(
            params.repo.clone(),
            repo_type,
            revision.to_string(),
        );

        let cache_repo = state.hub_cache.repo(repo);
        let repo_cache_path = state.config.cache_dir.join(format!(
            "{}--{}",
            match repo_type {
                hf_hub::RepoType::Model => "models",
                hf_hub::RepoType::Dataset => "datasets",
                hf_hub::RepoType::Space => "spaces",
            },
            params.repo.replace('/', "--")
        ));

        if let Ok(entries) = std::fs::read_dir(&repo_cache_path) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() {
                    let file_name = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("unknown")
                        .to_string();

                    let size = std::fs::metadata(&path).ok().map(|m| m.len());

                    files.push(FileInfo {
                        repo: params.repo.clone(),
                        file: file_name,
                        revision: revision.to_string(),
                        cached: true,
                        size,
                    });
                }
            }
        }
    }

    Json(files)
}

async fn handle_hf_download(
    State(state): State<ProxyState>,
    Query(params): Query<DownloadQuery>,
) -> impl IntoResponse {
    let revision = params.revision.as_deref().unwrap_or("main");

    info!("HF download request: {}/{} @ {}", params.repo, params.file, revision);

        match download_via_hf_hub(&params.repo, &params.file, revision, &state).await {
            Ok(bytes) => match Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(Body::from(bytes))
            {
                Ok(resp) => resp.into_response(),
                Err(e) => {
                    error!("Failed to build download response: {}", e);
                    (StatusCode::INTERNAL_SERVER_ERROR, "Internal error building response").into_response()
                }
            },
        Err(e) => {
            error!("Download failed: {}", e);
            (StatusCode::BAD_GATEWAY, format!("Download failed: {}", e)).into_response()
        }
    }
}

async fn download_via_hf_hub(
    repo: &str,
    file: &str,
    revision: &str,
    state: &ProxyState,
) -> anyhow::Result<Vec<u8>> {
    let api = hf_hub::api::tokio::ApiBuilder::from_cache(state.hub_cache.clone())
        .with_endpoint(state.config.upstream.clone())
        .build()?;

    debug!("Downloading {}/{} @ {} via hf-hub", repo, file, revision);

    let repo_obj = hf_hub::Repo::with_revision(
        repo.to_string(),
        hf_hub::RepoType::Model,
        revision.to_string(),
    );

    let local_path = api.repo(repo_obj).get(file).await?;
    let bytes = tokio::fs::read(&local_path).await?;

    Ok(bytes)
}

async fn handle_proxy_request(
    State(state): State<ProxyState>,
    req: Request<Body>,
) -> impl IntoResponse {
    let path = req.uri().path();
    let query = req
        .uri()
        .query()
        .map(|q| format!("?{}", q))
        .unwrap_or_default();
    let upstream_url = format!("{}{}{}", state.config.upstream, path, query);

    debug!("Proxying: {} {}", req.method(), upstream_url);

    let method = req.method().clone();
    let headers = req.headers().clone();

    let body_bytes = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(e) => {
            error!("Failed to read body: {}", e);
            return (StatusCode::BAD_REQUEST, format!("Bad request: {}", e)).into_response();
        }
    };

    let mut upstream_req = state.client.request(method, &upstream_url);

    for (key, value) in headers {
        if let Some(key) = key {
            if key != header::HOST {
                upstream_req = upstream_req.header(key, value);
            }
        }
    }

    upstream_req = upstream_req.body(body_bytes);

    match upstream_req.send().await {
        Ok(resp) => {
            let status = resp.status();
            let resp_headers = resp.headers().clone();

            debug!("Response: {} from {}", status, upstream_url);

            let stream = resp.bytes_stream();
            let body = Body::from_stream(stream);

            let mut response_builder = Response::builder().status(status);
            for (key, value) in resp_headers {
                if let Some(key) = key {
                    if key != header::TRANSFER_ENCODING {
                        response_builder = response_builder.header(key, value);
                    }
                }
            }

            match response_builder.body(body) {
                Ok(response) => response.into_response(),
                Err(e) => {
                    error!("Failed to build response: {}", e);
                    (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
                }
            }
        }
        Err(e) => {
            error!("Upstream error: {}", e);
            (StatusCode::BAD_GATEWAY, format!("Upstream error: {}", e)).into_response()
        }
    }
}