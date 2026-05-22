use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware,
    response::IntoResponse,
    routing::{any, get},
    Json, Router,
};
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing::{error, info, warn};

use crate::access::{compile_patterns, AccessControl};
use crate::config::Config;
use crate::download::{
    check_cache_exists, handle_hf_download, list_hf_files, stream_hf_download, ProxyState,
};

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
        access: AccessControl {
            whitelist,
            blacklist,
        },
        download_semaphore: Arc::new(Semaphore::new(8)),
        in_progress: Arc::new(DashMap::new()),
    };

    Router::new()
        .route("/", get(|| async { health_response("ok") }))
        .route("/health", get(|| async { health_response("ok") }))
        .route("/ready", get(|| async { health_response("ready") }))
        .route("/live", get(|| async { health_response("alive") }))
        .route("/_hf/download", get(handle_hf_download))
        .route("/_hf/files", get(list_hf_files))
        .route("/{*path}", any(handle_proxy_request))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access_control_middleware,
        ))
        .with_state(state)
}

fn health_response(status: &str) -> impl IntoResponse {
    Json(serde_json::json!({
        "status": status,
        "service": "hf-mirror"
    }))
}

async fn access_control_middleware(
    State(state): State<ProxyState>,
    req: Request<Body>,
    next: middleware::Next,
) -> impl IntoResponse {
    let path = req.uri().path();
    let query = req.uri().query().unwrap_or("");

    let repo = match extract_repo_from_path(path, query) {
        Some(repo) => repo,
        None => {
            warn!("Access denied for unrecognized path: {}", path);
            return (StatusCode::FORBIDDEN, "Access denied").into_response();
        }
    };

    if !state.access.is_allowed(&repo) {
        warn!("Access denied for repo: {}", repo);
        return (StatusCode::FORBIDDEN, "Repository access denied").into_response();
    }

    next.run(req).await
}

fn extract_repo_from_path(path: &str, query: &str) -> Option<String> {
    if path == "/" || path == "/health" || path == "/ready" || path == "/live" {
        return Some("__health__".to_string());
    }

    if path.starts_with("/_hf/") {
        return url::form_urlencoded::parse(query.as_bytes())
            .find_map(|(key, value)| (key == "repo").then(|| value.into_owned()));
    }

    for prefix in ["/api/models/", "/api/datasets/", "/api/spaces/"] {
        if let Some(rest) = path.strip_prefix(prefix) {
            let mut segments = rest.split('/');
            if let (Some(owner), Some(name)) = (segments.next(), segments.next()) {
                return Some(format!("{owner}/{name}"));
            }
            return (!rest.is_empty()).then(|| rest.to_string());
        }
    }

    if let Some(download) = parse_hub_download_path(path) {
        return Some(download.repo);
    }

    None
}

async fn handle_proxy_request(
    State(state): State<ProxyState>,
    req: Request<Body>,
) -> impl IntoResponse {
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        if let Some(download) = parse_hub_download_path(req.uri().path()) {
            info!(
                "Cached Hub resolve request: {}/{} @ {}",
                download.repo, download.file, download.revision
            );
            if req.method() == Method::HEAD {
                if let Some(cached_path) = check_cache_exists(
                    &download.repo,
                    download.repo_type,
                    &download.file,
                    &download.revision,
                    &state,
                )
                .await
                {
                    let size = tokio::fs::metadata(&cached_path).await.ok().map(|m| m.len());
                    let mut builder = axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/octet-stream");
                    if let Some(size) = size {
                        builder = builder.header(header::CONTENT_LENGTH, size);
                    }
                    return builder.body(Body::empty()).unwrap().into_response();
                }
            }
            let range = req
                .headers()
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(crate::download::parse_range_header);
            return stream_hf_download(
                &download.repo,
                download.repo_type,
                &download.file,
                &download.revision,
                &state,
                req.method() == Method::GET,
                range,
            )
            .await;
        }
    }

    let path = req.uri().path();
    let query = req
        .uri()
        .query()
        .map(|q| format!("?{}", q))
        .unwrap_or_default();
    let upstream_url = format!("{}{}{}", state.config.upstream, path, query);

    tracing::debug!("Proxying: {} {}", req.method(), upstream_url);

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

            tracing::debug!("Response: {} from {}", status, upstream_url);

            let stream = resp.bytes_stream();
            let body = Body::from_stream(stream);

            let mut response_builder = axum::response::Response::builder().status(status);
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

#[derive(Debug, Clone)]
pub struct HubDownloadPath {
    pub repo: String,
    pub repo_type: hf_hub::RepoType,
    pub revision: String,
    pub file: String,
}

pub fn parse_hub_download_path(path: &str) -> Option<HubDownloadPath> {
    let path = path.trim_start_matches('/');
    let (repo_type, rest) = if let Some(rest) = path.strip_prefix("datasets/") {
        (hf_hub::RepoType::Dataset, rest)
    } else if let Some(rest) = path.strip_prefix("spaces/") {
        (hf_hub::RepoType::Space, rest)
    } else {
        (hf_hub::RepoType::Model, path)
    };

    let segments = rest.split('/').collect::<Vec<_>>();
    let resolve_index = segments.iter().position(|segment| *segment == "resolve")?;
    if resolve_index == 0 || resolve_index > 2 || resolve_index + 2 >= segments.len() {
        return None;
    }

    let repo = segments[..resolve_index].join("/");
    let revision = percent_decode_path_segment(segments[resolve_index + 1]);
    let file = segments[resolve_index + 2..]
        .iter()
        .map(|segment| percent_decode_path_segment(segment))
        .collect::<Vec<_>>()
        .join("/");

    Some(HubDownloadPath {
        repo,
        repo_type,
        revision,
        file,
    })
}

fn percent_decode_path_segment(segment: &str) -> String {
    percent_encoding::percent_decode_str(segment)
        .decode_utf8_lossy()
        .into_owned()
}