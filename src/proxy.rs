use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware,
    response::IntoResponse,
    routing::{any, get, post},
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

pub fn router(config: Config) -> anyhow::Result<Router> {
    let cache = hf_hub::Cache::new(config.cache_dir.clone());
    let whitelist = compile_patterns(&config.access.whitelist)
        .map_err(|e| anyhow::anyhow!("Failed to compile whitelist patterns: {}", e))?;
    let blacklist = compile_patterns(&config.access.blacklist)
        .map_err(|e| anyhow::anyhow!("Failed to compile blacklist patterns: {}", e))?;

    info!("Compiled {} whitelist patterns", whitelist.len());
    info!("Compiled {} blacklist patterns", blacklist.len());

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()
        .map_err(|e| anyhow::anyhow!("Failed to build HTTP client: {}", e))?;

    let swarm_enabled = config.swarm.enabled;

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
        tracker: Arc::new(crate::swarm::Tracker::new()),
        metrics: Arc::new(crate::metrics::Metrics::default()),
    };

    let mut router = Router::new()
        .route("/", get(|| async { health_response("ok") }))
        .route("/health", get(|| async { health_response("ok") }))
        .route("/ready", get(|| async { health_response("ready") }))
        .route("/live", get(|| async { health_response("alive") }))
        .route("/metrics", get(crate::metrics::metrics_handler))
        .route("/_hf/download", get(handle_hf_download))
        .route("/_hf/files", get(list_hf_files))
        .route("/_hf/catalog", get(crate::swarm::catalog_handler));

    if swarm_enabled {
        info!("Swarm (P2P) endpoints enabled under /_swarm/*");
        router = router
            .route("/_swarm/manifest", get(crate::swarm::manifest_handler))
            .route("/_swarm/announce", post(crate::swarm::announce_handler))
            .route("/_swarm/peers", get(crate::swarm::peers_handler))
            .route("/_swarm/chunk", get(crate::swarm::chunk_handler));
    }

    Ok(router
        .route("/{*path}", any(handle_proxy_request))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access_control_middleware,
        ))
        .with_state(state))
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

    if let Some(repo) = extract_repo_from_path(path, query) {
        if repo == "__health__" {
            return next.run(req).await;
        }
        if !state.access.is_allowed(&repo) {
            warn!("Access denied for repo: {}", repo);
            state.metrics.inc_access_denied();
            return (StatusCode::FORBIDDEN, "Repository access denied").into_response();
        }
    }

    next.run(req).await
}

/// Path segments that mark the boundary between a repo id and a within-repo
/// action on Hugging Face Hub URLs (e.g. `owner/name/resolve/main/file`).
const REPO_ACTION_SEGMENTS: &[&str] = &[
    "resolve",
    "blob",
    "tree",
    "raw",
    "commit",
    "commits",
    "refs",
    "resolve-cache",
];

fn extract_repo_from_path(path: &str, query: &str) -> Option<String> {
    if path == "/" || path == "/health" || path == "/ready" || path == "/live" || path == "/metrics"
    {
        return Some("__health__".to_string());
    }

    // `/_hf/*` (except catalog) and all `/_swarm/*` endpoints carry the repo in
    // the `repo` query parameter, so access control applies to them too.
    if path.starts_with("/_hf/") || path.starts_with("/_swarm/") {
        return url::form_urlencoded::parse(query.as_bytes())
            .find_map(|(key, value)| (key == "repo").then(|| value.into_owned()));
    }

    // API endpoints are repo-scoped only for models/datasets/spaces; any other
    // `/api/*` path is not tied to a repo, so it is not access-controlled here.
    if path.starts_with("/api/") {
        for prefix in ["/api/models/", "/api/datasets/", "/api/spaces/"] {
            if let Some(rest) = path.strip_prefix(prefix) {
                let mut segments = rest.split('/');
                if let (Some(owner), Some(name)) = (segments.next(), segments.next()) {
                    return Some(format!("{owner}/{name}"));
                }
                return (!rest.is_empty()).then(|| rest.to_string());
            }
        }
        return None;
    }

    // Generic proxy paths: bare repos plus resolve/blob/tree/raw/... actions,
    // optionally prefixed with datasets/ or spaces/. This is fail-closed so the
    // whitelist/blacklist also covers non-`resolve` Hub URLs.
    extract_repo_from_proxy_path(path)
}

fn extract_repo_from_proxy_path(path: &str) -> Option<String> {
    let path = path.trim_start_matches('/');
    if path.is_empty() {
        return None;
    }

    let rest = path
        .strip_prefix("datasets/")
        .or_else(|| path.strip_prefix("spaces/"))
        .unwrap_or(path);

    let segments = rest
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    if segments.is_empty() {
        return None;
    }

    if let Some(action_index) = segments
        .iter()
        .position(|segment| REPO_ACTION_SEGMENTS.contains(segment))
    {
        // An action at index 0 means there is no repo id preceding it.
        if action_index == 0 {
            return None;
        }
        return Some(segments[..action_index].join("/"));
    }

    // No action segment: a bare `owner/name` repo, or a canonical single-name
    // repo (e.g. `gpt2`).
    if segments.len() >= 2 {
        Some(format!("{}/{}", segments[0], segments[1]))
    } else {
        Some(segments[0].to_string())
    }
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
            let range = req
                .headers()
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(crate::download::parse_range_header);

            if req.method() == Method::HEAD {
                if state.config.passthrough {
                    return stream_hf_download(
                        &download.repo,
                        download.repo_type,
                        &download.file,
                        &download.revision,
                        &state,
                        false,
                        range,
                    )
                    .await;
                }

                if let Some(cached_path) = check_cache_exists(
                    &download.repo,
                    download.repo_type,
                    &download.file,
                    &download.revision,
                    &state,
                )
                .await
                {
                    let size = tokio::fs::metadata(&cached_path)
                        .await
                        .ok()
                        .map(|m| m.len());
                    let mut builder = axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/octet-stream");
                    if let Some(size) = size {
                        builder = builder.header(header::CONTENT_LENGTH, size);
                    }
                    match builder.body(Body::empty()) {
                        Ok(response) => return response.into_response(),
                        Err(e) => {
                            error!("Failed to build HEAD response: {}", e);
                            return (StatusCode::INTERNAL_SERVER_ERROR, "Internal error")
                                .into_response();
                        }
                    }
                }
                return (StatusCode::NOT_FOUND, "Not cached").into_response();
            }

            return stream_hf_download(
                &download.repo,
                download.repo_type,
                &download.file,
                &download.revision,
                &state,
                true,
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

            match crate::download::build_response(status, &resp_headers, body) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_hub_download_path_model() {
        let result = parse_hub_download_path("/org/name/resolve/main/file.bin").unwrap();
        assert_eq!(result.repo, "org/name");
        assert!(matches!(result.repo_type, hf_hub::RepoType::Model));
        assert_eq!(result.revision, "main");
        assert_eq!(result.file, "file.bin");
    }

    #[test]
    fn test_parse_hub_download_path_dataset() {
        let result =
            parse_hub_download_path("/datasets/org/name/resolve/main/data.parquet").unwrap();
        assert_eq!(result.repo, "org/name");
        assert!(matches!(result.repo_type, hf_hub::RepoType::Dataset));
        assert_eq!(result.revision, "main");
        assert_eq!(result.file, "data.parquet");
    }

    #[test]
    fn test_parse_hub_download_path_space() {
        let result = parse_hub_download_path("/spaces/org/name/resolve/main/app.py").unwrap();
        assert_eq!(result.repo, "org/name");
        assert!(matches!(result.repo_type, hf_hub::RepoType::Space));
        assert_eq!(result.revision, "main");
        assert_eq!(result.file, "app.py");
    }

    #[test]
    fn test_parse_hub_download_path_nested_file() {
        let result = parse_hub_download_path("/org/name/resolve/main/subdir/model.bin").unwrap();
        assert_eq!(result.file, "subdir/model.bin");
    }

    #[test]
    fn test_parse_hub_download_path_url_encoded() {
        let result =
            parse_hub_download_path("/org/name/resolve/main/file%20with%20spaces.bin").unwrap();
        assert_eq!(result.file, "file with spaces.bin");
    }

    #[test]
    fn test_parse_hub_download_path_invalid() {
        assert!(parse_hub_download_path("/resolve/main/file.bin").is_none());
        assert!(parse_hub_download_path("/org/name/file.bin").is_none());
        assert!(parse_hub_download_path("/").is_none());
    }

    #[test]
    fn test_extract_repo_from_path_health() {
        assert_eq!(
            extract_repo_from_path("/", ""),
            Some("__health__".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/health", ""),
            Some("__health__".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_api() {
        assert_eq!(
            extract_repo_from_path("/api/models/org/name", ""),
            Some("org/name".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/api/datasets/org/name", ""),
            Some("org/name".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_hf_download() {
        assert_eq!(
            extract_repo_from_path("/_hf/download", "repo=org/name"),
            Some("org/name".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_unknown() {
        assert_eq!(extract_repo_from_path("/api/unknown", ""), None);
    }

    #[test]
    fn test_extract_repo_from_path_resolve() {
        assert_eq!(
            extract_repo_from_path("/org/name/resolve/main/file.bin", ""),
            Some("org/name".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_blob_tree_raw() {
        // Non-`resolve` Hub URLs must also be access-controlled (previously bypassed).
        assert_eq!(
            extract_repo_from_path("/org/name/blob/main/README.md", ""),
            Some("org/name".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/org/name/tree/main/subdir", ""),
            Some("org/name".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/org/name/raw/main/file.txt", ""),
            Some("org/name".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_bare_repo() {
        assert_eq!(
            extract_repo_from_path("/org/name", ""),
            Some("org/name".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_canonical_single_name() {
        assert_eq!(
            extract_repo_from_path("/gpt2", ""),
            Some("gpt2".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/gpt2/resolve/main/config.json", ""),
            Some("gpt2".to_string())
        );
    }

    #[test]
    fn test_extract_repo_from_path_datasets_and_spaces() {
        assert_eq!(
            extract_repo_from_path("/datasets/org/name/blob/main/data.csv", ""),
            Some("org/name".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/spaces/org/name", ""),
            Some("org/name".to_string())
        );
    }
}
