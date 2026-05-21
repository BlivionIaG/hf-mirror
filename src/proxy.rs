use axum::{
    body::Body,
    extract::{Query, Request, State},
    http::{header, Method, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{any, get},
    Json, Router,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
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
                    warn!(
                        "Repo {} matches blacklist pattern {}",
                        repo,
                        pattern.as_str()
                    );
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
            let regex_str = glob_pattern_to_regex(p);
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

fn glob_pattern_to_regex(pattern: &str) -> String {
    let mut regex = String::from("^");
    for part in pattern.split('*') {
        if !part.is_empty() {
            regex.push_str(&regex::escape(part));
        }
        regex.push_str(".*");
    }
    if !pattern.ends_with('*') {
        regex.truncate(regex.len() - 2);
    }
    regex.push('$');
    regex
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
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access_control_middleware,
        ))
        .with_state(state)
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

    if !state.is_allowed(&repo) {
        warn!("Access denied for repo: {}", repo);
        return (StatusCode::FORBIDDEN, "Repository access denied").into_response();
    }

    next.run(req).await
}

fn extract_repo_from_path(path: &str, query: &str) -> Option<String> {
    if path.starts_with("/_hf/") {
        return url::form_urlencoded::parse(query.as_bytes())
            .find_map(|(key, value)| (key == "repo").then(|| value.into_owned()));
    }

    if path.starts_with("/api/models/") {
        let rest = &path[12..];
        let mut segments = rest.split('/');
        if let (Some(owner), Some(name)) = (segments.next(), segments.next()) {
            return Some(format!("{owner}/{name}"));
        }
        return (!rest.is_empty()).then(|| rest.to_string());
    }

    if path.starts_with("/api/datasets/") {
        let rest = &path[14..];
        let mut segments = rest.split('/');
        if let (Some(owner), Some(name)) = (segments.next(), segments.next()) {
            return Some(format!("{owner}/{name}"));
        }
        return (!rest.is_empty()).then(|| rest.to_string());
    }

    if path.starts_with("/api/spaces/") {
        let rest = &path[12..];
        let mut segments = rest.split('/');
        if let (Some(owner), Some(name)) = (segments.next(), segments.next()) {
            return Some(format!("{owner}/{name}"));
        }
        return (!rest.is_empty()).then(|| rest.to_string());
    }

    if let Some(download) = parse_hub_download_path(path) {
        return Some(download.repo);
    }

    None
}

#[derive(Debug, Clone)]
struct HubDownloadPath {
    repo: String,
    repo_type: hf_hub::RepoType,
    revision: String,
    file: String,
}

fn parse_hub_download_path(path: &str) -> Option<HubDownloadPath> {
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
    repo_type: Option<String>,
    #[serde(default)]
    revision: Option<String>,
}

#[derive(Serialize)]
struct FileInfo {
    repo: String,
    repo_type: String,
    file: String,
    revision: String,
    cached: bool,
    size: Option<u64>,
}

#[derive(Deserialize)]
struct ListFilesQuery {
    repo: String,
    #[serde(default)]
    repo_type: Option<String>,
    #[serde(default)]
    revision: Option<String>,
}

async fn list_hf_files(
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
    let repo_type_name = repo_type_name(repo_type).to_string();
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

async fn handle_hf_download(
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

async fn stream_hf_download(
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

async fn check_cache_exists(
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

fn parse_range_header(range: &str) -> Option<(u64, u64)> {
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

fn parse_repo_type(repo_type: Option<&str>) -> Result<hf_hub::RepoType, String> {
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

fn repo_type_name(repo_type: hf_hub::RepoType) -> &'static str {
    match repo_type {
        hf_hub::RepoType::Model => "model",
        hf_hub::RepoType::Dataset => "dataset",
        hf_hub::RepoType::Space => "space",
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use tower::ServiceExt;

    fn test_config(cache_dir: PathBuf) -> Config {
        Config {
            listen: "127.0.0.1:8080".parse().unwrap(),
            cache_dir,
            upstream: "https://huggingface.co".to_string(),
            access: crate::config::AccessConfig {
                whitelist: vec![],
                blacklist: vec![],
            },
        }
    }

    #[test]
    fn extracts_full_repo_from_api_paths() {
        assert_eq!(
            extract_repo_from_path("/api/models/microsoft/phi-4", ""),
            Some("microsoft/phi-4".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/api/datasets/HuggingFaceFW/fineweb", ""),
            Some("HuggingFaceFW/fineweb".to_string())
        );
        assert_eq!(
            extract_repo_from_path(
                "/_hf/download",
                "repo=meta-llama%2FLlama-3&file=config.json"
            ),
            Some("meta-llama/Llama-3".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/microsoft/phi-4/resolve/main/config.json", ""),
            Some("microsoft/phi-4".to_string())
        );
        assert_eq!(
            extract_repo_from_path("/datasets/HuggingFaceFW/fineweb/resolve/main/data.json", ""),
            Some("HuggingFaceFW/fineweb".to_string())
        );
    }

    #[test]
    fn parses_hub_download_paths() {
        let model = parse_hub_download_path("/microsoft/phi-4/resolve/main/config.json").unwrap();
        assert_eq!(model.repo, "microsoft/phi-4");
        assert_eq!(repo_type_name(model.repo_type), "model");
        assert_eq!(model.revision, "main");
        assert_eq!(model.file, "config.json");

        let dataset =
            parse_hub_download_path("/datasets/HuggingFaceFW/fineweb/resolve/main/data/train.json")
                .unwrap();
        assert_eq!(dataset.repo, "HuggingFaceFW/fineweb");
        assert_eq!(repo_type_name(dataset.repo_type), "dataset");
        assert_eq!(dataset.file, "data/train.json");

        let encoded =
            parse_hub_download_path("/org/model/resolve/refs%2Fpr%2F2/nested/file%20name.txt")
                .unwrap();
        assert_eq!(encoded.revision, "refs/pr/2");
        assert_eq!(encoded.file, "nested/file name.txt");

        assert!(parse_hub_download_path("/too/many/repo/segments/resolve/main/file").is_none());
    }

    #[test]
    fn glob_patterns_are_anchored_and_escaped() {
        let regexes = compile_patterns(&["org/model.v1".to_string(), "microsoft/*".to_string()]);

        assert!(regexes[0].is_match("org/model.v1"));
        assert!(!regexes[0].is_match("org/modelXv1"));
        assert!(!regexes[0].is_match("prefix/org/model.v1"));

        assert!(regexes[1].is_match("microsoft/phi-4"));
        assert!(!regexes[1].is_match("not-microsoft/phi-4"));
    }

    #[tokio::test]
    async fn lists_files_from_snapshot_for_revision() {
        let temp_dir = tempfile::tempdir().unwrap();
        let repo_root = temp_dir.path().join("models--org--model");
        let snapshot_root = repo_root.join("snapshots").join("abc123");
        std::fs::create_dir_all(snapshot_root.join("nested")).unwrap();
        std::fs::create_dir_all(repo_root.join("refs")).unwrap();
        std::fs::write(repo_root.join("refs").join("main"), "abc123").unwrap();
        std::fs::write(snapshot_root.join("config.json"), "{}").unwrap();
        std::fs::write(snapshot_root.join("nested").join("weights.bin"), "weights").unwrap();

        let app = router(test_config(temp_dir.path().to_path_buf()));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/_hf/files?repo=org/model&revision=main")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let files: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let names = files
            .as_array()
            .unwrap()
            .iter()
            .map(|file| file["file"].as_str().unwrap())
            .collect::<Vec<_>>();

        assert!(names.contains(&"config.json"));
        assert!(names.contains(&"nested/weights.bin"));
    }

    #[tokio::test]
    async fn serves_standard_resolve_path_from_cache() {
        let temp_dir = tempfile::tempdir().unwrap();
        let repo_root = temp_dir.path().join("models--org--model");
        let snapshot_root = repo_root.join("snapshots").join("abc123");
        std::fs::create_dir_all(&snapshot_root).unwrap();
        std::fs::create_dir_all(repo_root.join("refs")).unwrap();
        std::fs::write(repo_root.join("refs").join("main"), "abc123").unwrap();
        std::fs::write(snapshot_root.join("config.json"), "cached").unwrap();

        let app = router(test_config(temp_dir.path().to_path_buf()));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/org/model/resolve/main/config.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"cached");
    }

    #[tokio::test]
    async fn serves_standard_dataset_resolve_path_from_cache() {
        let temp_dir = tempfile::tempdir().unwrap();
        let repo_root = temp_dir.path().join("datasets--org--dataset");
        let snapshot_root = repo_root.join("snapshots").join("abc123").join("data");
        std::fs::create_dir_all(&snapshot_root).unwrap();
        std::fs::create_dir_all(repo_root.join("refs")).unwrap();
        std::fs::write(repo_root.join("refs").join("main"), "abc123").unwrap();
        std::fs::write(snapshot_root.join("train.json"), "dataset-cache").unwrap();

        let app = router(test_config(temp_dir.path().to_path_buf()));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/datasets/org/dataset/resolve/main/data/train.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"dataset-cache");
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
                    let mut builder = Response::builder()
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
                .and_then(parse_range_header);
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
