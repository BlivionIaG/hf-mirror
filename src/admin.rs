//! Admin API: what's cached, prefetching repos ahead of time, cache stats, Hub search.
//!
//! Disabled unless `admin_token` is set; every route requires `Authorization: Bearer <token>`.
//! The same operations back the MCP tools in `mcp.rs`.
//!
//! | Route | |
//! |---|---|
//! | `GET  /_mirror/cached` | repos/revisions in the cache |
//! | `GET  /_mirror/repo?repo=&type=&revision=&include=` | per-file cached status of a repo |
//! | `POST /_mirror/prefetch` `{repo, type?, revision?, include?}` | start a background download |
//! | `GET  /_mirror/jobs`, `GET /_mirror/jobs/{id}` | prefetch progress |
//! | `GET  /_mirror/stats` | disk usage + counters |
//! | `GET  /_mirror/usage?limit=&repo=` | free space, cache vs limit, size per repo and project |
//! | `POST /_mirror/evict` | run an eviction pass now (needs `max_cache_size`) |
//! | `GET  /_mirror/search?q=&type=&limit=` | Hub search, filtered by access rules |

#![allow(clippy::result_large_err)] // Err(Response) is the natural shape for handlers

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use percent_encoding::utf8_percent_encode;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::glob::Glob;
use crate::hub::{is_valid_repo_id, RepoType, ResolvePath, SEGMENT};
use crate::projects::RateLimit;
use crate::server::{ensure_cached, error, SharedState};

const MAX_JOBS_KEPT: usize = 100;
const MAX_TREE_PAGES: usize = 200;

// ---- errors -------------------------------------------------------------------------------

#[derive(Debug)]
pub struct OpError {
    pub status: StatusCode,
    pub message: String,
}

impl OpError {
    pub(crate) fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
    pub(crate) fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
}

impl std::fmt::Display for OpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub type OpResult = Result<Value, OpError>;

// ---- prefetch jobs ------------------------------------------------------------------------

#[derive(Default)]
pub struct Jobs {
    next_id: AtomicU64,
    jobs: Mutex<BTreeMap<u64, Arc<Job>>>,
}

pub struct Job {
    id: u64,
    repo_type: RepoType,
    repo: String,
    revision: String,
    include: Vec<String>,
    /// Replication project that started this job, if any.
    project: Option<String>,
    started_at: u64,
    files_done: AtomicU64,
    files_skipped: AtomicU64,
    files_already_cached: AtomicU64,
    bytes_done: AtomicU64,
    state: Mutex<JobState>,
}

/// Status of a prefetch job, of one repo in a project sync, or of a whole sync run. Serialized
/// in snake_case, which is also what a project's `state.json` stores.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Status {
    #[default]
    Pending,
    Listing,
    Downloading,
    /// A sync run in progress.
    Running,
    Done,
    /// Some repos of a sync run are incomplete.
    Partial,
    /// The sync window closed before every file was started.
    Stopped,
    OverQuota,
    Failed,
    /// A sync run whose node went away.
    Interrupted,
}

impl Status {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Status::Pending => "pending",
            Status::Listing => "listing",
            Status::Downloading => "downloading",
            Status::Running => "running",
            Status::Done => "done",
            Status::Partial => "partial",
            Status::Stopped => "stopped",
            Status::OverQuota => "over_quota",
            Status::Failed => "failed",
            Status::Interrupted => "interrupted",
        }
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Default, Serialize)]
struct JobState {
    status: Status,
    commit: Option<String>,
    files_total: u64,
    bytes_total: u64,
    error: Option<String>,
    failures: Vec<Value>,
    finished_at: Option<u64>,
}

impl Job {
    pub(crate) fn view(&self) -> Value {
        let st = self.state.lock().unwrap().clone();
        json!({
            "id": self.id,
            "repo_type": type_name(self.repo_type),
            "repo": self.repo,
            "revision": self.revision,
            "include": self.include,
            "project": self.project,
            "status": st.status,
            "commit": st.commit,
            "files_total": st.files_total,
            "files_done": self.files_done.load(Ordering::Relaxed),
            "files_already_cached": self.files_already_cached.load(Ordering::Relaxed),
            "files_skipped": self.files_skipped.load(Ordering::Relaxed),
            "bytes_total": st.bytes_total,
            "bytes_done": self.bytes_done.load(Ordering::Relaxed),
            "failures": st.failures,
            "error": st.error,
            "started_at": self.started_at,
            "finished_at": st.finished_at,
        })
    }

    pub(crate) fn is_running(&self) -> bool {
        matches!(
            self.state.lock().unwrap().status,
            Status::Listing | Status::Downloading
        )
    }

    fn set(&self, f: impl FnOnce(&mut JobState)) {
        f(&mut self.state.lock().unwrap());
    }
}

use crate::localtime::unix_now as now;

// ---- operations ---------------------------------------------------------------------------

pub fn parse_type(t: Option<&str>) -> Result<RepoType, OpError> {
    match t.unwrap_or("model") {
        "model" | "models" => Ok(RepoType::Model),
        "dataset" | "datasets" => Ok(RepoType::Dataset),
        "space" | "spaces" => Ok(RepoType::Space),
        "kernel" | "kernels" => Ok(RepoType::Kernel),
        other => Err(OpError::bad(format!(
            "unknown repo type '{other}' (model, dataset, space, kernel)"
        ))),
    }
}

pub(crate) fn type_name(t: RepoType) -> &'static str {
    match t {
        RepoType::Model => "model",
        RepoType::Dataset => "dataset",
        RepoType::Space => "space",
        RepoType::Kernel => "kernel",
    }
}

pub(crate) fn check_repo(state: &SharedState, t: RepoType, repo: &str) -> Result<(), OpError> {
    if !is_valid_repo_id(repo) {
        return Err(OpError::bad(format!("invalid repo id '{repo}'")));
    }
    state.check_access(t, repo).map_err(|_| {
        OpError::new(
            StatusCode::FORBIDDEN,
            format!("{repo} is denied by the mirror's access rules"),
        )
    })
}

/// Whether `path` passes a job's `include` patterns (none: every file does).
pub(crate) fn included(patterns: &[Glob], path: &str) -> bool {
    patterns.is_empty() || patterns.iter().any(|re| re.is_match(path))
}

/// fnmatch-style patterns, like `allow_patterns` in huggingface_hub (`*` also matches `/`).
pub(crate) fn compile_include(patterns: &[String]) -> Result<Vec<Glob>, OpError> {
    Ok(patterns.iter().map(|p| Glob::path_pattern(p)).collect())
}

/// List a repo's files at `revision` from upstream: (commit, [(path, size)]).
pub(crate) async fn upstream_listing(
    state: &SharedState,
    t: RepoType,
    repo: &str,
    revision: &str,
) -> Result<(String, Vec<(String, u64)>), OpError> {
    if state.config.offline {
        return Err(OpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "mirror is offline",
        ));
    }
    let base = format!("{}/api/{}/{repo}", state.config.upstream, t.plural());
    let get = |url: String| {
        let mut req = state.api_client.get(url);
        if let Some(auth) = state.upstream_auth(&HeaderMap::new(), true) {
            req = req.header(header::AUTHORIZATION, auth);
        }
        state.metrics.upstream(req)
    };
    let upstream_err =
        |e: reqwest::Error| OpError::new(StatusCode::BAD_GATEWAY, format!("upstream: {e}"));

    let resp = get(format!(
        "{base}/revision/{}",
        utf8_percent_encode(revision, SEGMENT)
    ))
    .await
    .map_err(upstream_err)?;
    if !resp.status().is_success() {
        return Err(OpError::new(
            StatusCode::BAD_GATEWAY,
            format!("upstream returned {} for {repo}@{revision}", resp.status()),
        ));
    }
    let info: Value = resp.json().await.map_err(|e| {
        state.metrics.body_error(&e);
        upstream_err(e)
    })?;
    let commit = info["sha"]
        .as_str()
        .filter(|c| crate::hub::is_commit(c))
        .ok_or_else(|| OpError::new(StatusCode::BAD_GATEWAY, "upstream sent no commit id"))?
        .to_string();

    let mut files = Vec::new();
    let mut url = Some(format!("{base}/tree/{commit}?recursive=true&expand=false"));
    for _ in 0..MAX_TREE_PAGES {
        let Some(u) = url.take() else { break };
        let resp = get(u).await.map_err(upstream_err)?;
        if !resp.status().is_success() {
            return Err(OpError::new(
                StatusCode::BAD_GATEWAY,
                format!("tree listing returned {}", resp.status()),
            ));
        }
        url = match next_link(resp.headers()) {
            Some(next) => Some(same_origin(&state.config.upstream, &next).ok_or_else(|| {
                OpError::new(
                    StatusCode::BAD_GATEWAY,
                    "upstream pagination link points to another host",
                )
            })?),
            None => None,
        };
        let entries: Vec<Value> = resp.json().await.map_err(|e| {
            state.metrics.body_error(&e);
            upstream_err(e)
        })?;
        for e in entries {
            if e["type"] == "file" {
                if let Some(path) = e["path"].as_str() {
                    if !crate::hub::is_safe_file_path(path) {
                        warn!("skipping unsafe path {path:?} listed in {repo}");
                        continue;
                    }
                    files.push((path.to_string(), e["size"].as_u64().unwrap_or(0)));
                }
            }
        }
    }
    if url.is_some() {
        // Never treat a cut-off listing as the whole repo (a project would pin a subset).
        return Err(OpError::new(
            StatusCode::BAD_GATEWAY,
            format!("{repo} has more than {MAX_TREE_PAGES} pages of files; listing incomplete"),
        ));
    }
    Ok((commit, files))
}

/// The pagination URL to follow, only if it stays on the upstream Hub: it is fetched with the
/// mirror's token. Relative links are resolved against `upstream`.
fn same_origin(upstream: &str, link: &str) -> Option<String> {
    if link.starts_with('/') && !link.starts_with("//") {
        return Some(format!("{upstream}{link}"));
    }
    let base = reqwest::Url::parse(upstream).ok()?;
    let url = reqwest::Url::parse(link).ok()?;
    (url.scheme() == base.scheme()
        && url.host_str() == base.host_str()
        && url.port_or_known_default() == base.port_or_known_default()
        && url.username().is_empty()
        && url.password().is_none())
    .then(|| url.to_string())
}

/// `Link: <https://…?cursor=…>; rel="next"` pagination used by the Hub's tree API.
fn next_link(headers: &reqwest::header::HeaderMap) -> Option<String> {
    let link = headers.get(header::LINK)?.to_str().ok()?;
    link.split(',').find_map(|part| {
        let (url, params) = part.split_once(';')?;
        params.contains("rel=\"next\"").then(|| {
            url.trim()
                .trim_start_matches('<')
                .trim_end_matches('>')
                .to_string()
        })
    })
}

pub async fn list_cached(state: &SharedState) -> OpResult {
    let repos = state.store.catalog().await;
    Ok(json!({ "repos": repos }))
}

/// Which files of a repo revision are in the mirror. Uses the Hub's file list when reachable,
/// otherwise what the mirror has seen before.
pub async fn repo_status(
    state: &SharedState,
    t: RepoType,
    repo: &str,
    revision: &str,
    include: &[String],
) -> OpResult {
    check_repo(state, t, repo)?;
    let patterns = compile_include(include)?;
    let wanted = |p: &str| included(&patterns, p);

    match upstream_listing(state, t, repo, revision).await {
        Ok((commit, files)) => {
            let mut out = Vec::new();
            let (mut cached_files, mut cached_bytes, mut total_bytes) = (0u64, 0u64, 0u64);
            for (path, size) in files.into_iter().filter(|(p, _)| wanted(p)) {
                let rp = ResolvePath {
                    repo_type: t,
                    repo: repo.to_string(),
                    revision: commit.clone(),
                    file: path.clone(),
                };
                let cached = match state.store.read_meta(&rp, &commit).await {
                    Some(meta) => state.store.has_blob(&meta.etag).await,
                    None => false,
                };
                total_bytes += size;
                if cached {
                    cached_files += 1;
                    cached_bytes += size;
                }
                out.push(json!({ "path": path, "size": size, "cached": cached }));
            }
            Ok(json!({
                "repo": repo, "repo_type": type_name(t), "revision": revision, "commit": commit,
                "source": "upstream",
                "files_total": out.len(), "files_cached": cached_files,
                "bytes_total": total_bytes, "bytes_cached": cached_bytes,
                "fully_cached": cached_files as usize == out.len(),
                "files": out,
            }))
        }
        Err(e) => {
            // Offline: report what the mirror knows from earlier requests.
            let known = state
                .store
                .catalog()
                .await
                .into_iter()
                .find(|r| r.repo_type == type_name(t) && r.repo.eq_ignore_ascii_case(repo));
            match known {
                Some(r) => Ok(json!({
                    "repo": repo, "repo_type": type_name(t), "revision": revision,
                    "commit": r.refs.get(revision).cloned().unwrap_or_else(|| revision.to_string()),
                    "source": "local metadata (upstream unavailable: partial view)",
                    "upstream_error": e.message,
                    "cached": r,
                })),
                None => Err(OpError::new(
                    e.status,
                    format!("{} and nothing cached for {repo}", e.message),
                )),
            }
        }
    }
}

pub async fn prefetch(
    state: &SharedState,
    t: RepoType,
    repo: &str,
    revision: &str,
    include: Vec<String>,
) -> OpResult {
    check_repo(state, t, repo)?;
    if state.config.offline {
        return Err(OpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "mirror is offline",
        ));
    }
    let patterns = compile_include(&include)?;

    // Same request already running: return it instead of starting a duplicate.
    {
        let jobs = state.jobs.jobs.lock().unwrap();
        if let Some(job) = jobs.values().find(|j| {
            j.is_running()
                && j.repo_type == t
                && j.repo == repo
                && j.revision == revision
                && j.include == include
        }) {
            return Ok(job.view());
        }
    }

    let job = new_job(state, t, repo, revision, include, None);
    info!(
        "prefetch #{}: {} {repo}@{revision} {:?}",
        job.id,
        t.plural(),
        job.include
    );
    tokio::spawn(run_prefetch(state.clone(), job.clone(), patterns));
    Ok(job.view())
}

/// Register a new job (status "listing") in the job list.
pub(crate) fn new_job(
    state: &SharedState,
    t: RepoType,
    repo: &str,
    revision: &str,
    include: Vec<String>,
    project: Option<String>,
) -> Arc<Job> {
    let job = Arc::new(Job {
        id: state.jobs.next_id.fetch_add(1, Ordering::Relaxed) + 1,
        repo_type: t,
        repo: repo.to_string(),
        revision: revision.to_string(),
        include,
        project,
        started_at: now(),
        files_done: AtomicU64::new(0),
        files_skipped: AtomicU64::new(0),
        files_already_cached: AtomicU64::new(0),
        bytes_done: AtomicU64::new(0),
        state: Mutex::new(JobState {
            status: Status::Listing,
            ..Default::default()
        }),
    });
    let mut jobs = state.jobs.jobs.lock().unwrap();
    jobs.insert(job.id, job.clone());
    while jobs.len() > MAX_JOBS_KEPT {
        let Some(oldest) = jobs
            .iter()
            .find(|(_, j)| !j.is_running())
            .map(|(id, _)| *id)
        else {
            break;
        };
        jobs.remove(&oldest);
    }
    job
}

impl Job {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn status(&self) -> Status {
        self.state.lock().unwrap().status
    }

    pub(crate) fn error(&self) -> Option<String> {
        self.state.lock().unwrap().error.clone()
    }

    pub(crate) fn fail(&self, error: String) {
        self.set(|s| {
            s.status = Status::Failed;
            s.error = Some(error);
            s.finished_at = Some(now());
        });
    }
}

/// How a job downloads its files.
pub(crate) struct FetchOptions {
    pub concurrency: usize,
    /// Throttle for the downloads this job starts.
    pub limit: Option<Arc<RateLimit>>,
    /// Don't start new files after this (local time); in-flight files finish.
    pub deadline: Option<crate::localtime::DateTime>,
    /// Also receives each fetched file as soon as it is in the store.
    pub sink: Option<Arc<Mutex<Vec<FetchedFile>>>>,
    /// Shared budget: one permit per file in flight (across every job using it).
    pub slots: Option<Arc<tokio::sync::Semaphore>>,
}

/// A file a job made sure is in the blob store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FetchedFile {
    pub path: String,
    pub etag: String,
    pub size: Option<u64>,
}

/// Download `files` of `commit` into the blob store, updating the job as it goes. Sets the
/// final job status: "done", "failed" (some files failed) or "stopped" (deadline reached).
pub(crate) async fn fetch_files(
    state: &SharedState,
    job: &Arc<Job>,
    commit: &str,
    files: Vec<(String, u64)>,
    opts: FetchOptions,
) -> Vec<FetchedFile> {
    job.set(|s| {
        s.status = Status::Downloading;
        s.commit = Some(commit.to_string());
        s.files_total = files.len() as u64;
        s.bytes_total = files.iter().map(|(_, size)| size).sum();
    });
    let fetched = Mutex::new(Vec::new());
    let past_deadline = || {
        opts.deadline
            .is_some_and(|d| crate::localtime::DateTime::now_local() >= d)
    };
    futures_util::stream::iter(files)
        .for_each_concurrent(opts.concurrency.max(1), |(path, size)| {
            let (fetched, limit, sink, slots) = (
                &fetched,
                opts.limit.clone(),
                opts.sink.clone(),
                opts.slots.clone(),
            );
            async move {
                let _permit = match slots {
                    Some(slots) => slots.acquire_owned().await.ok(),
                    None => None,
                };
                if past_deadline() {
                    job.files_skipped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let rp = ResolvePath {
                    repo_type: job.repo_type,
                    repo: job.repo.clone(),
                    revision: commit.to_string(),
                    file: path.clone(),
                };
                match ensure_cached(state, &rp, limit).await {
                    Ok((meta, already)) => {
                        if already {
                            job.files_already_cached.fetch_add(1, Ordering::Relaxed);
                        }
                        job.files_done.fetch_add(1, Ordering::Relaxed);
                        job.bytes_done.fetch_add(size, Ordering::Relaxed);
                        let file = FetchedFile {
                            path,
                            etag: meta.etag,
                            size: meta.size,
                        };
                        if let Some(sink) = &sink {
                            sink.lock().unwrap().push(file.clone());
                        }
                        fetched.lock().unwrap().push(file);
                    }
                    Err(e) => job.set(|s| s.failures.push(json!({ "path": path, "error": e }))),
                }
            }
        })
        .await;

    let failed = job.state.lock().unwrap().failures.len();
    let skipped = job.files_skipped.load(Ordering::Relaxed);
    info!(
        "job #{} finished: {} files, {failed} failed, {skipped} not started",
        job.id,
        job.files_done.load(Ordering::Relaxed)
    );
    job.set(|s| {
        s.status = if failed > 0 {
            s.error = Some(format!("{failed} file(s) failed"));
            Status::Failed
        } else if skipped > 0 {
            s.error = Some(format!("{skipped} file(s) not started: sync window closed"));
            Status::Stopped
        } else {
            Status::Done
        };
        s.finished_at = Some(now());
    });
    fetched.into_inner().unwrap()
}

async fn run_prefetch(state: SharedState, job: Arc<Job>, patterns: Vec<Glob>) {
    let (commit, files) =
        match upstream_listing(&state, job.repo_type, &job.repo, &job.revision).await {
            Ok(listing) => listing,
            Err(e) => {
                warn!("prefetch #{} failed: {e}", job.id);
                job.fail(e.message);
                return;
            }
        };
    let files: Vec<_> = files
        .into_iter()
        .filter(|(p, _)| included(&patterns, p))
        .collect();
    let opts = FetchOptions {
        concurrency: state.config.max_concurrent_downloads,
        limit: None,
        deadline: None,
        sink: None,
        slots: None,
    };
    fetch_files(&state, &job, &commit, files, opts).await;
}

pub fn job_status(state: &SharedState, id: Option<u64>) -> OpResult {
    let jobs = state.jobs.jobs.lock().unwrap();
    match id {
        Some(id) => jobs
            .get(&id)
            .map(|j| j.view())
            .ok_or_else(|| OpError::new(StatusCode::NOT_FOUND, format!("no job {id}"))),
        None => Ok(json!({ "jobs": jobs.values().rev().map(|j| j.view()).collect::<Vec<_>>() })),
    }
}

pub async fn stats(state: &SharedState) -> OpResult {
    let (blobs, bytes, partial) = state.store.blob_stats().await;
    // statvfs can block on a slow or unreachable network mount: keep it off the runtime.
    let root = state.store.root().to_path_buf();
    let space = tokio::task::spawn_blocking(move || crate::usage::filesystem_space(&root))
        .await
        .ok()
        .flatten();
    let (xet_ranges, xet_bytes, _) = crate::xet::stats(state.store.root()).await;
    let m = &state.metrics;
    let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
    Ok(json!({
        "cache_dir": state.store.root(),
        "blobs": blobs,
        "blob_bytes": bytes,
        "downloads_in_progress": partial,
        "xet_enabled": state.xet.is_some(),
        "xet_ranges": xet_ranges,
        "xet_bytes": xet_bytes,
        "offline": state.config.offline,
        "counters": {
            "cache_hits": load(&m.cache_hits),
            "cache_misses": load(&m.cache_misses),
            "downloads_completed": load(&m.downloads_completed),
            "downloads_failed": load(&m.downloads_failed),
            "upstream_bytes": load(&m.upstream_bytes),
            "served_cache_bytes": load(&m.served_cache_bytes),
            "served_upstream_bytes": load(&m.served_upstream_bytes),
            "downloads_in_flight": load(&m.downloads_in_flight),
            "offline_fallbacks": load(&m.offline_fallbacks),
            "access_denied": load(&m.access_denied),
            "evicted_blobs": load(&m.evicted_blobs),
            "evicted_bytes": load(&m.evicted_bytes),
            "xet_reconstructions": load(&m.xet_reconstructions),
            "xet_range_hits": load(&m.xet_range_hits),
            "xet_range_misses": load(&m.xet_range_misses),
            "xet_files_verified": load(&m.xet_files_verified),
            "xet_verify_failures": load(&m.xet_verify_failures),
        },
        "eviction": crate::evict::status(state).await,
        "filesystem": space
            .map(|(total, free)| json!({ "total_bytes": total, "free_bytes": free })),
    }))
}

/// Search the Hub; results the access rules would block are dropped.
pub async fn search(state: &SharedState, query: &str, t: RepoType, limit: u64) -> OpResult {
    if state.config.offline {
        return Err(OpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "mirror is offline",
        ));
    }
    let limit = limit.clamp(1, 50);
    let url = format!("{}/api/{}", state.config.upstream, t.plural());
    let req = state.api_client.get(url).query(&[
        ("search", query),
        ("limit", &(limit * 2).to_string()),
        ("sort", "downloads"),
    ]);
    let resp = state
        .metrics
        .upstream(req)
        .await
        .map_err(|e| OpError::new(StatusCode::BAD_GATEWAY, format!("upstream: {e}")))?;
    if !resp.status().is_success() {
        return Err(OpError::new(
            StatusCode::BAD_GATEWAY,
            format!("upstream returned {}", resp.status()),
        ));
    }
    let items: Vec<Value> = resp.json().await.map_err(|e| {
        state.metrics.body_error(&e);
        OpError::new(StatusCode::BAD_GATEWAY, format!("upstream: {e}"))
    })?;
    let cached: std::collections::HashSet<String> = state
        .store
        .catalog()
        .await
        .into_iter()
        .filter(|r| r.revisions.iter().any(|v| v.files_cached > 0))
        .map(|r| format!("{}:{}", r.repo_type, r.repo.to_lowercase()))
        .collect();
    let results: Vec<Value> = items
        .into_iter()
        .filter_map(|item| {
            let id = item["id"].as_str()?.to_string();
            state.access.is_allowed(t, &id).then(|| {
                json!({
                    "id": id,
                    "downloads": item["downloads"],
                    "likes": item["likes"],
                    "gated": item["gated"],
                    "cached_in_mirror": cached.contains(&format!("{}:{}", type_name(t), id.to_lowercase())),
                })
            })
        })
        .take(limit as usize)
        .collect();
    Ok(json!({ "query": query, "repo_type": type_name(t), "results": results }))
}

// ---- HTTP ---------------------------------------------------------------------------------

/// Middleware for every admin route (`/_mirror/*`, `/mcp`): 404 when admin features are off,
/// 401 without the admin token. Runs before the handler parses anything from the request.
pub(crate) async fn require_token(
    State(state): State<SharedState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    match authorize(&state, req.headers()) {
        Ok(()) => next.run(req).await,
        Err(resp) => resp,
    }
}

/// `Ok(())` if admin features are enabled and the request carries the admin token.
fn authorize(state: &SharedState, headers: &HeaderMap) -> Result<(), Response> {
    let Some(expected) = state.config.admin_token.as_deref() else {
        return Err(error(
            StatusCode::NOT_FOUND,
            "NotFound",
            "Not served by this mirror",
        ));
    };
    let given = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if constant_time_eq(given.as_bytes(), expected.as_bytes()) {
        Ok(())
    } else {
        Err(error(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "Admin token required",
        ))
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    use sha2::Digest;
    // Compare fixed-size digests so neither length nor content leaks through timing.
    let (x, y) = (sha2::Sha256::digest(a), sha2::Sha256::digest(b));
    x.iter()
        .zip(y.iter())
        .fold(0u8, |acc, (p, q)| acc | (p ^ q))
        == 0
}

pub(crate) fn respond(result: OpResult) -> Response {
    match result {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(e.status, "AdminError", &e.message),
    }
}

#[derive(Deserialize)]
struct RepoQuery {
    repo: String,
    #[serde(rename = "type")]
    repo_type: Option<String>,
    revision: Option<String>,
    /// Comma-separated patterns.
    include: Option<String>,
}

#[derive(Deserialize)]
struct PrefetchBody {
    repo: String,
    #[serde(rename = "type")]
    repo_type: Option<String>,
    revision: Option<String>,
    #[serde(default)]
    include: Vec<String>,
}

#[derive(Deserialize)]
struct UsageQuery {
    limit: Option<u64>,
    repo: Option<String>,
}

#[derive(Deserialize)]
struct SearchQuery {
    q: String,
    #[serde(rename = "type")]
    repo_type: Option<String>,
    limit: Option<u64>,
}

pub fn split_patterns(s: Option<&str>) -> Vec<String> {
    s.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

/// The admin API's routes. They carry no auth of their own: `server::apps` wraps them (with
/// the project and MCP routes) in [`require_token`].
pub fn routes() -> Router<SharedState> {
    Router::new()
        .route(
            "/_mirror/cached",
            get(|State(s): State<SharedState>| async move { respond(list_cached(&s).await) }),
        )
        .route(
            "/_mirror/repo",
            get(
                |State(s): State<SharedState>, Query(q): Query<RepoQuery>| async move {
                    let t = match parse_type(q.repo_type.as_deref()) {
                        Ok(t) => t,
                        Err(e) => return respond(Err(e)),
                    };
                    let include = split_patterns(q.include.as_deref());
                    let revision = q.revision.as_deref().unwrap_or("main");
                    respond(repo_status(&s, t, &q.repo, revision, &include).await)
                },
            ),
        )
        .route(
            "/_mirror/prefetch",
            post(
                |State(s): State<SharedState>, Json(b): Json<PrefetchBody>| async move {
                    let t = match parse_type(b.repo_type.as_deref()) {
                        Ok(t) => t,
                        Err(e) => return respond(Err(e)),
                    };
                    let revision = b.revision.as_deref().unwrap_or("main");
                    respond(prefetch(&s, t, &b.repo, revision, b.include).await)
                },
            ),
        )
        .route(
            "/_mirror/jobs",
            get(|State(s): State<SharedState>| async move { respond(job_status(&s, None)) }),
        )
        .route(
            "/_mirror/jobs/{id}",
            get(
                |State(s): State<SharedState>, Path(id): Path<u64>| async move {
                    respond(job_status(&s, Some(id)))
                },
            ),
        )
        .route(
            "/_mirror/stats",
            get(|State(s): State<SharedState>| async move { respond(stats(&s).await) }),
        )
        .route(
            "/_mirror/usage",
            get(
                |State(s): State<SharedState>, Query(q): Query<UsageQuery>| async move {
                    let limit = q.limit.unwrap_or(50) as usize;
                    respond(crate::usage::disk_usage(&s, limit, q.repo.as_deref()).await)
                },
            ),
        )
        .route(
            "/_mirror/evict",
            post(
                |State(s): State<SharedState>| async move { respond(crate::evict::run(&s).await) },
            ),
        )
        .route(
            "/_mirror/search",
            get(
                |State(s): State<SharedState>, Query(q): Query<SearchQuery>| async move {
                    let t = match parse_type(q.repo_type.as_deref()) {
                        Ok(t) => t,
                        Err(e) => return respond(Err(e)),
                    };
                    respond(search(&s, &q.q, t, q.limit.unwrap_or(10)).await)
                },
            ),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_keep_their_names() {
        // Projects' `state.json` (also read by `hf-mirror zfs sync`) stores these names.
        for st in [
            Status::Pending,
            Status::Listing,
            Status::Downloading,
            Status::Running,
            Status::Done,
            Status::Partial,
            Status::Stopped,
            Status::OverQuota,
            Status::Failed,
            Status::Interrupted,
        ] {
            let json = serde_json::to_value(st).unwrap();
            assert_eq!(json, st.as_str());
            assert_eq!(serde_json::from_value::<Status>(json).unwrap(), st);
        }
        assert_eq!(Status::OverQuota.as_str(), "over_quota");
    }

    #[test]
    fn pagination_stays_on_upstream() {
        let up = "https://huggingface.co";
        assert_eq!(
            same_origin(up, "https://huggingface.co/api/models/a/b/tree/x?cursor=1").as_deref(),
            Some("https://huggingface.co/api/models/a/b/tree/x?cursor=1")
        );
        assert_eq!(
            same_origin(up, "/api/models/a/b/tree/x?cursor=1").as_deref(),
            Some("https://huggingface.co/api/models/a/b/tree/x?cursor=1")
        );
        for bad in [
            "https://evil.example/steal",
            "//evil.example/steal",
            "http://huggingface.co/api",
            "https://huggingface.co:8443/api",
            "https://huggingface.co.evil.example/api",
            "https://user@huggingface.co/api",
            "not a url",
        ] {
            assert!(same_origin(up, bad).is_none(), "{bad}");
        }
    }
}
