//! HTTP front: speaks the subset of the Hub protocol that `huggingface_hub` and friends use
//! when pointed at the mirror with `HF_ENDPOINT`.
//!
//! * `HEAD|GET /{repo}/resolve/{rev}/{file}` (also `/datasets/...`, `/spaces/...`): resolved to a
//!   commit + etag via upstream (or the local cache when offline), served from the blob store,
//!   downloading and verifying it on first use. XET headers are dropped so XET-aware clients
//!   download through the mirror instead of going straight to the XET CAS.
//! * `/api/*`: proxied; successful JSON `GET`s are cached and served when upstream is down.

#![allow(clippy::result_large_err)] // Err(Response) is the natural shape for handlers

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use futures_util::StreamExt;
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::access::{AccessControl, Decision};
use crate::config::Config;
use crate::hub::{self, is_commit, ApiTarget, RepoType, ResolvePath};
use crate::metrics::{InFlight, Metrics, Source, UpstreamError};
use crate::projects::RateLimit;
use crate::store::{normalize_etag, Download, FileMeta, Store};

const X_REPO_COMMIT: &str = "x-repo-commit";
const X_LINKED_ETAG: &str = "x-linked-etag";
const X_LINKED_SIZE: &str = "x-linked-size";
const X_XET_HASH: &str = "x-xet-hash";
const X_XET_REFRESH_ROUTE: &str = "x-xet-refresh-route";
/// API responses larger than this are streamed through without caching.
const MAX_CACHED_API_BODY: usize = 32 << 20;
const DOWNLOAD_ATTEMPTS: usize = 4;
/// Upper bound on remembered branch/tag resolutions; expired entries are pruned past it.
const MAX_REVISION_ENTRIES: usize = 50_000;

pub struct AppState {
    pub config: Config,
    pub store: Store,
    pub access: AccessControl,
    hosts: crate::hosts::HostPolicy,
    pub metrics: Metrics,
    /// Client for metadata/API calls: never follows redirects (they're relayed to the client).
    pub(crate) api_client: reqwest::Client,
    /// Client for file downloads: follows the Hub's redirects to its CDN / XET bridge.
    pub(crate) download_client: reqwest::Client,
    pub(crate) download_slots: Semaphore,
    revisions: Mutex<HashMap<ResolvePath, (FileMeta, Instant)>>,
    /// Upstream metadata lookups in flight, per file and token scope: concurrent requests for
    /// the same file wait for the first one's answer instead of each asking upstream.
    meta_inflight: Mutex<HashMap<InflightKey, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) jobs: crate::admin::Jobs,
    pub(crate) projects: crate::projects::Projects,
    /// XET CAS front (`config.xet`).
    pub(crate) xet: Option<crate::xet::Xet>,
}

pub type SharedState = Arc<AppState>;

/// A file and the token scope its metadata is looked up with.
type InflightKey = (ResolvePath, Option<String>);

/// The mirror's HTTP apps, sharing one state.
pub struct Apps {
    /// Everything (the public mirror port). Serves `/metrics` too unless `metrics_listen` is set.
    pub main: Router,
    /// Only `/metrics` and `/health`, for `metrics_listen` (`None` when it isn't set).
    pub metrics: Option<Router>,
}

/// The main app (see `apps`). With `metrics_listen` set it has no `/metrics`.
pub fn router(config: Config) -> anyhow::Result<Router> {
    Ok(apps(config)?.main)
}

pub fn apps(config: Config) -> anyhow::Result<Apps> {
    let state = Arc::new(AppState::new(config)?);
    crate::projects::start_scheduler(&state);
    crate::evict::start(&state);
    start_api_cache_pruning(&state);
    let separate_metrics = state.config.metrics_listen.is_some();
    let mut main = Router::new().route("/health", get(health));
    if !separate_metrics {
        main = main.route("/metrics", get(metrics));
    }
    // Every admin route (API, projects, MCP) behind one token check, so a new route can't
    // forget it.
    let admin = Router::new()
        .merge(crate::admin::routes())
        .merge(crate::projects::routes())
        .merge(crate::mcp::routes())
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            crate::admin::require_token,
        ));
    let main = main
        .merge(admin)
        .merge(crate::xet::routes())
        .fallback(dispatch)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            check_host,
        ))
        .with_state(state.clone());
    // No `Host` check here: this listener only serves read-only counters, has no CORS or
    // credentials a rebinding page could exploit, and Prometheus scrapes it by `IP:port`
    // or by whatever name service discovery gives it.
    let metrics = separate_metrics.then(|| {
        Router::new()
            .route("/health", get(health))
            .route("/metrics", get(metrics))
            .with_state(state)
    });
    Ok(Apps { main, metrics })
}

async fn health() -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({"status": "ok"}))
}

/// Keep `meta/api/` bounded even when nothing writes to it for a while (old entries expire).
fn start_api_cache_pruning(state: &SharedState) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let weak = Arc::downgrade(state);
    tokio::spawn(async move {
        loop {
            let Some(state) = weak.upgrade() else { return };
            state.store.spawn_prune_api();
            drop(state);
            tokio::time::sleep(crate::store::API_PRUNE_INTERVAL).await;
        }
    });
}

impl AppState {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        // reqwest is built without a default TLS crypto backend; use ring (no-op if set).
        let _ = rustls::crypto::ring::default_provider().install_default();
        let user_agent = concat!("hf-mirror/", env!("CARGO_PKG_VERSION"));
        let api_client = reqwest::Client::builder()
            .user_agent(user_agent)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(60))
            .build()?;
        let download_client = reqwest::Client::builder()
            .user_agent(user_agent)
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(120))
            .build()?;
        let xet = match config.xet {
            true => Some(crate::xet::Xet::new(&config.cache_dir)?),
            false => None,
        };
        Ok(Self {
            xet,
            store: Store::new(&config.cache_dir)?.with_project_storage(config.project_storage),
            access: AccessControl::new(&config.access)?,
            hosts: crate::hosts::HostPolicy::new(&config.allowed_hosts),
            metrics: Metrics::default(),
            api_client,
            download_client,
            download_slots: Semaphore::new(config.max_concurrent_downloads.max(1)),
            revisions: Mutex::new(HashMap::new()),
            meta_inflight: Mutex::new(HashMap::new()),
            jobs: crate::admin::Jobs::default(),
            projects: crate::projects::Projects::new(&config)?,
            config,
        })
    }

    /// `Authorization` to send upstream: the client's own, else the configured token.
    /// The mirror's token is only lent for repo-scoped reads (that passed the access check),
    /// never for account-level endpoints such as `/api/whoami-v2`.
    pub(crate) fn upstream_auth(
        &self,
        headers: &HeaderMap,
        lend_token: bool,
    ) -> Option<HeaderValue> {
        headers.get(header::AUTHORIZATION).cloned().or_else(|| {
            self.config
                .hf_token
                .as_ref()
                .filter(|_| lend_token)
                .and_then(|t| HeaderValue::from_str(&format!("Bearer {t}")).ok())
        })
    }

    /// Who file metadata obtained with these request headers may be shown to: `None` when it
    /// came from the anonymous Hub or the mirror's own token (every LAN client gets those), or
    /// a hash of the client's own credential, which may unlock private repos nobody else can see.
    pub(crate) fn auth_scope(&self, headers: &HeaderMap) -> Option<String> {
        let own = headers.get(header::AUTHORIZATION)?;
        if self.upstream_auth(&HeaderMap::new(), true).as_ref() == Some(own) {
            return None;
        }
        Some(crate::store::sha256_hex(own.as_bytes()))
    }

    pub(crate) fn check_access(&self, repo_type: RepoType, repo: &str) -> Result<(), Response> {
        let reason = match self.access.check(repo_type, repo) {
            Decision::Allowed => return Ok(()),
            Decision::Denied(rule) => format!("matches deny rule '{rule}'"),
            Decision::NotAllowed => "matches no allow rule".to_string(),
        };
        Metrics::inc(&self.metrics.access_denied);
        warn!("access denied: {} {repo} {reason}", repo_type.plural());
        Err(error(
            StatusCode::FORBIDDEN,
            "RepoNotAllowed",
            "Repository access denied by mirror policy",
        ))
    }
}

/// Refuse requests addressed to a host name the mirror doesn't know (DNS rebinding).
async fn check_host(
    State(state): State<SharedState>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()));
    if state.hosts.allows(host) {
        return next.run(req).await;
    }
    warn!(
        "refused request for host {:?}: add it to allowed_hosts (HF_MIRROR_ALLOWED_HOSTS) if \
         clients legitimately use this name",
        host.unwrap_or_default()
    );
    error(
        StatusCode::MISDIRECTED_REQUEST,
        "HostNotAllowed",
        "Unknown host name; add it to the mirror's allowed_hosts",
    )
}

async fn metrics(State(state): State<SharedState>) -> impl IntoResponse {
    crate::metrics::refresh_cache_size(&state).await;
    let max = state.config.max_cache_size.map(|m| m.0);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render(max),
    )
}

async fn dispatch(State(state): State<SharedState>, req: Request) -> Response {
    let path = req.uri().path().to_string();
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        if let Some(rp) = hub::parse_resolve(&path) {
            return resolve(state, req.method().clone(), req.headers().clone(), rp).await;
        }
    }
    if let Some((repo_type, repo, rev, write)) = hub::parse_xet_token_path(&path) {
        if !write && req.method() == Method::GET {
            return crate::xet::token(state, req.headers().clone(), repo_type, repo, rev).await;
        }
        // Never proxied: upstream would hand out a CAS token made from the mirror's HF_TOKEN.
        return read_only();
    }
    if path.starts_with("/api/") {
        return api(state, req).await;
    }
    error(
        StatusCode::NOT_FOUND,
        "NotFound",
        "Not served by this mirror",
    )
}

// ---- file downloads -----------------------------------------------------------------------

async fn resolve(
    state: SharedState,
    method: Method,
    headers: HeaderMap,
    rp: ResolvePath,
) -> Response {
    if let Err(resp) = state.check_access(rp.repo_type, &rp.repo) {
        return resp;
    }
    let meta = match file_meta(&state, &rp, &headers).await {
        Ok(meta) => meta,
        Err(resp) => return resp,
    };

    let range = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        Some(r) => match parse_range(r, meta.size) {
            Ok(range) => range,
            Err(()) => {
                let mut resp = error(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidRange",
                    "Invalid range",
                );
                if let Some(size) = meta.size {
                    resp.headers_mut()
                        .insert(header::CONTENT_RANGE, hv(&format!("bytes */{size}")));
                }
                return resp;
            }
        },
        None => None,
    };

    let mut builder = Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(X_REPO_COMMIT, hv(&meta.commit))
        .header(header::ETAG, hv(&format!("\"{}\"", meta.etag)))
        .header(X_LINKED_ETAG, hv(&format!("\"{}\"", meta.etag)));
    if let Some(size) = meta.size {
        builder = builder.header(X_LINKED_SIZE, size);
    }
    // XET-aware clients then fetch the file chunk by chunk from the mirror's CAS endpoints.
    if let (Some(_), Some(xet_hash)) = (&state.xet, &meta.xet_hash) {
        let route =
            crate::xet::refresh_route(&state, &headers, rp.repo_type, &rp.repo, &meta.commit);
        builder = builder
            .header(X_XET_HASH, hv(xet_hash))
            .header(X_XET_REFRESH_ROUTE, hv(&route));
    }

    if method == Method::HEAD {
        if let Some(size) = meta.size {
            builder = builder.header(header::CONTENT_LENGTH, size);
        }
        return builder
            .status(StatusCode::OK)
            .body(Body::empty())
            .unwrap_or_else(internal);
    }

    let (start, end) = range.unwrap_or((0, meta.size.unwrap_or(u64::MAX)));
    let end = (end != u64::MAX).then_some(end);
    if let Some(end) = end {
        builder = builder.header(header::CONTENT_LENGTH, end - start);
    }
    if let (Some((s, e)), Some(size)) = (range, meta.size) {
        builder = builder
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, format!("bytes {s}-{}/{size}", e - 1));
    } else {
        builder = builder.status(StatusCode::OK);
    }

    // An XET file for a plain HTTP client: rebuilt from the chunk cache rather than kept a
    // second time, whole, in `blobs/` (a copy already there is still used).
    if let (true, Some(_), Some(_), Some(end)) = (
        state.config.xet_http_from_chunks,
        &state.xet,
        &meta.xet_hash,
        end,
    ) {
        if !state.store.has_blob(&meta.etag).await {
            if let Some((source, stream)) = crate::xet::file_stream(
                &state,
                &headers,
                rp.repo_type,
                &rp.repo,
                &meta,
                (start, end),
            )
            .await
            {
                Metrics::inc(match source {
                    Source::Cache => &state.metrics.cache_hits,
                    Source::Upstream => &state.metrics.cache_misses,
                });
                return builder
                    .body(Body::from_stream(crate::metrics::count_served(
                        &state, source, stream,
                    )))
                    .unwrap_or_else(internal);
            }
        }
    }

    let auth = state.upstream_auth(&headers, true);
    if state.config.offline && !state.store.has_blob(&meta.etag).await {
        return error(
            StatusCode::GATEWAY_TIMEOUT,
            "OfflineCacheMiss",
            "File not cached and mirror is offline",
        );
    }
    let dl_state = state.clone();
    let dl_rp = rp.clone();
    let reader = match state
        .store
        .open_blob(&meta, move |dl| download(dl_state, dl_rp, auth, dl, None))
        .await
    {
        Ok(reader) => reader,
        Err(e) => {
            warn!("cannot open blob for {}/{}: {e}", rp.repo, rp.file);
            return error(StatusCode::BAD_GATEWAY, "CacheError", &e.to_string());
        }
    };
    let source = if reader.is_complete() {
        Metrics::inc(&state.metrics.cache_hits);
        Source::Cache
    } else {
        Metrics::inc(&state.metrics.cache_misses);
        Source::Upstream
    };
    match reader.stream(start, end).await {
        Ok(stream) => builder
            .body(Body::from_stream(crate::metrics::count_served(
                &state, source, stream,
            )))
            .unwrap_or_else(internal),
        Err(e) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "CacheError",
            &e.to_string(),
        ),
    }
}

/// Make sure a file is in the blob store (downloading it if needed) without serving it.
/// Returns its metadata and whether it was already cached. Used by prefetch.
/// `limit` throttles the download if this call is the one that starts it.
pub(crate) async fn ensure_cached(
    state: &SharedState,
    rp: &ResolvePath,
    limit: Option<Arc<RateLimit>>,
) -> Result<(FileMeta, bool), String> {
    state
        .check_access(rp.repo_type, &rp.repo)
        .map_err(|_| "denied by access rules".to_string())?;
    let meta = file_meta(state, rp, &HeaderMap::new())
        .await
        .map_err(|resp| format!("metadata lookup failed ({})", resp.status()))?;
    // Not just `has_blob`: eviction could delete the blob right after, and the caller would
    // pin a file that is gone. Otherwise (missing, or evicted meanwhile) download it.
    if state.store.hold_blob(&meta.etag).await {
        return Ok((meta, true));
    }
    if state.config.offline {
        return Err("not cached and mirror is offline".into());
    }
    let auth = state.upstream_auth(&HeaderMap::new(), true);
    let (dl_state, dl_rp) = (state.clone(), rp.clone());
    let reader = state
        .store
        .open_blob(&meta, move |dl| download(dl_state, dl_rp, auth, dl, limit))
        .await
        .map_err(|e| e.to_string())?;
    let was_complete = reader.is_complete();
    drop(reader);
    if !was_complete {
        state.store.wait_blob(&meta.etag).await?;
    }
    Ok((meta, was_complete))
}

/// Resolve `rp` to (commit, etag, size), from memory, disk or upstream.
async fn file_meta(
    state: &SharedState,
    rp: &ResolvePath,
    headers: &HeaderMap,
) -> Result<FileMeta, Response> {
    // Metadata learned with someone's own token is only reused for that same token: it may
    // describe a private repo the mirror's token (or anonymous access) can't see.
    let scope = state.auth_scope(headers);
    let visible = |meta: &FileMeta| meta.scope.is_none() || meta.scope == scope;
    // Pinned commits are immutable: the cache is authoritative.
    if is_commit(&rp.revision) {
        if let Some(meta) = state
            .store
            .read_meta_for(rp, &rp.revision, scope.as_deref())
            .await
        {
            return Ok(meta);
        }
    }
    let ttl = Duration::from_secs(state.config.revision_ttl_secs);
    if let Some((meta, at)) = state.revisions.lock().unwrap().get(rp) {
        if at.elapsed() < ttl && visible(meta) {
            return Ok(meta.clone());
        }
    }
    if state.config.offline {
        return cached_meta(state, rp, scope.as_deref()).await;
    }

    // One upstream lookup per file at a time. Whoever waited reuses its answer: it was
    // obtained after they asked, so it is as fresh as their own would be (whatever the TTL).
    let asked_at = Instant::now();
    let turn = InflightTurn::take(state, (rp.clone(), scope.clone())).await;
    if let Some((meta, at)) = state.revisions.lock().unwrap().get(rp) {
        if (*at >= asked_at || at.elapsed() < ttl) && visible(meta) {
            return Ok(meta.clone());
        }
    }
    // The first lookup failed (upstream down, 4xx...): the others go ahead together, as
    // without coalescing, instead of trying upstream one after another.
    let _turn = turn.leader.then_some(turn);

    let url = rp.upstream_url(&state.config.upstream, &rp.revision);
    let mut req = state
        .api_client
        .head(&url)
        .header(header::ACCEPT_ENCODING, "identity");
    if let Some(auth) = state.upstream_auth(headers, true) {
        req = req.header(header::AUTHORIZATION, auth);
    }
    let resp = match state.metrics.upstream(req).await {
        Ok(resp) => resp,
        Err(e) => {
            warn!("upstream unreachable for {url}: {e}");
            return cached_meta(state, rp, scope.as_deref()).await;
        }
    };
    let status = resp.status();
    let h = resp.headers();
    let commit = h
        .get(X_REPO_COMMIT)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    if (status.is_success() || status.is_redirection()) && commit.as_deref().is_some_and(is_commit)
    {
        let etag = h
            .get(X_LINKED_ETAG)
            .or_else(|| h.get(header::ETAG))
            .and_then(|v| v.to_str().ok())
            .map(|e| normalize_etag(e).to_ascii_lowercase());
        // Only a sha256 or git sha1 lets us verify the content; refuse anything else rather
        // than cache bytes nobody checked.
        let Some(etag) = etag.filter(|e| is_verifiable_etag(e)) else {
            warn!("upstream sent no verifiable ETag for {url}");
            return Err(error(
                StatusCode::BAD_GATEWAY,
                "UpstreamError",
                "Upstream sent no verifiable ETag",
            ));
        };
        let size_header = if status.is_success() {
            h.get(X_LINKED_SIZE)
                .or_else(|| h.get(header::CONTENT_LENGTH))
        } else {
            h.get(X_LINKED_SIZE)
        };
        let meta = FileMeta {
            commit: commit.unwrap_or_default(),
            etag,
            size: size_header.and_then(|v| v.to_str().ok()?.parse().ok()),
            file: rp.file.clone(),
            scope: scope.clone(),
            xet_hash: h
                .get(X_XET_HASH)
                .and_then(|v| v.to_str().ok())
                .map(str::to_ascii_lowercase)
                .filter(|x| crate::xet::is_hash(x)),
        };
        if let (Some(xet), Some(file)) = (&state.xet, &meta.xet_hash) {
            xet.bind(rp.repo_type, &rp.repo, scope.as_deref(), file)
                .await;
        }
        // A scoped (own-token) answer goes to that token's own ref: it must not move what
        // everyone else relies on, e.g. to a commit only that token can see.
        state
            .store
            .write_ref(rp, &meta.commit, scope.as_deref())
            .await;
        // Scoped metadata goes to that token's own copy (see `Store::meta_path`).
        state.store.write_meta(rp, &meta).await;
        let mut revisions = state.revisions.lock().unwrap();
        if revisions.len() >= MAX_REVISION_ENTRIES {
            revisions.retain(|_, (_, at)| at.elapsed() < ttl);
            if revisions.len() >= MAX_REVISION_ENTRIES {
                revisions.clear();
            }
        }
        revisions.insert(rp.clone(), (meta.clone(), Instant::now()));
        return Ok(meta);
    }
    if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
        warn!("upstream returned {status} for {url}");
        return cached_meta(state, rp, scope.as_deref()).await;
    }
    // 4xx (not found, gated, auth...) or a repo-rename redirect: relay as-is.
    debug!("relaying upstream {status} for {url}");
    let mut builder = Response::builder().status(status.as_u16());
    for (k, v) in h {
        if is_relayed_header(k.as_str()) {
            builder = builder.header(k.as_str(), v.as_bytes());
        }
    }
    Err(builder.body(Body::empty()).unwrap_or_else(internal))
}

/// Holds the per-file metadata lookup gate (see `AppState::meta_inflight`) until dropped.
struct InflightTurn<'a> {
    state: &'a AppState,
    key: InflightKey,
    gate: Arc<tokio::sync::Mutex<()>>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
    /// Started the lookup (didn't wait for anyone).
    leader: bool,
}

impl<'a> InflightTurn<'a> {
    async fn take(state: &'a AppState, key: InflightKey) -> Self {
        let (gate, leader) = {
            let mut inflight = state.meta_inflight.lock().unwrap();
            match inflight.get(&key) {
                Some(gate) => (gate.clone(), false),
                None => {
                    let gate = Arc::new(tokio::sync::Mutex::new(()));
                    inflight.insert(key.clone(), gate.clone());
                    (gate, true)
                }
            }
        };
        let guard = gate.clone().lock_owned().await;
        Self {
            state,
            key,
            gate,
            _guard: guard,
            leader,
        }
    }
}

impl Drop for InflightTurn<'_> {
    fn drop(&mut self) {
        // Waiters already hold the gate; later requests start a fresh one.
        let mut inflight = self.state.meta_inflight.lock().unwrap();
        if inflight
            .get(&self.key)
            .is_some_and(|g| Arc::ptr_eq(g, &self.gate))
        {
            inflight.remove(&self.key);
        }
    }
}

async fn cached_meta(
    state: &SharedState,
    rp: &ResolvePath,
    scope: Option<&str>,
) -> Result<FileMeta, Response> {
    // The caller's own latest view of the branch first, then the shared one.
    let ref_scopes = match scope {
        Some(_) => vec![scope, None],
        None => vec![None],
    };
    for ref_scope in ref_scopes {
        let Some(commit) = state.store.read_ref(rp, ref_scope).await else {
            continue;
        };
        if let Some(meta) = state.store.read_meta_for(rp, &commit, scope).await {
            Metrics::inc(&state.metrics.offline_fallbacks);
            return Ok(meta);
        }
    }
    Err(error(
        StatusCode::GATEWAY_TIMEOUT,
        "OfflineCacheMiss",
        "Upstream unreachable and file metadata not cached",
    ))
}

/// Background download into the blob store. Runs to completion even if the client goes away,
/// resuming from the partial file on transient errors.
async fn download(
    state: SharedState,
    rp: ResolvePath,
    auth: Option<HeaderValue>,
    mut dl: Download,
    limit: Option<Arc<RateLimit>>,
) {
    let Ok(_slot) = state.download_slots.acquire().await else {
        return;
    };
    let _in_flight = InFlight::new(&state.metrics.downloads_in_flight);
    let url = rp.upstream_url(&state.config.upstream, &dl.meta.commit);
    let started = Instant::now();
    let what = format!("{}/{}", rp.repo, rp.file);
    info!("downloading {what} ({:?} bytes)", dl.meta.size);
    let stored = fetch_with_retries(&state, &mut dl, &what, &limit, |offset| {
        let mut req = state.download_client.get(&url);
        if let Some(auth) = &auth {
            req = req.header(header::AUTHORIZATION, auth.clone());
        }
        if offset > 0 {
            req = req.header(header::RANGE, format!("bytes={offset}-"));
        }
        req
    })
    .await;
    if stored {
        info!("stored {what} in {:.1?}", started.elapsed());
    } else {
        dl.abandon();
    }
}

/// Stream an upstream object into `dl` (resuming from what is already in its part file),
/// verify it and publish it, retrying transient failures. `request(offset)` builds the GET
/// for the bytes from `offset` on (a `Range` request when it isn't 0, or always for objects
/// that are themselves a range of something bigger). Returns whether it was stored.
pub(crate) async fn fetch_with_retries(
    state: &SharedState,
    dl: &mut Download,
    what: &str,
    limit: &Option<Arc<RateLimit>>,
    request: impl Fn(u64) -> reqwest::RequestBuilder,
) -> bool {
    let size = dl.meta.size;
    let mut verify_failures = dl.integrity_failures();
    for attempt in 1..=DOWNLOAD_ATTEMPTS {
        let mut offset = dl.existing_len().await.unwrap_or(0);
        if size.is_some_and(|s| offset > s) {
            offset = 0;
        }
        let outcome = if size == Some(offset) && offset > 0 {
            // Already fully downloaded by a previous run: just verify and publish.
            dl.write_from(
                offset,
                futures_util::stream::empty::<Result<bytes::Bytes, String>>(),
            )
            .await
        } else {
            match state.metrics.upstream(request(offset)).await {
                Ok(resp) if resp.status() == StatusCode::PARTIAL_CONTENT => {
                    dl.write_from(offset, counted(state, resp, limit)).await
                }
                // The whole object (a server ignoring `Range`): start over, unless its length
                // says it is something else.
                Ok(resp)
                    if resp.status() == StatusCode::OK
                        && (resp.content_length().is_none()
                            || size.is_none()
                            || resp.content_length() == size) =>
                {
                    dl.write_from(0, counted(state, resp, limit)).await
                }
                Ok(resp) => Err(format!("upstream returned {}", resp.status())),
                Err(e) => Err(format!("request failed: {e}")),
            }
        };
        let failures = dl.integrity_failures();
        if failures > verify_failures {
            verify_failures = failures;
            state.metrics.upstream_error(UpstreamError::Verify);
        }
        match outcome {
            Ok(true) => {
                Metrics::inc(&state.metrics.downloads_completed);
                return true;
            }
            Ok(false) => warn!("download of {what} interrupted (attempt {attempt}), resuming"),
            Err(e) => warn!("download of {what} failed (attempt {attempt}): {e}"),
        }
        tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
    }
    Metrics::inc(&state.metrics.downloads_failed);
    warn!("giving up on {what}");
    false
}

pub(crate) fn counted(
    state: &SharedState,
    resp: reqwest::Response,
    limit: &Option<Arc<RateLimit>>,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>
{
    let state = state.clone();
    let stream = resp.bytes_stream().inspect(move |chunk| match chunk {
        Ok(c) => {
            state
                .metrics
                .upstream_bytes
                .fetch_add(c.len() as u64, Ordering::Relaxed);
        }
        Err(e) => state.metrics.body_error(e),
    });
    match limit.clone() {
        None => Box::pin(stream),
        Some(limit) => Box::pin(stream.then(move |chunk| {
            let limit = limit.clone();
            async move {
                if let Ok(c) = &chunk {
                    limit.take(c.len() as u64).await;
                }
                chunk
            }
        })),
    }
}

/// Parse a single-range `Range` header into a half-open `[start, end)` interval.
/// `Ok(None)` means "ignore and send the whole file" (e.g. multi-range).
fn parse_range(value: &str, size: Option<u64>) -> Result<Option<(u64, u64)>, ()> {
    let Some(spec) = value.trim().strip_prefix("bytes=") else {
        return Ok(None);
    };
    if spec.contains(',') {
        return Ok(None);
    }
    let (a, b) = spec.split_once('-').ok_or(())?;
    let (a, b) = (a.trim(), b.trim());
    let (start, end) = match (a.is_empty(), b.is_empty()) {
        (false, _) => {
            let start: u64 = a.parse().map_err(|_| ())?;
            let end = if b.is_empty() {
                size.ok_or(())?
            } else {
                b.parse::<u64>().map_err(|_| ())?.saturating_add(1)
            };
            (start, size.map_or(end, |s| end.min(s)))
        }
        (true, false) => {
            let size = size.ok_or(())?;
            let n: u64 = b.parse().map_err(|_| ())?;
            (size.saturating_sub(n), size)
        }
        (true, true) => return Err(()),
    };
    if start >= end {
        return Err(());
    }
    Ok(Some((start, end)))
}

// ---- API ----------------------------------------------------------------------------------

async fn api(state: SharedState, req: Request) -> Response {
    let path = req.uri().path().to_string();
    let repo_scoped = match hub::api_target(&path) {
        ApiTarget::Global => false,
        ApiTarget::Repo(repo_type, repos) => {
            // Several candidates when the path is ambiguous (`gpt2/tree/main` could be the
            // legacy repo `gpt2` or `gpt2/tree`): every reading must pass.
            for repo in &repos {
                if let Err(resp) = state.check_access(repo_type, repo) {
                    return resp;
                }
            }
            true
        }
        ApiTarget::Invalid => {
            return error(
                StatusCode::BAD_REQUEST,
                "InvalidRepoId",
                "Invalid repository id",
            );
        }
    };
    // The mirror is read-only: no uploads, commits, repo creation, settings changes...
    // (they would run with the mirror's token, on behalf of whoever can reach it).
    // `paths-info` is a read that happens to use POST.
    let is_read = matches!(*req.method(), Method::GET | Method::HEAD)
        || (req.method() == Method::POST && repo_scoped && path.contains("/paths-info/"));
    if !is_read {
        return read_only();
    }
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or(path);
    let cacheable = req.method() == Method::GET;
    let is_head = req.method() == Method::HEAD;
    // Cached API responses are partitioned by caller identity: auth-dependent answers
    // (whoami, private/gated repo info) must never be replayed to a different caller.
    let identity = state
        .upstream_auth(req.headers(), repo_scoped)
        .map(|v| crate::store::sha256_hex(v.as_bytes()))
        .unwrap_or_else(|| "anonymous".to_string());
    let cache_key = format!("{identity} {path_and_query}");

    if state.config.offline {
        return match cacheable {
            true => cached_api(&state, &cache_key).await,
            false => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Offline",
                "Mirror is offline",
            ),
        };
    }

    let url = format!("{}{}", state.config.upstream, path_and_query);
    let (parts, body) = req.into_parts();
    // With XET off, a `HEAD` is sent upstream as a `GET`: the body is needed to learn the
    // length of the answer once `xetHash` is stripped from it.
    let head_as_get = is_head && state.xet.is_none();
    let method = match head_as_get {
        true => Method::GET,
        false => parts.method.clone(),
    };
    let mut upstream = state.api_client.request(method, &url);
    for (k, v) in &parts.headers {
        if is_forwarded_request_header(k) {
            upstream = upstream.header(k, v);
        }
    }
    if let Some(auth) = state.upstream_auth(&parts.headers, repo_scoped) {
        upstream = upstream.header(header::AUTHORIZATION, auth);
    }
    upstream = upstream.header(header::ACCEPT_ENCODING, "identity");
    if !cacheable {
        upstream = upstream.body(reqwest::Body::wrap_stream(body.into_data_stream()));
    }

    let resp = match state.metrics.upstream(upstream).await {
        Ok(resp) => resp,
        Err(e) => {
            warn!("upstream unreachable for {url}: {e}");
            return match cacheable {
                true => cached_api(&state, &cache_key).await,
                false => error(StatusCode::BAD_GATEWAY, "UpstreamError", &e.to_string()),
            };
        }
    };
    let status = resp.status();
    if cacheable && (status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS) {
        if let Some((ctype, body)) = state.store.read_api(&cache_key).await {
            Metrics::inc(&state.metrics.offline_fallbacks);
            return cached_response(&state, ctype, body);
        }
    }

    let mut builder = Response::builder().status(status.as_u16());
    for (k, v) in resp.headers() {
        if is_relayed_header(k.as_str()) || k == header::CONTENT_LENGTH {
            builder = builder.header(k.as_str(), v.as_bytes());
        }
    }
    let ctype = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let is_json = status.is_success() && is_json_type(&ctype);
    // With XET off, every JSON answer goes through `strip_xet_hashes`, whatever its method or
    // size: `paths-info` (a POST) and unsized listings advertise `xetHash` too. A `HEAD`
    // gets the length of the filtered `GET`, and no body.
    let must_strip = is_json && state.xet.is_none();
    let small = resp
        .content_length()
        .is_some_and(|n| n as usize <= MAX_CACHED_API_BODY);
    if must_strip || (cacheable && is_json && small) {
        return match read_capped(resp, MAX_CACHED_API_BODY).await {
            Ok(body) => {
                let body = match state.xet {
                    None => match strip_xet_hashes(body) {
                        Some(body) => body,
                        None => return unfilterable(&url),
                    },
                    Some(_) => body,
                };
                // The body may have changed size; let hyper set the length, except on a
                // `HEAD`, where an empty body would read as a length of 0.
                if let Some(h) = builder.headers_mut() {
                    h.remove(header::CONTENT_LENGTH);
                    if is_head {
                        h.insert(header::CONTENT_LENGTH, HeaderValue::from(body.len()));
                    }
                }
                if is_head {
                    return builder.body(Body::empty()).unwrap_or_else(internal);
                }
                if cacheable {
                    state.store.write_api(&cache_key, &ctype, &body).await;
                }
                builder.body(Body::from(body)).unwrap_or_else(internal)
            }
            Err(Capped::TooLarge) => {
                warn!("refusing {url}: JSON answer over {MAX_CACHED_API_BODY} bytes");
                error(
                    StatusCode::BAD_GATEWAY,
                    "UpstreamTooLarge",
                    "Upstream answer too large for this mirror",
                )
            }
            Err(Capped::Body(e)) => {
                state.metrics.body_error(&e);
                error(StatusCode::BAD_GATEWAY, "UpstreamError", &e.to_string())
            }
        };
    }
    // A `HEAD` sent as a `GET` keeps the streaming body: hyper drops it unread, and leaves an
    // unknown length unknown where an empty body would claim a length of 0.
    let metrics_state = state.clone();
    let stream = resp.bytes_stream().inspect(move |chunk| {
        if let Err(e) = chunk {
            metrics_state.metrics.body_error(e);
        }
    });
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(internal)
}

enum Capped {
    TooLarge,
    Body(reqwest::Error),
}

/// The whole response body, or `TooLarge` as soon as it passes `max` bytes.
async fn read_capped(mut resp: reqwest::Response, max: usize) -> Result<bytes::Bytes, Capped> {
    if resp.content_length().is_some_and(|n| n as usize > max) {
        return Err(Capped::TooLarge);
    }
    let mut body = bytes::BytesMut::new();
    while let Some(chunk) = resp.chunk().await.map_err(Capped::Body)? {
        if body.len() + chunk.len() > max {
            return Err(Capped::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

fn read_only() -> Response {
    error(
        StatusCode::METHOD_NOT_ALLOWED,
        "MirrorReadOnly",
        "This mirror is read-only; send writes to the Hub directly",
    )
}

/// With XET off, file listings must not advertise XET hashes: `huggingface_hub` would skip the
/// `HEAD` and go straight to XET. Removes every `xetHash` key. `None`: it may hold one but is
/// not valid JSON.
fn strip_xet_hashes(body: bytes::Bytes) -> Option<bytes::Bytes> {
    fn strip(v: &mut serde_json::Value) -> bool {
        match v {
            serde_json::Value::Object(map) => {
                let mut changed = map.remove("xetHash").is_some();
                for child in map.values_mut() {
                    changed |= strip(child);
                }
                changed
            }
            serde_json::Value::Array(items) => items.iter_mut().fold(false, |c, i| strip(i) | c),
            _ => false,
        }
    }
    // Most listings have no XET files: don't parse and re-serialize those. (A key could also
    // be spelled with `\u` escapes, so only skip bodies that have neither.)
    let has = |needle: &[u8]| body.windows(needle.len()).any(|w| w == needle);
    if !has(b"\"xetHash\"") && !has(b"\\u") {
        return Some(body);
    }
    // A body that may hold a hash but can't be parsed can't be cleaned: refuse it rather than
    // pass (or cache) it unfiltered.
    let mut v = serde_json::from_slice::<serde_json::Value>(&body).ok()?;
    if !strip(&mut v) {
        return Some(body);
    }
    serde_json::to_vec(&v).ok().map(Into::into)
}

/// 502 for a JSON answer that may advertise XET hashes but can't be parsed to remove them.
fn unfilterable(what: &str) -> Response {
    warn!("refusing {what}: JSON that may hold xetHash and cannot be parsed");
    error(
        StatusCode::BAD_GATEWAY,
        "UpstreamError",
        "Upstream answer could not be filtered",
    )
}

async fn cached_api(state: &SharedState, key: &str) -> Response {
    match state.store.read_api(key).await {
        Some((ctype, body)) => {
            Metrics::inc(&state.metrics.offline_fallbacks);
            cached_response(state, ctype, body)
        }
        None => error(
            StatusCode::GATEWAY_TIMEOUT,
            "OfflineCacheMiss",
            "Upstream unreachable and response not cached",
        ),
    }
}

/// A stale cached API answer. It may have been cached while XET was on: with it off now, strip
/// `xetHash` like from a fresh answer.
/// Media types are case-insensitive (RFC 9110), so `Application/JSON` counts.
fn is_json_type(ctype: &str) -> bool {
    ctype.to_ascii_lowercase().contains("json")
}

fn cached_response(state: &SharedState, ctype: String, body: bytes::Bytes) -> Response {
    let body = match state.xet {
        None if is_json_type(&ctype) => match strip_xet_hashes(body) {
            Some(body) => body,
            None => return unfilterable("a cached API answer"),
        },
        _ => body,
    };
    let mut resp = Response::new(Body::from(body));
    resp.headers_mut().insert(header::CONTENT_TYPE, hv(&ctype));
    resp.headers_mut()
        .insert("x-mirror-cache", HeaderValue::from_static("stale"));
    resp
}

// ---- helpers ------------------------------------------------------------------------------

/// Upstream response headers worth passing to clients. Everything XET-related is dropped on
/// purpose: without it, `huggingface_hub` downloads over plain HTTP through the mirror.
fn is_relayed_header(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    if name.starts_with("x-xet") || name == "link" {
        return false;
    }
    name.starts_with("x-error")
        || name.starts_with("x-repo")
        || name.starts_with("x-total")
        || matches!(
            name.as_str(),
            "content-type"
                | "location"
                | "etag"
                | "x-linked-etag"
                | "x-linked-size"
                | "www-authenticate"
                | "retry-after"
        )
}

fn is_forwarded_request_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "accept" | "content-type" | "content-length" | "user-agent" | "if-none-match"
    )
}

fn is_verifiable_etag(etag: &str) -> bool {
    (etag.len() == 40 || etag.len() == 64) && etag.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn hv(s: &str) -> HeaderValue {
    HeaderValue::from_str(s).unwrap_or_else(|_| HeaderValue::from_static("invalid"))
}

/// JSON error in the shape the Hub uses, with `X-Error-Code` / `X-Error-Message` headers
/// (that's what `huggingface_hub` inspects to raise the right exception).
pub(crate) fn error(status: StatusCode, code: &str, message: &str) -> Response {
    let mut resp = (status, axum::Json(serde_json::json!({ "error": message }))).into_response();
    resp.headers_mut().insert("x-error-code", hv(code));
    resp.headers_mut().insert("x-error-message", hv(message));
    resp
}

fn internal(e: axum::http::Error) -> Response {
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "InternalError",
        &e.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(parse_range("bytes=0-9", Some(100)), Ok(Some((0, 10))));
        assert_eq!(parse_range("bytes=10-", Some(100)), Ok(Some((10, 100))));
        assert_eq!(parse_range("bytes=-10", Some(100)), Ok(Some((90, 100))));
        assert_eq!(parse_range("bytes=50-500", Some(100)), Ok(Some((50, 100))));
        assert_eq!(parse_range("bytes=0-1,5-6", Some(100)), Ok(None));
        assert_eq!(parse_range("bytes=100-", Some(100)), Err(()));
        assert_eq!(parse_range("bytes=5-2", Some(100)), Err(()));
        assert_eq!(parse_range("bytes=abc", Some(100)), Err(()));
    }

    #[test]
    fn xet_hashes_are_stripped_from_listings() {
        let strip =
            |s: &str| String::from_utf8(strip_xet_hashes(s.to_string().into()).unwrap().to_vec());
        assert_eq!(
            strip(r#"[{"path":"a","xetHash":"x"}]"#).unwrap(),
            r#"[{"path":"a"}]"#
        );
        assert_eq!(
            strip(r#"[{"path":"a","\u0078etHash":"x"}]"#).unwrap(),
            r#"[{"path":"a"}]"#
        );
        // Untouched (not even re-serialized) without XET hashes.
        assert_eq!(
            strip(r#"[ {"path" : "a"} ]"#).unwrap(),
            r#"[ {"path" : "a"} ]"#
        );
        // Broken JSON that may hold a hash is refused; without one it passes as is.
        assert!(strip_xet_hashes(r#"[{"xetHash":"x""#.into()).is_none());
        assert!(strip_xet_hashes(r#"[{"path":"a""#.into()).is_some());
    }

    #[test]
    fn xet_headers_are_stripped() {
        assert!(!is_relayed_header("X-Xet-Hash"));
        assert!(!is_relayed_header("Link"));
        assert!(is_relayed_header("X-Error-Code"));
        assert!(is_relayed_header("X-Repo-Commit"));
        assert!(!is_relayed_header("set-cookie"));
    }
}
