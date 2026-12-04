//! Replication projects: named sets of repos the mirror keeps on purpose.
//!
//! A project lists repos (with a revision and optional include patterns), an optional storage
//! quota, an optional daily sync window and an optional bandwidth cap. Syncing a project
//! (on demand, or once per window) resolves each revision, downloads what is missing and
//! records the resulting blobs as *pinned*: cache eviction never removes them.
//!
//! Projects come from the config file (read-only at runtime) or from the admin API / MCP,
//! stored next to the cache so every node sharing it sees the same set:
//!
//! ```text
//! cache_dir/projects/<name>/
//!   project.json   definition (API-managed projects only)
//!   state.json     last run (status, per-repo results) and last scheduled window
//!   pins.json      blobs pinned by the last sync of each repo
//!   sync.lock      held by the node running a sync (lease, like download locks)
//! ```

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::localtime::{Date, DateTime};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::admin::{self, FetchOptions, FetchedFile, OpError, OpResult, Status};
use crate::config::Config;
use crate::server::SharedState;

/// How often the scheduler checks whether a project's sync window has opened.
const SCHEDULER_TICK: Duration = Duration::from_secs(30);
/// How often a running sync records the files it fetched as pinned. Must stay well under
/// the eviction grace period (`evict::GRACE`).
const PENDING_PIN_FLUSH: Duration = Duration::from_secs(10);

// ---- definitions --------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectSpec {
    #[serde(default)]
    pub name: String,
    /// Upper bound on the bytes this project may pin (sum of its repos' selected files).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<ByteSize>,
    /// Daily sync window in the server's local time: `"01:00-06:00"` (no new files are
    /// started after 06:00), or `"03:00"` (start at 03:00, run to completion).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Cap on download speed for this project's syncs, e.g. `"20MB/s"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<ByteSize>,
    #[serde(default)]
    pub repos: Vec<RepoSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoSpec {
    pub repo: String,
    #[serde(rename = "type", alias = "repo_type", default = "default_type")]
    pub repo_type: String,
    #[serde(default = "default_revision")]
    pub revision: String,
    /// fnmatch patterns (`*.safetensors`, `*Q4_K_M*.gguf`). Empty: every file.
    #[serde(default)]
    pub include: Vec<String>,
}

fn default_type() -> String {
    "model".into()
}

fn default_revision() -> String {
    "main".into()
}

impl RepoSpec {
    /// Identifies the repo within a project's pins.
    fn key(&self) -> String {
        let t = admin::parse_type(Some(&self.repo_type))
            .map(admin::type_name)
            .unwrap_or("model");
        format!("{t}:{}@{}", self.repo.to_lowercase(), self.revision)
    }
}

impl ProjectSpec {
    /// Check everything that can be checked without the network.
    pub fn validate(&self, access: &crate::access::AccessControl) -> Result<(), String> {
        if !valid_name(&self.name) {
            return Err(format!(
                "invalid project name '{}': 1-64 letters, digits, '-', '_' or '.'",
                self.name
            ));
        }
        if let Some(s) = &self.schedule {
            Schedule::parse(s)?;
        }
        if self.bandwidth_limit.is_some_and(|b| b.0 == 0) {
            return Err("bandwidth_limit must be greater than 0".into());
        }
        let mut seen = HashSet::new();
        for r in &self.repos {
            let t = admin::parse_type(Some(&r.repo_type)).map_err(|e| e.message)?;
            if !crate::hub::is_valid_repo_id(&r.repo) {
                return Err(format!("invalid repo id '{}'", r.repo));
            }
            if r.revision.is_empty() || r.revision.contains("..") || r.revision.len() > 256 {
                return Err(format!("invalid revision '{}'", r.revision));
            }
            if !access.is_allowed(t, &r.repo) {
                return Err(format!("{} is denied by the mirror's access rules", r.repo));
            }
            admin::compile_include(&r.include).map_err(|e| e.message)?;
            if !seen.insert(r.key()) {
                return Err(format!("{}@{} is listed twice", r.repo, r.revision));
            }
        }
        Ok(())
    }
}

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// A byte count, written as a number or a string such as `"500GB"`, `"1.5 TiB"`, `"20MB/s"`.
/// K/M/G/T(B) are powers of 1000; KiB/MiB/GiB/TiB powers of 1024.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub fn parse(s: &str) -> Result<Self, String> {
        let t = s.trim();
        let t = t.strip_suffix("/s").unwrap_or(t).trim();
        let split = t
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(t.len());
        let (num, unit) = (t[..split].trim(), t[split..].trim());
        let n: f64 = num.parse().map_err(|_| format!("invalid size '{s}'"))?;
        let mult: f64 = match unit.to_ascii_lowercase().as_str() {
            "" | "b" => 1.0,
            "k" | "kb" => 1e3,
            "m" | "mb" => 1e6,
            "g" | "gb" => 1e9,
            "t" | "tb" => 1e12,
            "kib" => 1024.0,
            "mib" => 1024f64.powi(2),
            "gib" => 1024f64.powi(3),
            "tib" => 1024f64.powi(4),
            _ => return Err(format!("invalid size unit in '{s}'")),
        };
        let v = n * mult;
        if !v.is_finite() || v < 0.0 || v > u64::MAX as f64 {
            return Err(format!("invalid size '{s}'"));
        }
        Ok(Self(v as u64))
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            N(u64),
            S(String),
        }
        match Raw::deserialize(d)? {
            Raw::N(n) => Ok(Self(n)),
            Raw::S(s) => Self::parse(&s).map_err(serde::de::Error::custom),
        }
    }
}

// ---- schedule -----------------------------------------------------------------------------

/// A daily window, in minutes after local midnight. `end` before `start` crosses midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Schedule {
    start: u32,
    end: Option<u32>,
}

impl Schedule {
    pub fn parse(s: &str) -> Result<Self, String> {
        let hm = |p: &str| -> Result<u32, String> {
            let (h, m) = p
                .trim()
                .split_once(':')
                .ok_or_else(|| format!("invalid time '{p}' (expected HH:MM)"))?;
            let m_str = m;
            match (h.parse::<u32>(), m.parse::<u32>()) {
                (Ok(h), Ok(m)) if h < 24 && m < 60 && m_str.len() == 2 => Ok(h * 60 + m),
                _ => Err(format!("invalid time '{p}' (expected HH:MM)")),
            }
        };
        let sched = match s.split_once('-') {
            Some((a, b)) => Self {
                start: hm(a)?,
                end: Some(hm(b)?),
            },
            None => Self {
                start: hm(s)?,
                end: None,
            },
        };
        if sched.end == Some(sched.start) {
            return Err(format!("schedule '{s}' is an empty window"));
        }
        Ok(sched)
    }

    /// If `now` is inside a window: (the day that window opened, when it closes).
    pub fn window(&self, now: DateTime) -> Option<(Date, Option<DateTime>)> {
        let t = now.minute;
        let today = now.date;
        let at = |d: Date, m: u32| d.at(m);
        match self.end {
            None => (t >= self.start).then_some((today, None)),
            Some(end) if self.start < end => {
                (self.start <= t && t < end).then(|| (today, Some(at(today, end))))
            }
            Some(end) => {
                if t >= self.start {
                    let tomorrow = today.succ();
                    Some((today, Some(at(tomorrow, end))))
                } else if t < end {
                    Some((today.pred(), Some(at(today, end))))
                } else {
                    None
                }
            }
        }
    }
}

// ---- bandwidth ----------------------------------------------------------------------------

/// Shared pacing for downloads: callers wait so the long-run rate stays under the limit
/// (bursts of up to one second's worth are allowed).
pub struct RateLimit {
    bytes_per_sec: u64,
    next: tokio::sync::Mutex<Instant>,
}

impl RateLimit {
    pub fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec: bytes_per_sec.max(1),
            // Start with a full one-second burst available.
            next: tokio::sync::Mutex::new(
                Instant::now()
                    .checked_sub(Duration::from_secs(1))
                    .unwrap_or_else(Instant::now),
            ),
        }
    }

    pub async fn take(&self, bytes: u64) {
        let cost = Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec as f64);
        let wait_until = {
            let mut next = self.next.lock().await;
            let now = Instant::now();
            let floor = now.checked_sub(Duration::from_secs(1)).unwrap_or(now);
            *next = (*next).max(floor) + cost;
            *next
        };
        tokio::time::sleep_until(wait_until.into()).await;
    }
}

// ---- persisted state ----------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SyncState {
    /// Day of the last scheduled window a sync was started for (`YYYY-MM-DD`).
    #[serde(default)]
    last_window: Option<String>,
    #[serde(default)]
    last_run: Option<RunRecord>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RunRecord {
    trigger: String,
    node: String,
    started_at: u64,
    finished_at: Option<u64>,
    /// Running, Done, Partial (some repos incomplete), Failed (Interrupted when shown).
    status: Status,
    /// Local time after which no new file is started.
    deadline: Option<String>,
    /// Bytes selected by repos that fit in the quota.
    bytes_planned: u64,
    repos: Vec<RepoRecord>,
    /// Why the whole run failed, when it is not a single repo's fault.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// What moving the pinned files into the project's store did (see `stores.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RepoRecord {
    repo_type: String,
    repo: String,
    revision: String,
    /// Pending, Listing, Downloading, Done, Failed, Stopped (window closed), OverQuota.
    status: Status,
    commit: Option<String>,
    files_total: u64,
    bytes_total: u64,
    files_done: u64,
    error: Option<String>,
    job_id: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Pins {
    #[serde(default)]
    repos: BTreeMap<String, PinnedRepo>,
    /// Files fetched by the sync in progress, pinned right away so eviction can't remove
    /// them before the sync ends. Folded into `repos` (and cleared) when it does.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<FetchedFile>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PinnedRepo {
    commit: String,
    synced_at: u64,
    files: Vec<FetchedFile>,
}

// ---- registry -----------------------------------------------------------------------------

/// Projects from the config file, plus the syncs running on this node.
pub struct Projects {
    root: PathBuf,
    from_config: Vec<ProjectSpec>,
    running: Mutex<HashMap<String, Arc<Run>>>,
    /// Files all project syncs on this node may download at once: half the download slots,
    /// so clients always keep the other half however many projects sync together.
    download_slots: Arc<tokio::sync::Semaphore>,
}

/// A sync in progress on this node.
struct Run {
    record: Mutex<RunRecord>,
    jobs: Mutex<HashMap<usize, Arc<admin::Job>>>,
}

impl Run {
    fn view(&self) -> Value {
        let record = self.record.lock().unwrap().clone();
        let jobs = self.jobs.lock().unwrap();
        let mut v = serde_json::to_value(&record).unwrap_or_default();
        if let Some(repos) = v["repos"].as_array_mut() {
            for (i, r) in repos.iter_mut().enumerate() {
                if let Some(job) = jobs.get(&i) {
                    r["progress"] = job.view();
                }
            }
        }
        v
    }
}

impl Projects {
    pub fn new(config: &Config) -> anyhow::Result<Self> {
        let access = crate::access::AccessControl::new(&config.access)?;
        let mut names = HashSet::new();
        for p in &config.projects {
            p.validate(&access)
                .map_err(|e| anyhow::anyhow!("project '{}': {e}", p.name))?;
            if !names.insert(p.name.to_lowercase()) {
                anyhow::bail!("project '{}' is defined twice", p.name);
            }
        }
        Ok(Self {
            root: config.cache_dir.join("projects"),
            from_config: config.projects.clone(),
            running: Mutex::new(HashMap::new()),
            // Half the node's download slots; none with a single slot, which clients keep.
            download_slots: Arc::new(tokio::sync::Semaphore::new(
                config.max_concurrent_downloads / 2,
            )),
        })
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    fn config_project(&self, name: &str) -> Option<&ProjectSpec> {
        self.from_config
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(name))
    }

    /// Every project: (spec, defined in the config file?).
    async fn all(&self) -> Vec<(ProjectSpec, bool)> {
        let mut out: Vec<_> = self.from_config.iter().map(|p| (p.clone(), true)).collect();
        let root = self.root.clone();
        let stored = tokio::task::spawn_blocking(move || {
            let mut specs = Vec::new();
            for e in std::fs::read_dir(root).into_iter().flatten().flatten() {
                if e.file_name().to_string_lossy().starts_with('.') {
                    continue; // a project being deleted
                }
                let Ok(data) = std::fs::read(e.path().join("project.json")) else {
                    continue;
                };
                match serde_json::from_slice::<ProjectSpec>(&data) {
                    Ok(p) if p.name == e.file_name().to_string_lossy() => specs.push(p),
                    _ => warn!("ignoring unreadable project in {}", e.path().display()),
                }
            }
            specs
        })
        .await
        .unwrap_or_default();
        for p in stored {
            if self.config_project(&p.name).is_none() {
                out.push((p, false));
            }
        }
        out.sort_by(|a, b| a.0.name.cmp(&b.0.name));
        out
    }

    pub(crate) async fn get(&self, name: &str) -> Option<(ProjectSpec, bool)> {
        if let Some(p) = self.config_project(name) {
            return Some((p.clone(), true));
        }
        if !valid_name(name) {
            return None;
        }
        let data = tokio::fs::read(self.dir(name).join("project.json"))
            .await
            .ok()?;
        serde_json::from_slice(&data)
            .ok()
            .map(|p: ProjectSpec| (p, false))
    }

    async fn read_json<T: serde::de::DeserializeOwned + Default>(
        &self,
        name: &str,
        file: &str,
    ) -> T {
        match tokio::fs::read(self.dir(name).join(file)).await {
            Ok(data) => serde_json::from_slice(&data).unwrap_or_default(),
            Err(_) => T::default(),
        }
    }

    /// Every blob pinned by a project (etag -> size), counting only repos still listed in
    /// their project's definition. Eviction must never remove these.
    pub async fn pinned(&self) -> HashMap<String, Option<u64>> {
        let mut out = HashMap::new();
        for (spec, _) in self.all().await {
            out.extend(self.pinned_files(&spec).await);
        }
        out
    }

    async fn pinned_files(&self, spec: &ProjectSpec) -> HashMap<String, Option<u64>> {
        let mut pins: Pins = self.read_json(&spec.name, "pins.json").await;
        let wanted: HashSet<String> = spec.repos.iter().map(RepoSpec::key).collect();
        // Pending pins only count while their sync is alive; a sync that died leaves them
        // behind until the next one clears them.
        let lock = self.dir(&spec.name).join("sync.lock");
        let sync_alive = tokio::fs::try_exists(&lock).await.unwrap_or(false)
            && !crate::store::lock_is_stale(&lock).await;
        if !sync_alive {
            pins.pending.clear();
        }
        pins.repos
            .into_iter()
            .filter(|(k, _)| wanted.contains(k))
            .flat_map(|(_, r)| r.files)
            .chain(pins.pending)
            .map(|f| (f.etag, f.size))
            .collect()
    }
}

// ---- operations ---------------------------------------------------------------------------

fn not_found(name: &str) -> OpError {
    OpError::new(StatusCode::NOT_FOUND, format!("no project '{name}'"))
}

fn conflict(message: String) -> OpError {
    OpError::new(StatusCode::CONFLICT, message)
}

fn bad(message: String) -> OpError {
    OpError::bad(message)
}

async fn view(state: &SharedState, spec: &ProjectSpec, from_config: bool) -> Value {
    let p = &state.projects;
    let sync_state: SyncState = p.read_json(&spec.name, "state.json").await;
    let local = p.running.lock().unwrap().get(&spec.name).cloned();
    let last_run = match local {
        Some(run) => Some(run.view()),
        None => match sync_state.last_run {
            Some(mut r) => {
                if r.status == Status::Running
                    && !state
                        .store
                        .lease_alive(&p.dir(&spec.name).join("sync.lock"))
                        .await
                {
                    r.status = Status::Interrupted;
                }
                serde_json::to_value(r).ok()
            }
            None => None,
        },
    };
    // After the run status, so a run reported finished never shows pins from before it.
    let pinned = p.pinned_files(spec).await;
    let (mut files, mut bytes) = (0u64, 0u64);
    for (etag, size) in &pinned {
        if state.store.has_blob(etag).await {
            files += 1;
            bytes += size.unwrap_or(0);
        }
    }
    let syncing = last_run.as_ref().is_some_and(|r| r["status"] == "running");
    let storage = crate::stores::info(state, &spec.name).await;
    json!({
        "name": spec.name,
        "source": if from_config { "config" } else { "api" },
        "quota": spec.quota.map(|q| q.0),
        "schedule": spec.schedule,
        "bandwidth_limit": spec.bandwidth_limit.map(|b| b.0),
        "repos": spec.repos,
        "pinned_files": files,
        "pinned_bytes": bytes,
        "storage": storage,
        "syncing": syncing,
        "last_scheduled_window": sync_state.last_window,
        "last_run": last_run,
    })
}

pub async fn list(state: &SharedState) -> OpResult {
    let mut out = Vec::new();
    for (spec, from_config) in state.projects.all().await {
        out.push(view(state, &spec, from_config).await);
    }
    Ok(json!({ "projects": out }))
}

pub async fn get_project(state: &SharedState, name: &str) -> OpResult {
    let (spec, from_config) = state
        .projects
        .get(name)
        .await
        .ok_or_else(|| not_found(name))?;
    Ok(view(state, &spec, from_config).await)
}

/// Create or replace an API-managed project.
pub async fn put(state: &SharedState, mut spec: ProjectSpec) -> OpResult {
    let p = &state.projects;
    if p.config_project(&spec.name).is_some() {
        return Err(conflict(format!(
            "project '{}' is defined in the config file; edit it there",
            spec.name
        )));
    }
    spec.validate(&state.access).map_err(bad)?;
    for r in &mut spec.repos {
        r.repo_type = admin::type_name(admin::parse_type(Some(&r.repo_type))?).to_string();
    }
    let json = serde_json::to_vec_pretty(&spec).map_err(|e| bad(e.to_string()))?;
    let path = p.dir(&spec.name).join("project.json");
    if !state.store.write_atomic(&path, &json).await {
        return Err(OpError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("cannot write {}", path.display()),
        ));
    }
    info!("project '{}' saved ({} repos)", spec.name, spec.repos.len());
    Ok(view(state, &spec, false).await)
}

/// Delete an API-managed project. Its blobs stay in the cache, no longer pinned (and move back
/// from its store to the shared cache).
pub async fn delete(state: &SharedState, name: &str) -> OpResult {
    let p = &state.projects;
    if p.config_project(name).is_some() {
        return Err(conflict(format!(
            "project '{name}' is defined in the config file; remove it there"
        )));
    }
    if p.get(name).await.is_none() {
        return Err(not_found(name));
    }
    // Hold the sync lease while deleting: a sync about to start (on any node) either got it
    // first, or finds the definition gone once it gets it.
    let lease = match state.store.try_lease(&p.dir(name).join("sync.lock")).await {
        Ok(Some(lease)) if !p.running.lock().unwrap().contains_key(name) => lease,
        _ => return Err(conflict(format!("project '{name}' is syncing"))),
    };
    // Pausing past the lease (e.g. a stalled NFS mount) would let another node take it and
    // start a sync: check we still hold it, then move the directory away in one atomic step
    // so nothing is deleted from under a sync that started later.
    if !lease.held().await {
        return Err(conflict(format!("project '{name}' is syncing")));
    }
    let tomb = p.root.join(format!(".deleted.{name}.{}", now()));
    let removed = match tokio::fs::rename(p.dir(name), &tomb).await {
        Ok(()) => tokio::fs::remove_dir_all(&tomb).await,
        Err(e) => Err(e),
    };
    drop(lease);
    removed.map_err(|e| {
        OpError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("cannot delete project: {e}"),
        )
    })?;
    info!("project '{name}' deleted");
    // Its store's files go back to the shared cache now (unpinned, so evictable).
    if state.config.project_storage != crate::config::ProjectStorage::Shared {
        let state = state.clone();
        tokio::spawn(async move {
            let known = state
                .projects
                .all()
                .await
                .into_iter()
                .map(|(p, _)| p.name)
                .collect();
            crate::stores::evacuate_orphans(&state, &known).await;
        });
    }
    Ok(json!({ "deleted": name }))
}

/// Start syncing a project now (ignoring its window). Returns the run.
pub async fn sync(state: &SharedState, name: &str) -> OpResult {
    let (spec, _) = state
        .projects
        .get(name)
        .await
        .ok_or_else(|| not_found(name))?;
    start(state, spec, "manual", None).await
}

async fn start(
    state: &SharedState,
    spec: ProjectSpec,
    trigger: &str,
    window: Option<(Date, Option<DateTime>)>,
) -> OpResult {
    if state.config.offline {
        return Err(OpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "mirror is offline",
        ));
    }
    let p = &state.projects;
    if let Some(run) = p.running.lock().unwrap().get(&spec.name) {
        return Ok(run.view());
    }
    if state.config.max_concurrent_downloads < 2 {
        return Err(OpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "project syncs need max_concurrent_downloads >= 2: they use at most half \
                      of the download slots, so clients always keep one",
        ));
    }
    let dir = p.dir(&spec.name);
    let lease = state
        .store
        .try_lease(&dir.join("sync.lock"))
        .await
        .map_err(|e| {
            OpError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot lock project: {e}"),
            )
        })?
        .ok_or_else(|| {
            conflict(format!(
                "project '{}' is syncing on another node",
                spec.name
            ))
        })?;
    // The definition may have been deleted or replaced while we waited for the lease.
    let spec = match p.get(&spec.name).await {
        Some((fresh, _)) => fresh,
        None => {
            drop(lease);
            let _ = tokio::fs::remove_dir(&dir).await; // only if empty
            return Err(not_found(&spec.name));
        }
    };

    // Pending pins left by a sync that died are stale: this run starts its own list.
    let mut pins: Pins = p.read_json(&spec.name, "pins.json").await;
    if !pins.pending.is_empty() {
        pins.pending.clear();
        write_json(state, &spec.name, "pins.json", &pins).await;
    }
    let mut sync_state: SyncState = p.read_json(&spec.name, "state.json").await;
    if let Some((day, _)) = window {
        // Another node may have run this window already.
        if sync_state.last_window.as_deref() == Some(&day.to_string()) {
            return Err(conflict("window already handled".into()));
        }
        sync_state.last_window = Some(day.to_string());
    }
    let deadline = window.and_then(|(_, d)| d);
    let record = RunRecord {
        trigger: trigger.to_string(),
        node: std::env::var("HOSTNAME").unwrap_or_default(),
        started_at: now(),
        status: Status::Running,
        deadline: deadline.map(|d| d.to_string()),
        repos: spec
            .repos
            .iter()
            .map(|r| RepoRecord {
                repo_type: r.repo_type.clone(),
                repo: r.repo.clone(),
                revision: r.revision.clone(),
                status: Status::Pending,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let run = Arc::new(Run {
        record: Mutex::new(record),
        jobs: Mutex::new(HashMap::new()),
    });
    {
        let mut running = p.running.lock().unwrap();
        if let Some(existing) = running.get(&spec.name) {
            return Ok(existing.view());
        }
        running.insert(spec.name.clone(), run.clone());
    }
    sync_state.last_run = Some(run.record.lock().unwrap().clone());
    let _ = write_json(state, &spec.name, "state.json", &sync_state).await;
    info!("project '{}': {trigger} sync started", spec.name);

    let view = run.view();
    let state = state.clone();
    tokio::spawn(async move {
        run_sync(&state, &spec, &run, deadline, &lease).await;
        let mut sync_state: SyncState = state.projects.read_json(&spec.name, "state.json").await;
        sync_state.last_run = Some(run.record.lock().unwrap().clone());
        let _ = write_json(&state, &spec.name, "state.json", &sync_state).await;
        state.projects.running.lock().unwrap().remove(&spec.name);
        drop(lease);
    });
    Ok(view)
}

/// Write a project file atomically. False if it could not be written.
async fn write_json<T: Serialize>(state: &SharedState, name: &str, file: &str, value: &T) -> bool {
    let Ok(data) = serde_json::to_vec_pretty(value) else {
        return false;
    };
    let path = state.projects.dir(name).join(file);
    state.store.write_atomic(&path, &data).await
}

use crate::localtime::unix_now as now;

async fn run_sync(
    state: &SharedState,
    spec: &ProjectSpec,
    run: &Arc<Run>,
    deadline: Option<DateTime>,
    lease: &crate::store::Lease,
) {
    let mut listings = list_repos(state, spec, run).await;
    apply_quota(spec, run, &mut listings);
    let results = download_repos(state, spec, run, listings, deadline, lease).await;
    let pins = new_pins(state, spec, run, results).await;

    // Step 5, commit. Only the node holding the sync lease may change the pins (it could have been lost if
    // this node stalled and another took over).
    // The definition may have been replaced (or the project deleted) while this ran: pins
    // computed from the old repos, include patterns or quota must not be committed then.
    let current = state.projects.get(&spec.name).await.map(|(s, _)| s);
    let failure = if !lease.held().await {
        Some("lost the project's sync lock to another node: pins left unchanged")
    } else if current.as_ref() != Some(spec) {
        Some("the project was changed during the sync: pins left unchanged, sync it again")
    } else if !write_json(state, &spec.name, "pins.json", &pins).await {
        Some("could not save pins.json: this sync's files are not pinned")
    } else {
        None
    };

    // Step 6: move the pinned files into the project's own store, if it has one.
    let storage = if failure.is_none() {
        settle_store(state, spec, &lease.watch()).await
    } else {
        None
    };

    let mut record = run.record.lock().unwrap();
    record.storage = storage;
    if let Some(msg) = failure {
        warn!("project '{}': {msg}", spec.name);
        record.status = Status::Failed;
        record.error = Some(msg.into());
        record.finished_at = Some(now());
        return;
    }
    let all_done = record.repos.iter().all(|r| r.status == Status::Done);
    let any_done = record.repos.iter().any(|r| r.status == Status::Done);
    record.status = match (all_done, any_done) {
        (true, _) => Status::Done,
        (false, true) => Status::Partial,
        _ if record.repos.iter().any(|r| r.files_done > 0) => Status::Partial,
        _ => Status::Failed,
    };
    record.finished_at = Some(now());
    info!("project '{}': sync {}", spec.name, record.status);
}

/// A repo of a sync that listed fine: what to fetch.
struct Listing {
    t: crate::hub::RepoType,
    commit: String,
    files: Vec<(String, u64)>,
    bytes: u64,
}

/// What syncing a repo fetched: its commit, the files now in the store, and whether that is
/// every file it lists.
type Fetched = (String, Vec<FetchedFile>, bool);

fn set_repo(run: &Run, i: usize, f: impl FnOnce(&mut RepoRecord)) {
    f(&mut run.record.lock().unwrap().repos[i]);
}

/// Step 1: resolve and list every repo, so the quota is checked before anything is downloaded.
/// `None` for a repo that failed.
async fn list_repos(state: &SharedState, spec: &ProjectSpec, run: &Run) -> Vec<Option<Listing>> {
    let mut listings = Vec::new();
    for (i, r) in spec.repos.iter().enumerate() {
        set_repo(run, i, |rec| rec.status = Status::Listing);
        let listing = async {
            let t = admin::parse_type(Some(&r.repo_type))?;
            admin::check_repo(state, t, &r.repo)?;
            let patterns = admin::compile_include(&r.include)?;
            let (commit, files) = admin::upstream_listing(state, t, &r.repo, &r.revision).await?;
            let files: Vec<_> = files
                .into_iter()
                .filter(|(p, _)| admin::included(&patterns, p))
                .collect();
            Ok::<_, OpError>((t, commit, files))
        }
        .await;
        match listing {
            Ok((t, commit, files)) => {
                let bytes = files.iter().map(|(_, s)| s).sum();
                set_repo(run, i, |rec| {
                    rec.commit = Some(commit.clone());
                    rec.files_total = files.len() as u64;
                    rec.bytes_total = bytes;
                    rec.status = Status::Pending;
                });
                listings.push(Some(Listing {
                    t,
                    commit,
                    files,
                    bytes,
                }));
            }
            Err(e) => {
                warn!("project '{}': {}: {e}", spec.name, r.repo);
                set_repo(run, i, |rec| {
                    rec.status = Status::Failed;
                    rec.error = Some(e.message.clone());
                });
                listings.push(None);
            }
        }
    }
    listings
}

/// Step 2, quota: repos are taken in order while they fit; the others are dropped.
fn apply_quota(spec: &ProjectSpec, run: &Run, listings: &mut [Option<Listing>]) {
    let mut planned = 0u64;
    for (i, l) in listings.iter_mut().enumerate() {
        let Some(Listing { bytes, .. }) = l else {
            continue;
        };
        if let Some(quota) = spec.quota {
            if planned + *bytes > quota.0 {
                let msg = format!(
                    "needs {bytes} bytes, only {} left of the {} byte quota",
                    quota.0.saturating_sub(planned),
                    quota.0
                );
                warn!(
                    "project '{}': {} over quota: {msg}",
                    spec.name, spec.repos[i].repo
                );
                set_repo(run, i, |rec| {
                    rec.status = Status::OverQuota;
                    rec.error = Some(msg.clone());
                });
                *l = None;
                continue;
            }
        }
        planned += *bytes;
    }
    run.record.lock().unwrap().bytes_planned = planned;
}

/// Step 3, download. One limiter for the whole project; all syncs share half the download
/// slots (`download_slots`), so a throttled sync never starves clients. Files fetched so far
/// are pinned as pending every `PENDING_PIN_FLUSH`, so eviction keeps them meanwhile.
async fn download_repos(
    state: &SharedState,
    spec: &ProjectSpec,
    run: &Run,
    listings: Vec<Option<Listing>>,
    deadline: Option<DateTime>,
    lease: &crate::store::Lease,
) -> Vec<Option<Fetched>> {
    let limit = spec.bandwidth_limit.map(|b| Arc::new(RateLimit::new(b.0)));
    let concurrency = (state.config.max_concurrent_downloads / 2).max(1);
    let sink: Arc<Mutex<Vec<FetchedFile>>> = Default::default();
    let (stop_flusher, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let flusher = {
        let (state, name, sink) = (state.clone(), spec.name.clone(), sink.clone());
        let lease = lease.watch();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(PENDING_PIN_FLUSH) => {
                        flush_pending(&state, &name, &sink, &lease).await;
                    }
                    _ = &mut stopped => return,
                }
            }
        })
    };
    let mut results: Vec<Option<Fetched>> = Vec::new();
    for (i, l) in listings.into_iter().enumerate() {
        let Some(Listing {
            t, commit, files, ..
        }) = l
        else {
            results.push(None);
            continue;
        };
        if !lease.held().await {
            break; // another node owns this project's sync now; checked again below
        }
        let r = &spec.repos[i];
        let job = admin::new_job(
            state,
            t,
            &r.repo,
            &r.revision,
            r.include.clone(),
            Some(spec.name.clone()),
        );
        run.jobs.lock().unwrap().insert(i, job.clone());
        set_repo(run, i, |rec| {
            rec.status = Status::Downloading;
            rec.job_id = Some(job.id());
        });
        let opts = FetchOptions {
            concurrency,
            limit: limit.clone(),
            deadline,
            sink: Some(sink.clone()),
            slots: Some(state.projects.download_slots.clone()),
        };
        let fetched = admin::fetch_files(state, &job, &commit, files, opts).await;
        let status = job.status();
        let error = job.error();
        let complete = status == Status::Done;
        set_repo(run, i, |rec| {
            rec.status = status;
            rec.files_done = fetched.len() as u64;
            rec.error = error.clone();
        });
        results.push(Some((commit, fetched, complete)));
    }
    let _ = stop_flusher.send(());
    let _ = flusher.await;
    results
}

/// Step 4, the new pins: a complete sync replaces the repo's pins; an incomplete one adds to
/// them, so nothing pinned before is released until a newer revision is fully in.
async fn new_pins(
    state: &SharedState,
    spec: &ProjectSpec,
    run: &Run,
    results: Vec<Option<Fetched>>,
) -> Pins {
    let mut pins: Pins = state.projects.read_json(&spec.name, "pins.json").await;
    pins.pending.clear();
    let keys: HashSet<String> = spec.repos.iter().map(RepoSpec::key).collect();
    pins.repos.retain(|k, _| keys.contains(k));
    let before = pins.repos.clone();
    let mut incomplete = Vec::new();
    for (i, result) in results.into_iter().enumerate() {
        let Some((commit, fetched, complete)) = result else {
            continue;
        };
        let key = spec.repos[i].key();
        let entry = pins.repos.entry(key).or_default();
        if complete {
            *entry = PinnedRepo {
                commit,
                synced_at: now(),
                files: fetched,
            };
        } else {
            incomplete.push(spec.repos[i].key());
            let known: HashSet<String> = entry.files.iter().map(|f| f.etag.clone()).collect();
            entry
                .files
                .extend(fetched.into_iter().filter(|f| !known.contains(&f.etag)));
            if entry.commit.is_empty() {
                entry.commit = commit;
            }
        }
    }
    // An incomplete sync keeps the old revision's files pinned next to the new ones; together
    // they may not fit the quota. Then pin only the old revision until a complete sync.
    if let Some(quota) = spec.quota {
        if pinned_bytes(&pins) > quota.0 {
            for key in &incomplete {
                match before.get(key) {
                    Some(old) => pins.repos.insert(key.clone(), old.clone()),
                    None => pins.repos.remove(key),
                };
            }
            warn!(
                "project '{}': partially synced files left unpinned: old and new revisions \
                 together exceed the quota",
                spec.name
            );
        }
        // Repos that kept old pins without syncing (over quota after it was lowered, listing
        // or download failures, window closed) give them up if the project is still over its
        // quota: what this sync completed fits, since planned bytes were checked against it.
        if pinned_bytes(&pins) > quota.0 {
            let over: Vec<String> = run
                .record
                .lock()
                .unwrap()
                .repos
                .iter()
                .zip(&spec.repos)
                .filter(|(rec, _)| rec.status != Status::Done)
                .map(|(_, r)| r.key())
                .collect();
            for key in over {
                if pins.repos.remove(&key).is_some() {
                    warn!("project '{}': unpinned {key}: over quota", spec.name);
                }
            }
        }
    }
    pins
}

/// Add the files fetched since the last flush to `pins.json`'s pending list. Only while this
/// node holds the sync lease (another node may own `pins.json` now); a failed write keeps the
/// batch for the next flush.
async fn flush_pending(
    state: &SharedState,
    name: &str,
    sink: &Mutex<Vec<FetchedFile>>,
    lease: &crate::store::LeaseWatch,
) {
    if sink.lock().unwrap().is_empty() || !lease.held().await {
        return;
    }
    let new: Vec<FetchedFile> = std::mem::take(&mut *sink.lock().unwrap());
    let mut pins: Pins = state.projects.read_json(name, "pins.json").await;
    pins.pending.extend(new.iter().cloned());
    if !write_json(state, name, "pins.json", &pins).await {
        warn!("project '{name}': cannot save pending pins, will retry");
        let mut sink = sink.lock().unwrap();
        let later = std::mem::replace(&mut *sink, new);
        sink.extend(later);
    }
}

/// Settle the project's store (see `stores.rs`) under its sync lease. A note for the run
/// record, `None` with `project_storage = "shared"`.
async fn settle_store(
    state: &SharedState,
    spec: &ProjectSpec,
    lease: &crate::store::LeaseWatch,
) -> Option<String> {
    if state.config.project_storage == crate::config::ProjectStorage::Shared {
        return None;
    }
    let pinned = state.projects.pinned_files(spec).await;
    Some(
        match crate::stores::settle(state, &spec.name, &pinned, lease).await {
            Ok((dir, done)) => {
                let summary = done.summary(&dir);
                if done.placed > 0 || done.released > 0 || done.full.is_some() {
                    info!("project '{}': {summary}", spec.name);
                }
                summary
            }
            Err(e) => {
                warn!(
                    "project '{}': files kept in the shared cache: {e}",
                    spec.name
                );
                format!("files kept in the shared cache: {e}")
            }
        },
    )
}

/// Every `stores::MAINTAIN_INTERVAL`: settle the stores of projects not syncing anywhere
/// (crash recovery, a dataset that appeared since the last sync) and empty orphan stores.
async fn maintain_stores(state: &SharedState) {
    if state.config.project_storage == crate::config::ProjectStorage::Shared {
        return;
    }
    let all = state.projects.all().await;
    let known: HashSet<String> = all.iter().map(|(p, _)| p.name.clone()).collect();
    crate::stores::evacuate_orphans(state, &known).await;
    for (spec, _) in all {
        if state
            .projects
            .running
            .lock()
            .unwrap()
            .contains_key(&spec.name)
        {
            continue;
        }
        let lock = state.projects.dir(&spec.name).join("sync.lock");
        let Ok(Some(lease)) = state.store.try_lease(&lock).await else {
            continue; // syncing on another node, which settles at the end
        };
        if state
            .projects
            .running
            .lock()
            .unwrap()
            .contains_key(&spec.name)
        {
            continue;
        }
        settle_store(state, &spec, &lease.watch()).await;
    }
}

/// Bytes pinned, each blob counted once.
fn pinned_bytes(pins: &Pins) -> u64 {
    let mut seen = HashSet::new();
    pins.repos
        .values()
        .flat_map(|r| &r.files)
        .filter(|f| seen.insert(f.etag.as_str()))
        .map(|f| f.size.unwrap_or(0))
        .sum()
}

// ---- scheduler ----------------------------------------------------------------------------

/// Background task starting each scheduled project's sync once per window.
pub fn start_scheduler(state: &SharedState) {
    if state.config.offline || tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let weak = Arc::downgrade(state);
    tokio::spawn(async move {
        let mut last_maintenance: Option<std::time::Instant> = None;
        loop {
            tokio::time::sleep(SCHEDULER_TICK).await;
            let Some(state) = weak.upgrade() else { return };
            tick(&state, DateTime::now_local()).await;
            if last_maintenance.is_none_or(|t| t.elapsed() >= crate::stores::MAINTAIN_INTERVAL) {
                last_maintenance = Some(std::time::Instant::now());
                maintain_stores(&state).await;
            }
        }
    });
}

async fn tick(state: &SharedState, now: DateTime) {
    for (spec, _) in state.projects.all().await {
        let Some(schedule) = spec
            .schedule
            .as_deref()
            .and_then(|s| Schedule::parse(s).ok())
        else {
            continue;
        };
        let Some((day, deadline)) = schedule.window(now) else {
            continue;
        };
        let sync_state: SyncState = state.projects.read_json(&spec.name, "state.json").await;
        if sync_state.last_window.as_deref() == Some(&day.to_string())
            || state
                .projects
                .running
                .lock()
                .unwrap()
                .contains_key(&spec.name)
        {
            continue;
        }
        let name = spec.name.clone();
        if let Err(e) = start(state, spec, "scheduled", Some((day, deadline))).await {
            if e.status != StatusCode::CONFLICT {
                warn!("project '{name}': scheduled sync not started: {e}");
            }
        }
    }
}

// ---- HTTP ---------------------------------------------------------------------------------

/// Project routes; `server::apps` puts them behind [`admin::require_token`].
pub fn routes() -> Router<SharedState> {
    use admin::respond;
    Router::new()
        .route(
            "/_mirror/projects",
            get(|State(s): State<SharedState>| async move { respond(list(&s).await) }),
        )
        .route(
            "/_mirror/projects/{name}",
            get(
                |State(s): State<SharedState>, Path(name): Path<String>| async move {
                    respond(get_project(&s, &name).await)
                },
            )
            .put(
                |State(s): State<SharedState>,
                 Path(name): Path<String>,
                 Json(mut spec): Json<ProjectSpec>| async move {
                    if !spec.name.is_empty() && spec.name != name {
                        return respond(Err(bad("name in body differs from URL".into())));
                    }
                    spec.name = name;
                    respond(put(&s, spec).await)
                },
            )
            .delete(
                |State(s): State<SharedState>, Path(name): Path<String>| async move {
                    respond(delete(&s, &name).await)
                },
            ),
        )
        .route(
            "/_mirror/projects/{name}/sync",
            post(
                |State(s): State<SharedState>, Path(name): Path<String>| async move {
                    respond(sync(&s, &name).await)
                },
            ),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dt(s: &str) -> DateTime {
        DateTime::parse(s).unwrap()
    }

    #[test]
    fn sizes() {
        assert_eq!(ByteSize::parse("500GB").unwrap().0, 500_000_000_000);
        assert_eq!(ByteSize::parse("1.5 TiB").unwrap().0, 1_649_267_441_664);
        assert_eq!(ByteSize::parse("20MB/s").unwrap().0, 20_000_000);
        assert_eq!(ByteSize::parse("1024").unwrap().0, 1024);
        assert!(ByteSize::parse("12 parsecs").is_err());
        assert!(ByteSize::parse("").is_err());
        let p: ProjectSpec =
            toml::from_str("name = \"x\"\nquota = 10\nbandwidth_limit = \"1MiB/s\"").unwrap();
        assert_eq!(p.quota, Some(ByteSize(10)));
        assert_eq!(p.bandwidth_limit, Some(ByteSize(1 << 20)));
    }

    #[test]
    fn windows() {
        let s = Schedule::parse("01:00-06:00").unwrap();
        assert_eq!(s.window(dt("2026-12-02 00:59")), None);
        assert_eq!(
            s.window(dt("2026-12-02 01:00")),
            Some((dt("2026-12-02 00:00").date, Some(dt("2026-12-02 06:00"))))
        );
        assert_eq!(s.window(dt("2026-12-02 06:00")), None);

        let night = Schedule::parse("22:30-04:00").unwrap();
        assert_eq!(
            night.window(dt("2026-12-02 23:00")),
            Some((dt("2026-12-02 00:00").date, Some(dt("2026-12-03 04:00"))))
        );
        assert_eq!(
            night.window(dt("2026-12-03 03:59")),
            Some((dt("2026-12-02 00:00").date, Some(dt("2026-12-03 04:00"))))
        );
        assert_eq!(night.window(dt("2026-12-03 12:00")), None);

        let open = Schedule::parse("03:00").unwrap();
        assert_eq!(open.window(dt("2026-12-02 02:00")), None);
        assert_eq!(
            open.window(dt("2026-12-02 15:00")),
            Some((dt("2026-12-02 00:00").date, None))
        );

        for bad in ["25:00", "1:60", "01:00-01:00", "nightly", "01:000"] {
            assert!(Schedule::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn names() {
        assert!(valid_name("llm-weights_2.0"));
        for bad in ["", ".hidden", "a/b", "..", &"x".repeat(65)] {
            assert!(!valid_name(bad), "{bad}");
        }
    }

    #[tokio::test]
    async fn rate_limit_paces() {
        let limit = RateLimit::new(1_000_000);
        let start = Instant::now();
        // The first second's worth is a burst; the next 200 KB takes ~0.2 s.
        limit.take(1_000_000).await;
        limit.take(200_000).await;
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(150), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(1500), "{elapsed:?}");
    }
}
