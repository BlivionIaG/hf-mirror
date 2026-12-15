//! On-disk cache.
//!
//! ```text
//! cache_dir/
//!   blobs/<etag>          file contents, content-addressed (sha256 for LFS/XET files, git sha1 otherwise)
//!   blobs/<etag>.part     download in progress (resumable)
//!   blobs/<etag>.lock     held by the node downloading it; lease refreshed every few seconds
//!   meta/refs/<type>--<org>--<name>/<revision>         -> commit id
//!   meta/files/<type>--<org>--<name>/<commit>/<sha256(path)>.json  -> {etag, size}
//!   meta/api/<sha256(url)>                               cached Hub API responses
//! ```
//!
//! Everything is written with write-to-temp + rename, and downloads are coordinated with lock
//! files, so several mirror nodes can share one `cache_dir` (e.g. on NFS behind a VIP).

use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::hub::RepoType;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::watch;

use crate::hub::{is_commit, ResolvePath, SEGMENT};

/// A download lock older than this (no lease refresh) is considered abandoned.
const LOCK_LEASE: Duration = Duration::from_secs(30);
const LOCK_REFRESH: Duration = Duration::from_secs(5);
/// How often a reader waiting on an in-progress download polls the file.
const TAIL_POLL: Duration = Duration::from_millis(50);
/// Writer flushes to disk (and becomes visible to readers) at least every this many bytes.
const WRITE_BATCH: usize = 1 << 20;
const READ_CHUNK: usize = 256 * 1024;
/// Minimum time between two "last used" updates of a blob (see `touch_if_old`). Must stay
/// below the eviction grace period (`evict::GRACE`) so a blob served recently is never
/// eligible for eviction.
pub(crate) const TOUCH_INTERVAL: Duration = Duration::from_secs(5 * 60);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMeta {
    pub commit: String,
    /// Normalized etag: sha256 of the content for LFS/XET files, git blob sha1 for regular files.
    pub etag: String,
    pub size: Option<u64>,
    #[serde(default)]
    pub file: String,
    /// Set when this was learned with a client's own token (hash of its `Authorization`):
    /// only that client may reuse it without asking upstream. `None`: visible to everyone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// XET file hash (`X-Xet-Hash`) when upstream stores the file in XET: lets `hf_xet` clients
    /// fetch it chunk by chunk through the mirror's CAS endpoints (see `crate::xet`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xet_hash: Option<String>,
}

/// Cached `/api` responses are kept at most this long (only served when upstream is down).
const API_CACHE_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 3600);
/// Upper bound on `meta/api/`: any client can add entries (one per distinct URL), so without
/// one it could fill the disk. Oldest entries go first.
pub const API_CACHE_MAX_BYTES: u64 = 1 << 30;
/// Prune `meta/api/` after this many bytes were written to it by this process...
const API_PRUNE_AFTER_BYTES: u64 = 64 << 20;
/// ...and at least this often anyway.
pub const API_PRUNE_INTERVAL: Duration = Duration::from_secs(3600);

pub struct Store {
    root: PathBuf,
    /// Which project stores readers may use (see `crate::stores`).
    project_storage: crate::config::ProjectStorage,
    local: Arc<LocalWrites>,
    /// Bytes written to `meta/api/` since the last prune.
    api_written: AtomicU64,
    api_pruning: Arc<AtomicBool>,
}

/// Downloads running in this process, so local readers following one are woken when it
/// writes instead of polling the filesystem (readers following another node's download
/// still poll).
#[derive(Default)]
struct LocalWrites {
    /// Object path -> progress counter, bumped on every flush and when the download ends.
    writers: std::sync::Mutex<std::collections::HashMap<PathBuf, Arc<watch::Sender<u64>>>>,
    /// Bytes this process wrote into downloads, in progress or finished (eviction uses it to
    /// skip scans; see `evict.rs`). Resumed or retried bytes count again, which only
    /// overestimates.
    written: AtomicU64,
}

impl LocalWrites {
    fn subscribe(&self, blob: &Path) -> Option<watch::Receiver<u64>> {
        Some(self.writers.lock().unwrap().get(blob)?.subscribe())
    }
}

/// How long a reader following a local download waits for news before checking anyway.
const LOCAL_WAIT_MAX: Duration = Duration::from_secs(1);

impl Store {
    pub fn new(root: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let root = root.into();
        for dir in [
            "blobs",
            "xet",
            "meta/refs",
            "meta/refs-scoped",
            "meta/files",
            "meta/api",
        ] {
            std::fs::create_dir_all(root.join(dir))
                .map_err(|e| anyhow::anyhow!("cannot create {}: {e}", root.join(dir).display()))?;
        }
        Ok(Self {
            root,
            project_storage: Default::default(),
            local: Arc::default(),
            api_written: AtomicU64::new(0),
            api_pruning: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Set `project_storage` (default: `shared`).
    pub fn with_project_storage(mut self, mode: crate::config::ProjectStorage) -> Self {
        self.project_storage = mode;
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Total bytes this process has written into downloads so far (`.part` files included).
    pub fn written_bytes(&self) -> u64 {
        self.local.written.load(Ordering::Relaxed)
    }

    // ---- metadata -------------------------------------------------------------------------

    fn repo_dir(&self, kind: &str, rp: &ResolvePath) -> PathBuf {
        self.root.join("meta").join(kind).join(format!(
            "{}--{}",
            rp.repo_type.plural(),
            rp.repo.replace('/', "--")
        ))
    }

    /// Shared refs in `meta/refs/<repo>/`; refs learned with a client's own token in
    /// `meta/refs-scoped/<scope>/<repo>/`, so each token follows its own view of a branch.
    fn ref_path(&self, rp: &ResolvePath, scope: Option<&str>) -> Option<PathBuf> {
        let rev = percent_encoding::utf8_percent_encode(&rp.revision, SEGMENT).to_string();
        let dir = match scope {
            None => self.repo_dir("refs", rp),
            Some(s) if is_hex(s, 64) => {
                let shared = self.repo_dir("refs", rp);
                self.root
                    .join("meta/refs-scoped")
                    .join(s)
                    .join(shared.file_name()?)
            }
            Some(_) => return None,
        };
        Some(dir.join(rev))
    }

    /// Shared metadata lives in `<commit>/`, metadata learned with a client's own token in
    /// `<commit>/scoped/<scope>/`, one copy per token, so tokens never evict each other.
    fn meta_path(&self, rp: &ResolvePath, commit: &str, scope: Option<&str>) -> Option<PathBuf> {
        if !is_commit(commit) || scope.is_some_and(|s| !is_hex(s, 64)) {
            return None;
        }
        let mut dir = self.repo_dir("files", rp).join(commit);
        if let Some(scope) = scope {
            dir = dir.join("scoped").join(scope);
        }
        Some(dir.join(format!("{}.json", sha256_hex(rp.file.as_bytes()))))
    }

    /// Commit id the given revision pointed to last time we asked upstream.
    /// `scope`: `None` for the shared ref, or a token's own ref (see `ref_path`).
    pub async fn read_ref(&self, rp: &ResolvePath, scope: Option<&str>) -> Option<String> {
        if is_commit(&rp.revision) {
            return Some(rp.revision.clone());
        }
        let commit = tokio::fs::read_to_string(self.ref_path(rp, scope)?)
            .await
            .ok()?;
        let commit = commit.trim();
        is_commit(commit).then(|| commit.to_string())
    }

    pub async fn write_ref(&self, rp: &ResolvePath, commit: &str, scope: Option<&str>) {
        if is_commit(&rp.revision) || !is_commit(commit) {
            return;
        }
        if let Some(path) = self.ref_path(rp, scope) {
            self.write_atomic(&path, commit.as_bytes()).await;
        }
    }

    /// Shared (unscoped) metadata only.
    pub async fn read_meta(&self, rp: &ResolvePath, commit: &str) -> Option<FileMeta> {
        self.read_meta_file(rp, commit, None).await
    }

    /// Metadata a caller with `scope` may use: the shared copy, else its own scoped copy.
    pub async fn read_meta_for(
        &self,
        rp: &ResolvePath,
        commit: &str,
        scope: Option<&str>,
    ) -> Option<FileMeta> {
        if let Some(meta) = self.read_meta(rp, commit).await {
            return Some(meta);
        }
        self.read_meta_file(rp, commit, Some(scope?)).await
    }

    async fn read_meta_file(
        &self,
        rp: &ResolvePath,
        commit: &str,
        scope: Option<&str>,
    ) -> Option<FileMeta> {
        let data = tokio::fs::read(self.meta_path(rp, commit, scope)?)
            .await
            .ok()?;
        let meta: FileMeta = serde_json::from_slice(&data).ok()?;
        // Older versions cached files whose etag isn't a checksum without verifying them:
        // ignore such entries, so the file goes back through upstream (which now refuses it).
        let verifiable = is_hex(&meta.etag, 64) || is_hex(&meta.etag, 40);
        (verifiable && meta.scope.as_deref() == scope).then_some(meta)
    }

    pub async fn write_meta(&self, rp: &ResolvePath, meta: &FileMeta) {
        let path = self.meta_path(rp, &meta.commit, meta.scope.as_deref());
        if let (Some(path), Ok(json)) = (path, serde_json::to_vec(meta)) {
            self.write_atomic(&path, &json).await;
        }
    }

    fn api_path(&self, key: &str) -> PathBuf {
        self.root.join("meta/api").join(sha256_hex(key.as_bytes()))
    }

    /// Cached API response: (content-type, body).
    pub async fn read_api(&self, key: &str) -> Option<(String, Bytes)> {
        let data = tokio::fs::read(self.api_path(key)).await.ok()?;
        let nl = data.iter().position(|b| *b == b'\n')?;
        let ctype = String::from_utf8(data[..nl].to_vec()).ok()?;
        Some((ctype, Bytes::from(data).slice(nl + 1..)))
    }

    pub async fn write_api(&self, key: &str, content_type: &str, body: &[u8]) {
        let mut data = Vec::with_capacity(content_type.len() + 1 + body.len());
        data.extend_from_slice(content_type.replace('\n', "").as_bytes());
        data.push(b'\n');
        data.extend_from_slice(body);
        self.write_atomic(&self.api_path(key), &data).await;
        let written = self
            .api_written
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        if written + data.len() as u64 >= API_PRUNE_AFTER_BYTES {
            self.spawn_prune_api();
        }
    }

    /// Prune `meta/api/` in the background (at most one pass at a time per process).
    pub fn spawn_prune_api(&self) {
        if self.api_pruning.swap(true, Ordering::AcqRel) {
            return;
        }
        self.api_written.store(0, Ordering::Relaxed);
        let (dir, busy) = (self.root.join("meta/api"), self.api_pruning.clone());
        tokio::task::spawn_blocking(move || {
            let removed = prune_api_dir(&dir, API_CACHE_MAX_BYTES, API_CACHE_MAX_AGE);
            if removed > 0 {
                tracing::info!("pruned {removed} cached API responses");
            }
            busy.store(false, Ordering::Release);
        });
    }

    /// Best-effort atomic write; metadata is a cache, so failures are only logged.
    /// Returns whether the write succeeded.
    pub(crate) async fn write_atomic(&self, path: &Path, data: &[u8]) -> bool {
        match write_file_atomic(path, data).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!("failed to write {}: {e}", path.display());
                false
            }
        }
    }

    // ---- blobs ----------------------------------------------------------------------------

    /// Where a blob lives in the shared cache (and where it is downloaded to).
    pub fn blob_path(&self, etag: &str) -> PathBuf {
        self.root.join("blobs").join(blob_name(etag))
    }

    /// Where a blob lives in a project's store (see `crate::stores`).
    pub fn store_blob_path(&self, project: &str, etag: &str) -> PathBuf {
        self.root
            .join(crate::stores::DIR)
            .join(project)
            .join("blobs")
            .join(blob_name(etag))
    }

    /// A complete copy of the blob in a project store, if the shared cache has none.
    async fn store_copy(&self, etag: &str) -> Option<PathBuf> {
        let root = self.root.clone();
        let name = blob_name(etag);
        let mode = self.project_storage;
        tokio::task::spawn_blocking(move || {
            crate::stores::readable_store_dirs(&root, mode)
                .into_iter()
                .map(|(_, dir)| dir.join("blobs").join(&name))
                .find(|p| p.is_file())
        })
        .await
        .ok()
        .flatten()
    }

    /// Where the complete blob is: the shared cache, else a project store.
    pub async fn locate_blob(&self, etag: &str) -> Option<PathBuf> {
        let shared = self.blob_path(etag);
        if tokio::fs::try_exists(&shared).await.unwrap_or(false) {
            return Some(shared);
        }
        self.store_copy(etag).await
    }

    /// Open a blob for reading, starting a download through `fetch` if it isn't cached yet.
    ///
    /// The returned reader streams data as soon as it lands on disk, whether this node or
    /// another node sharing the cache is the one downloading it.
    pub async fn open_blob<F, Fut>(
        &self,
        meta: &FileMeta,
        fetch: F,
    ) -> Result<BlobReader, BlobError>
    where
        F: FnOnce(Download) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        // A project's pinned files may live in its store instead of `blobs/`. Never download
        // into a store: if the copy there vanished meanwhile, fall back to the shared cache.
        let shared = self.blob_path(&meta.etag);
        if !tokio::fs::try_exists(&shared).await.unwrap_or(false) {
            if let Some(path) = self.store_copy(&meta.etag).await {
                if let Some(reader) = self.open_complete(&path).await {
                    return Ok(reader);
                }
            }
        }
        let reader = self.open_object(shared, meta, Check::Etag, fetch).await?;
        // A settle may have moved the blob into a store between the check above and the
        // open: serve that copy rather than wait on a download (or fail when offline). A
        // download started meanwhile still finishes; the next settle drops its copy.
        if !reader.is_complete() {
            if let Some(path) = self.store_copy(&meta.etag).await {
                if let Some(store_reader) = self.open_complete(&path).await {
                    return Ok(store_reader);
                }
            }
        }
        Ok(reader)
    }

    /// `open_blob` for any content-checked object stored at `blob` (e.g. XET xorb segments),
    /// with the same download coordination and tailing readers.
    pub async fn open_object<F, Fut>(
        &self,
        blob: PathBuf,
        meta: &FileMeta,
        check: Check,
        fetch: F,
    ) -> Result<BlobReader, BlobError>
    where
        F: FnOnce(Download) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let part = sibling(&blob, ".part");
        let lock = sibling(&blob, ".lock");
        let mut fetch = Some(fetch);
        // Only needed to download (lock and part files live next to the object).
        let mut dir_ready = false;

        for _ in 0..20 {
            // Cache hit: open first, then look at the open file (one lookup by path, not two).
            if let Ok(file) = tokio::fs::File::open(&blob).await {
                let m = file.metadata().await.map_err(BlobError::Io)?;
                // A blob not used for a while may be about to be evicted (possibly by another
                // node, which on NFS would leave us reading a stale handle): record the hit
                // under the blob's lock, which eviction takes before deleting, and check it is
                // still there. A fresh mtime already keeps eviction away.
                if is_older_than_touch_interval(&m) && !self.hold_path(&blob).await {
                    // Evicted meanwhile (then download it again), or the lock stayed busy
                    // (eviction on a slow filesystem): don't read a file that may be deleted
                    // under us. Try again.
                    continue;
                }
                return Ok(BlobReader {
                    file,
                    blob,
                    lock,
                    size: Some(m.len()),
                    complete: true,
                    touched: None,
                    progress: None,
                });
            }

            let Some(start_fetch) = fetch.take() else {
                // Someone else is (or was) downloading; follow along.
                match self.follow(&blob, &part, &lock, meta.size).await? {
                    Some(reader) => return Ok(reader),
                    None => continue,
                }
            };

            if !dir_ready {
                if let Some(parent) = blob.parent() {
                    tokio::fs::create_dir_all(parent)
                        .await
                        .map_err(BlobError::Io)?;
                }
                dir_ready = true;
            }
            let token = lock_token();
            match try_create_lock(&lock, &token).await {
                Ok(true) => {
                    // We own the download. Re-check: it may have completed just before.
                    if tokio::fs::try_exists(&blob).await.unwrap_or(false) {
                        let _ = tokio::fs::remove_file(&lock).await;
                        fetch = Some(start_fetch);
                        continue;
                    }
                    // Create the part file now so readers can open it immediately.
                    let part_file = tokio::fs::OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .read(true)
                        .write(true)
                        .open(&part)
                        .await
                        .map_err(BlobError::Io)?;
                    let reader_file = tokio::fs::File::open(&part).await.map_err(BlobError::Io)?;
                    let guard = LockGuard::new(lock.clone(), token);
                    let progress = Arc::new(watch::Sender::new(0));
                    let watcher = progress.subscribe();
                    self.local
                        .writers
                        .lock()
                        .unwrap()
                        .insert(blob.clone(), progress.clone());
                    tokio::spawn(start_fetch(Download {
                        meta: meta.clone(),
                        check,
                        part: part.clone(),
                        blob: blob.clone(),
                        file: part_file,
                        _guard: guard,
                        progress,
                        local: self.local.clone(),
                        integrity_failures: 0,
                    }));
                    return Ok(BlobReader {
                        file: reader_file,
                        blob,
                        lock,
                        size: meta.size,
                        complete: false,
                        touched: None,
                        progress: Some(watcher),
                    });
                }
                Ok(false) => {
                    fetch = Some(start_fetch);
                    if lock_is_stale(&lock).await {
                        tracing::warn!("removing stale download lock {}", lock.display());
                        let _ = tokio::fs::remove_file(&lock).await;
                        continue;
                    }
                    match self.follow(&blob, &part, &lock, meta.size).await? {
                        Some(reader) => return Ok(reader),
                        None => continue,
                    }
                }
                Err(e) => return Err(BlobError::Io(e)),
            }
        }
        Err(BlobError::Failed("could not acquire blob".into()))
    }

    /// Wait for the part file of a download owned by someone else and open it.
    /// `None` means the situation changed (finished, failed, lock gone): retry from the top.
    async fn follow(
        &self,
        blob: &Path,
        part: &Path,
        lock: &Path,
        size: Option<u64>,
    ) -> Result<Option<BlobReader>, BlobError> {
        loop {
            if tokio::fs::try_exists(blob).await.unwrap_or(false) {
                return Ok(None);
            }
            if let Ok(file) = tokio::fs::File::open(part).await {
                return Ok(Some(BlobReader {
                    file,
                    blob: blob.to_path_buf(),
                    lock: lock.to_path_buf(),
                    size,
                    complete: false,
                    touched: None,
                    progress: self.local.subscribe(blob),
                }));
            }
            if !tokio::fs::try_exists(lock).await.unwrap_or(false) || lock_is_stale(lock).await {
                return Ok(None);
            }
            tokio::time::sleep(TAIL_POLL).await;
        }
    }

    /// Wait until a blob that is being downloaded (by any node) is published.
    /// Errors if the download stops (lock released or stale) without publishing.
    pub async fn wait_blob(&self, etag: &str) -> Result<(), String> {
        if self.store_copy(etag).await.is_some() {
            return Ok(());
        }
        let blob = self.blob_path(etag);
        let lock = sibling(&blob, ".lock");
        let mut missing_lock_checks = 0;
        loop {
            if tokio::fs::try_exists(&blob).await.unwrap_or(false) {
                return Ok(());
            }
            let alive =
                tokio::fs::try_exists(&lock).await.unwrap_or(false) && !lock_is_stale(&lock).await;
            if alive {
                missing_lock_checks = 0;
            } else {
                // Tolerate the short window between lock creation and our first look.
                missing_lock_checks += 1;
                if missing_lock_checks > 3 {
                    return Err("download failed".into());
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Everything the metadata cache knows about, with how much of it is in `blobs/`.
    pub async fn catalog(&self) -> Vec<CachedRepo> {
        let root = self.root.clone();
        let mode = self.project_storage;
        tokio::task::spawn_blocking(move || scan_catalog(&root, mode))
            .await
            .unwrap_or_default()
    }

    /// (number of complete blobs, their total size, downloads in progress), project stores
    /// included (a blob copied into two stores counts twice: it takes the space twice).
    pub async fn blob_stats(&self) -> (u64, u64, u64) {
        let s = self.blob_stats_split().await;
        (s.shared.0 + s.stores.0, s.shared.1 + s.stores.1, s.partial)
    }

    /// Like `blob_stats`, with the shared `blobs/` (what eviction and `max_cache_size` cover)
    /// apart from project stores.
    pub async fn blob_stats_split(&self) -> BlobStats {
        let root = self.root.clone();
        let mode = self.project_storage;
        tokio::task::spawn_blocking(move || {
            let mut stats = BlobStats::default();
            let count = |dir: &Path, into: &mut (u64, u64), partial: &mut u64| {
                for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.ends_with(".part") {
                        *partial += 1;
                    } else if !name.contains('.') {
                        into.0 += 1;
                        into.1 += entry.metadata().map(|m| m.len()).unwrap_or(0);
                    }
                }
            };
            count(&root.join("blobs"), &mut stats.shared, &mut stats.partial);
            for (_, d) in crate::stores::readable_store_dirs(&root, mode) {
                count(&d.join("blobs"), &mut stats.stores, &mut stats.partial);
            }
            stats
        })
        .await
        .unwrap_or_default()
    }

    /// Take an exclusive lease on `path` (same lock-file mechanism as downloads, so it works
    /// across nodes sharing the cache). `None` if someone else holds a live one.
    pub async fn try_lease(&self, path: &Path) -> std::io::Result<Option<Lease>> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        for _ in 0..2 {
            let token = lock_token();
            if try_create_lock(path, &token).await? {
                return Ok(Some(Lease(LockGuard::new(path.to_path_buf(), token))));
            }
            if !lock_is_stale(path).await {
                return Ok(None);
            }
            take_over_stale_lock(path).await;
        }
        Ok(None)
    }

    /// Whether someone (any node) holds a live lease on `path`.
    pub async fn lease_alive(&self, path: &Path) -> bool {
        tokio::fs::try_exists(path).await.unwrap_or(false) && !lock_is_stale(path).await
    }

    /// Mark a cached blob as recently used (for LRU eviction).
    pub async fn touch_blob(&self, etag: &str) {
        let Some(blob) = self.locate_blob(etag).await else {
            return;
        };
        if let Ok(mtime) = tokio::fs::metadata(&blob).await.and_then(|m| m.modified()) {
            touch_if_old(&blob, mtime).await;
        }
    }

    /// Record a cache hit for a blob without serving it: under the blob's lock (which eviction
    /// also takes before deleting), bump its last-used time and check it is still there. True
    /// means the blob is cached and protected from eviction for at least `evict::GRACE`.
    pub async fn hold_blob(&self, etag: &str) -> bool {
        if self.hold_path(&self.blob_path(etag)).await {
            return true;
        }
        match self.store_copy(etag).await {
            Some(path) => self.hold_path(&path).await,
            None => false,
        }
    }

    /// [`Self::hold_blob`] for any cached object (blob or XET range).
    pub(crate) async fn hold_path(&self, blob: &Path) -> bool {
        let lock = sibling(blob, ".lock");
        let exists = || async { tokio::fs::try_exists(blob).await.unwrap_or(false) };
        // The lock is held briefly by eviction, or by a download that just published.
        for _ in 0..50 {
            if !exists().await {
                return false;
            }
            if let Ok(Some(_lease)) = self.try_lease(&lock).await {
                if let Ok(mtime) = tokio::fs::metadata(blob).await.and_then(|m| m.modified()) {
                    touch_if_old(blob, mtime).await;
                }
                return exists().await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    }

    /// Reader for an object that is already complete at `path` (`None` if it isn't there).
    /// Like `open_object`, a hit on an object not used for a while is recorded under its lock
    /// first, so eviction neither deletes it under the reader nor forgets it was used; `None`
    /// too if that lock stays busy.
    pub async fn open_complete(&self, path: &Path) -> Option<BlobReader> {
        let file = tokio::fs::File::open(path).await.ok()?;
        let m = file.metadata().await.ok()?;
        if is_older_than_touch_interval(&m) && !self.hold_path(path).await {
            return None;
        }
        Some(BlobReader {
            file,
            blob: path.to_path_buf(),
            lock: sibling(path, ".lock"),
            size: Some(m.len()),
            complete: true,
            touched: None,
            progress: None,
        })
    }

    /// Whether the blob is fully cached.
    pub async fn has_blob(&self, etag: &str) -> bool {
        self.locate_blob(etag).await.is_some()
    }
}

#[derive(Debug)]
pub enum BlobError {
    Io(std::io::Error),
    Failed(String),
}

impl std::fmt::Display for BlobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BlobError::Io(e) => write!(f, "io error: {e}"),
            BlobError::Failed(e) => write!(f, "{e}"),
        }
    }
}

// ---- downloading --------------------------------------------------------------------------

/// How a finished download is verified before it is published.
#[derive(Clone, Copy, Debug)]
pub enum Check {
    /// sha256 / git sha1 of the content must equal `FileMeta::etag`.
    Etag,
    /// A run of exactly `chunks` serialized XET chunks that all decompress to their declared
    /// size. Their hashes are written next to the object (`<object>.hashes`) before it is
    /// published; the hashes themselves are checked later against a file hash
    /// (see `crate::xet`).
    XetChunks { chunks: u32 },
}

/// Everything a downloader needs. Dropping it releases the lock (and keeps the `.part` for resume).
pub struct Download {
    pub meta: FileMeta,
    check: Check,
    pub part: PathBuf,
    pub blob: PathBuf,
    pub file: tokio::fs::File,
    _guard: LockGuard,
    /// Wakes local readers (see `LocalWrites`).
    progress: Arc<watch::Sender<u64>>,
    local: Arc<LocalWrites>,
    /// Times the downloaded content failed verification (for metrics).
    integrity_failures: u32,
}

impl Drop for Download {
    fn drop(&mut self) {
        // Dropping the last sender wakes the readers, which then check how it ended.
        let mut writers = self.local.writers.lock().unwrap();
        if writers
            .get(&self.blob)
            .is_some_and(|w| Arc::ptr_eq(w, &self.progress))
        {
            writers.remove(&self.blob);
        }
    }
}

impl Download {
    /// Bytes already present in the part file (resume offset).
    pub async fn existing_len(&self) -> std::io::Result<u64> {
        Ok(self.file.metadata().await?.len())
    }

    /// Stream `body` into the part file starting at `offset` (truncating anything after it),
    /// verify size + hash once complete, then publish the blob. Returns Ok(false) if the
    /// stream ended early (resumable), Err on integrity failure.
    ///
    /// The checksum is computed while writing (after re-reading only the part already on
    /// disk, when resuming), so a finished download is not read back in full before it is
    /// published.
    pub async fn write_from<S, E>(&mut self, offset: u64, body: S) -> Result<bool, String>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        let io = |e: std::io::Error| format!("write {}: {e}", self.part.display());
        self.file.set_len(offset).await.map_err(io)?;
        let mut hasher = match self.check {
            Check::Etag => Hasher::for_etag(&self.meta.etag, self.meta.size),
            Check::XetChunks { .. } => None,
        };
        if let (Some(h), true) = (&mut hasher, offset > 0) {
            h.update_from_file(&self.part, offset).await.map_err(io)?;
        }
        self.file.seek(SeekFrom::Start(offset)).await.map_err(io)?;
        let mut written = offset;
        let mut buf = Vec::with_capacity(WRITE_BATCH);
        let mut body = body;
        let mut stream_err = None;
        while let Some(chunk) = body.next().await {
            match chunk {
                Ok(chunk) => {
                    if let Some(h) = &mut hasher {
                        h.update(&chunk);
                    }
                    buf.extend_from_slice(&chunk);
                    if buf.len() >= WRITE_BATCH {
                        let n = flush(&mut self.file, &mut buf).await.map_err(io)?;
                        written += n;
                        self.wrote(n);
                    }
                }
                Err(e) => {
                    stream_err = Some(e.to_string());
                    break;
                }
            }
            if let Some(size) = self.meta.size {
                if written + buf.len() as u64 > size {
                    return Err(self
                        .fail_integrity(format!("upstream sent more than {size} bytes"))
                        .await);
                }
            }
        }
        let n = flush(&mut self.file, &mut buf).await.map_err(io)?;
        written += n;
        self.wrote(n);

        if let Some(e) = stream_err {
            tracing::warn!(
                "download of {} interrupted at {written} bytes: {e}",
                self.meta.file
            );
            return Ok(false);
        }
        if let Some(size) = self.meta.size {
            if written < size {
                return Ok(false);
            }
        }
        self.finish(hasher.map(Hasher::finish)).await.map(|_| true)
    }

    /// `digest`: the content hash computed while writing, if it was.
    async fn finish(&mut self, digest: Option<String>) -> Result<(), String> {
        if let Check::XetChunks { chunks } = self.check {
            let part = self.part.clone();
            let parsed =
                tokio::task::spawn_blocking(move || crate::xet::index_segment_file(&part, chunks))
                    .await
                    .map_err(|e| e.to_string())?;
            let index = match parsed {
                Ok(index) => index,
                Err(e) => return Err(self.fail_integrity(e).await),
            };
            let hashes = crate::xet::hashes_path(&self.blob);
            write_file_atomic(&hashes, &index)
                .await
                .map_err(|e| format!("write {}: {e}", hashes.display()))?;
        } else {
            self.check_etag(digest).await?;
        }
        self.file.sync_all().await.map_err(|e| e.to_string())?;
        tokio::fs::rename(&self.part, &self.blob)
            .await
            .map_err(|e| format!("publish {}: {e}", self.blob.display()))?;
        self.bump();
        Ok(())
    }

    async fn check_etag(&mut self, digest: Option<String>) -> Result<(), String> {
        let actual = match digest {
            Some(d) => Some(d),
            // Not hashed while writing (git sha1 of a file of unknown size): read it back.
            None => hash_file(&self.part, &self.meta.etag, self.meta.size)
                .await
                .map_err(|e| format!("hash {}: {e}", self.part.display()))?,
        };
        match actual {
            Some(actual) if actual == self.meta.etag => {}
            Some(actual) => {
                return Err(self
                    .fail_integrity(format!(
                        "checksum mismatch: expected {}, got {actual}",
                        self.meta.etag
                    ))
                    .await)
            }
            None => {
                return Err(self
                    .fail_integrity(format!(
                        "cannot verify etag {:?}: not a sha256 or git sha1",
                        self.meta.etag
                    ))
                    .await)
            }
        }
        Ok(())
    }

    /// Throw away the bad data: unlink the part file (readers still holding the old one notice
    /// it never gets published) and start a fresh, empty one for the next attempt.
    async fn fail_integrity(&mut self, msg: String) -> String {
        self.integrity_failures += 1;
        let _ = tokio::fs::remove_file(&self.part).await;
        match tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&self.part)
            .await
        {
            Ok(fresh) => self.file = fresh,
            Err(e) => return format!("{msg}; and cannot recreate part file: {e}"),
        }
        self.bump();
        msg
    }

    /// How many times the content written so far failed verification.
    pub fn integrity_failures(&self) -> u32 {
        self.integrity_failures
    }

    /// Release the lock without publishing (keeps the part file for a later resume).
    pub fn abandon(self) {
        drop(self);
    }

    /// After a flush of `n` bytes: account for them and wake local readers.
    fn wrote(&self, n: u64) {
        self.local.written.fetch_add(n, Ordering::Relaxed);
        self.bump();
    }

    fn bump(&self) {
        self.progress.send_modify(|n| *n = n.wrapping_add(1));
    }
}

/// `path` with `ext` appended (`blobs/x` -> `blobs/x.lock`).
pub(crate) fn sibling(path: &Path, ext: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(ext);
    PathBuf::from(s)
}

/// A temp name next to `path` that no other writer uses, on this node or another one sharing
/// the cache (containers often all run as PID 1, so the PID alone is not enough).
pub(crate) fn temp_path(path: &Path) -> PathBuf {
    static PREFIX: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let prefix = PREFIX.get_or_init(|| {
        let mut r = [0u8; 6];
        let _ = getrandom::fill(&mut r);
        format!("{}-{}", std::process::id(), hex::encode(r))
    });
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    sibling(path, &format!(".tmp.{prefix}.{n}"))
}

/// Write-to-temp + rename, for files other nodes may read at any time.
pub(crate) async fn write_file_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = temp_path(path);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let result = async {
        tokio::fs::write(&tmp, data).await?;
        tokio::fs::rename(&tmp, path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

async fn flush(file: &mut tokio::fs::File, buf: &mut Vec<u8>) -> std::io::Result<u64> {
    if buf.is_empty() {
        return Ok(0);
    }
    file.write_all(buf).await?;
    file.flush().await?;
    let n = buf.len() as u64;
    buf.clear();
    Ok(n)
}

/// Whether a cached object was last marked used more than `TOUCH_INTERVAL` ago.
fn is_older_than_touch_interval(m: &std::fs::Metadata) -> bool {
    m.modified()
        .is_ok_and(|t| SystemTime::now().duration_since(t).unwrap_or_default() > TOUCH_INTERVAL)
}

/// A blob's mtime is its "last used" time for LRU eviction (atime is often disabled, e.g. on
/// ZFS). Bumped at most once per `TOUCH_INTERVAL` to keep reads cheap.
async fn touch_if_old(blob: &Path, mtime: SystemTime) {
    let stale = SystemTime::now()
        .duration_since(mtime)
        .is_ok_and(|age| age > TOUCH_INTERVAL);
    if stale {
        let blob = blob.to_path_buf();
        let _ = tokio::task::spawn_blocking(move || {
            std::fs::File::open(&blob).and_then(|f| f.set_modified(SystemTime::now()))
        })
        .await;
    }
}

/// Remove a stale lock without risking removing a fresh one created meanwhile by another
/// node that took it over first: move it aside atomically, check that what we moved is still
/// the stale lock we looked at, and put it back (without overwriting) otherwise.
async fn take_over_stale_lock(path: &Path) {
    let Ok(stale_token) = tokio::fs::read_to_string(path).await else {
        return;
    };
    let aside = sibling(path, &format!(".stale.{}", lock_token()));
    if tokio::fs::rename(path, &aside).await.is_err() {
        return; // someone else moved or removed it
    }
    let same = tokio::fs::read_to_string(&aside).await.ok().as_deref() == Some(&stale_token)
        && lock_is_stale(&aside).await;
    if same {
        tracing::warn!("removed stale lock {}", path.display());
    } else if tokio::fs::hard_link(&aside, path).await.is_err() {
        // Another node created a new lock in between: it now owns `path`. The owner of the
        // lock we moved sees its lease is lost (`Lease::held`, the refresher) and stops.
        tracing::warn!("lock {} changed hands during takeover", path.display());
    }
    let _ = tokio::fs::remove_file(&aside).await;
}

/// An exclusive lock held until dropped; see `Store::try_lease`.
pub struct Lease(LockGuard);

impl Lease {
    /// A handle that can check `held()` from another task.
    pub fn watch(&self) -> LeaseWatch {
        LeaseWatch {
            path: self.0.path.clone(),
            token: self.0.token.clone(),
            lost: self.0.lost.clone(),
        }
    }

    /// Whether the lock is still ours; see `LeaseWatch::held`.
    pub async fn held(&self) -> bool {
        self.watch().held().await
    }
}

/// Checks whether a `Lease` is still held, without owning it.
#[derive(Clone)]
pub struct LeaseWatch {
    path: PathBuf,
    token: String,
    lost: Arc<AtomicBool>,
}

impl LeaseWatch {
    /// Whether the lock is still ours. A lease can be lost if this node stalled past the lease
    /// and another node took over, or in the rare race where a takeover cannot put back a lock
    /// it moved aside: work done under it must not be committed then.
    pub async fn held(&self) -> bool {
        if self.lost.load(Ordering::Relaxed) {
            return false;
        }
        let (p, t) = (self.path.clone(), self.token.clone());
        tokio::task::spawn_blocking(move || owns_lock(&p, &t))
            .await
            .unwrap_or(false)
    }
}

/// Lock file owned by this process. Its mtime is refreshed while held; removed on drop.
struct LockGuard {
    path: PathBuf,
    /// Unique content written into the lock file, so we only ever touch or remove our own lock
    /// (another node may have declared it stale and replaced it while we were stalled).
    token: String,
    refresher: tokio::task::JoinHandle<()>,
    /// Set by the refresher when it finds the lock is no longer ours.
    lost: Arc<AtomicBool>,
}

impl LockGuard {
    fn new(path: PathBuf, token: String) -> Self {
        let (p, t) = (path.clone(), token.clone());
        let lost = Arc::new(AtomicBool::new(false));
        let lost_flag = lost.clone();
        let refresher = tokio::spawn(async move {
            loop {
                tokio::time::sleep(LOCK_REFRESH).await;
                let (p2, t2) = (p.clone(), t.clone());
                let still_ours = tokio::task::spawn_blocking(move || {
                    if !owns_lock(&p2, &t2) {
                        return false;
                    }
                    let _ = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&p2)
                        .and_then(|f| f.set_modified(SystemTime::now()));
                    true
                })
                .await
                .unwrap_or(false);
                if !still_ours {
                    tracing::warn!("lost lock {}", p.display());
                    lost_flag.store(true, Ordering::Relaxed);
                    return;
                }
            }
        });
        Self {
            path,
            token,
            refresher,
            lost,
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        self.refresher.abort();
        if owns_lock(&self.path, &self.token) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn owns_lock(path: &Path, token: &str) -> bool {
    std::fs::read_to_string(path).is_ok_and(|c| c.trim() == token)
}

fn lock_token() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "{}-{}-{nanos:x}-{}",
        std::env::var("HOSTNAME").unwrap_or_default(),
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// Create the lock file exclusively, writing `token` into it.
async fn try_create_lock(path: &Path, token: &str) -> std::io::Result<bool> {
    match tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
    {
        Ok(mut f) => {
            f.write_all(format!("{token}\n").as_bytes()).await?;
            f.flush().await?;
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

pub(crate) async fn lock_is_stale(path: &Path) -> bool {
    match tokio::fs::metadata(path).await.and_then(|m| m.modified()) {
        Ok(mtime) => SystemTime::now()
            .duration_since(mtime)
            .map(|age| age > LOCK_LEASE)
            .unwrap_or(false),
        Err(_) => false,
    }
}

// ---- reading ------------------------------------------------------------------------------

/// A blob being read: either complete, or still being written (by this or another node).
pub struct BlobReader {
    file: tokio::fs::File,
    blob: PathBuf,
    lock: PathBuf,
    size: Option<u64>,
    complete: bool,
    /// Last "used" bump while streaming, so a long transfer keeps its blob from eviction.
    touched: Option<std::time::Instant>,
    /// Progress of the download being followed, when it runs in this process.
    progress: Option<watch::Receiver<u64>>,
}

impl BlobReader {
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    pub fn is_complete(&self) -> bool {
        self.complete
    }

    /// Wait, without reading it, until the object being followed is verified and published
    /// (woken by the download itself when it runs on this node). Errors if it never is.
    pub async fn wait_complete(mut self) -> std::io::Result<()> {
        if self.complete {
            return Ok(());
        }
        self.wait_published().await
    }

    /// Ok(true) once the blob is published *from the file we are reading*. If a different file
    /// was published (our data failed verification and the download restarted), that's an error:
    /// what we already streamed came from the rejected copy.
    async fn published(&self) -> std::io::Result<bool> {
        let Ok(blob_meta) = tokio::fs::metadata(&self.blob).await else {
            return Ok(false);
        };
        let ours = self.file.metadata().await?;
        if same_file(&ours, &blob_meta) {
            Ok(true)
        } else {
            Err(std::io::Error::other(
                "download restarted after a failed integrity check",
            ))
        }
    }

    /// Wait for the download being followed to make progress: woken by a local writer, or
    /// a short poll when the writer is another node.
    async fn wait_for_progress(&mut self) {
        if let Some(rx) = &mut self.progress {
            // A closed channel means the download ended: stop waiting on it and look now.
            if let Ok(Err(_)) = tokio::time::timeout(LOCAL_WAIT_MAX, rx.changed()).await {
                self.progress = None;
            }
            return;
        }
        tokio::time::sleep(TAIL_POLL).await;
    }

    async fn wait_published(&mut self) -> std::io::Result<()> {
        loop {
            if self.published().await? {
                return Ok(());
            }
            let alive = tokio::fs::try_exists(&self.lock).await.unwrap_or(false)
                && !lock_is_stale(&self.lock).await;
            if !alive && !self.published().await? {
                return Err(std::io::Error::other("download failed"));
            }
            self.wait_for_progress().await;
        }
    }

    /// Stream bytes `[start, end)` (end = None: until the end of the file).
    pub async fn stream(
        mut self,
        start: u64,
        end: Option<u64>,
    ) -> std::io::Result<impl Stream<Item = std::io::Result<Bytes>> + Send + 'static> {
        self.file.seek(SeekFrom::Start(start)).await?;
        let end = end.or(self.size);
        // One buffer per stream, reused once the consumer has dropped the previous chunk, and
        // never zeroed (`read_buf` writes into spare capacity).
        let state = (self, start, end, false, bytes::BytesMut::new());
        Ok(futures_util::stream::unfold(
            state,
            |(mut r, pos, end, done, mut buf)| async move {
                if done || end.is_some_and(|e| pos >= e) {
                    return None;
                }
                let want = end.map_or(READ_CHUNK, |e| READ_CHUNK.min((e - pos) as usize));
                buf.clear();
                buf.reserve(want);
                loop {
                    match r
                        .file
                        .read_buf(&mut bytes::BufMut::limit(&mut buf, want))
                        .await
                    {
                        Ok(0) => {
                            if r.complete {
                                return end.map(|_| (Err(eof_error()), (r, pos, end, true, buf)));
                            }
                            // Writer still running? Published? Gone?
                            match r.published().await {
                                Ok(true) => {
                                    r.complete = true; // drain whatever is left, then stop
                                    continue;
                                }
                                Ok(false) => {}
                                Err(e) => return Some((Err(e), (r, pos, end, true, buf))),
                            }
                            let lock_alive = tokio::fs::try_exists(&r.lock).await.unwrap_or(false)
                                && !lock_is_stale(&r.lock).await;
                            if !lock_alive {
                                // Re-check: the blob may have been published between the two checks.
                                match r.published().await {
                                    Ok(true) => {
                                        r.complete = true;
                                        continue;
                                    }
                                    Ok(false) => {}
                                    Err(e) => return Some((Err(e), (r, pos, end, true, buf))),
                                }
                                let err = std::io::Error::other("upstream download failed");
                                return Some((Err(err), (r, pos, end, true, buf)));
                            }
                            r.wait_for_progress().await;
                        }
                        Ok(n) => {
                            // Hold back the very last bytes of the file until the downloader has
                            // verified the checksum and published the blob, so a client never
                            // receives a complete-looking but corrupt file.
                            if !r.complete && r.size.is_some_and(|s| pos + n as u64 >= s) {
                                if let Err(e) = r.wait_published().await {
                                    return Some((Err(e), (r, pos, end, true, buf)));
                                }
                                r.complete = true;
                            }
                            // A transfer outlasting eviction's grace period keeps its blob.
                            if r.complete {
                                let now = std::time::Instant::now();
                                match r.touched {
                                    // Opening the blob already counted as a use.
                                    None => r.touched = Some(now),
                                    Some(t) if now - t > TOUCH_INTERVAL => {
                                        r.touched = Some(now);
                                        if let Ok(mtime) = tokio::fs::metadata(&r.blob)
                                            .await
                                            .and_then(|m| m.modified())
                                        {
                                            touch_if_old(&r.blob, mtime).await;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            let chunk = buf.split().freeze();
                            return Some((Ok(chunk), (r, pos + n as u64, end, false, buf)));
                        }
                        Err(e) => return Some((Err(e), (r, pos, end, true, buf))),
                    }
                }
            },
        ))
    }
}

#[cfg(unix)]
fn same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.len() == b.len()
}

fn eof_error() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "blob shorter than expected",
    )
}

/// Delete cached API responses older than `max_age`, then the oldest ones until the
/// directory holds at most `max_bytes`. Returns how many were removed.
fn prune_api_dir(dir: &Path, max_bytes: u64, max_age: Duration) -> usize {
    let now = SystemTime::now();
    let mut entries: Vec<(SystemTime, u64, PathBuf)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let m = e.metadata().ok()?;
            m.is_file()
                .then(|| (m.modified().unwrap_or(now), m.len(), e.path()))
        })
        .collect();
    entries.sort_by_key(|(t, _, _)| *t);
    let mut total: u64 = entries.iter().map(|(_, len, _)| len).sum();
    let mut removed = 0;
    for (mtime, len, path) in entries {
        let too_old = now.duration_since(mtime).unwrap_or_default() > max_age;
        // Temp files of a write in progress are young; they only go once old.
        let is_tmp = path.to_string_lossy().contains(".tmp.");
        if !too_old && (total <= max_bytes || is_tmp) {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(len);
            removed += 1;
        }
    }
    removed
}

// ---- catalog ------------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Serialize)]
pub struct CachedRepo {
    pub repo_type: String,
    pub repo: String,
    /// Branch/tag -> commit, as last resolved.
    pub refs: std::collections::BTreeMap<String, String>,
    pub revisions: Vec<CachedRevision>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CachedRevision {
    pub commit: String,
    /// Files requested at least once for this commit.
    pub files_known: u64,
    /// Of those, files fully downloaded and verified.
    pub files_cached: u64,
    pub bytes_cached: u64,
}

pub fn parse_repo_dir(name: &str) -> Option<(RepoType, String)> {
    let (plural, rest) = name.split_once("--")?;
    let repo_type = match plural {
        "models" => RepoType::Model,
        "datasets" => RepoType::Dataset,
        "spaces" => RepoType::Space,
        _ => return None,
    };
    Some((repo_type, rest.replace("--", "/")))
}

fn scan_catalog(root: &Path, mode: crate::config::ProjectStorage) -> Vec<CachedRepo> {
    let stores = crate::stores::readable_store_dirs(root, mode);
    let mut repos: std::collections::BTreeMap<String, CachedRepo> = Default::default();
    // Make sure `repos` has an entry for this metadata directory; false if the name is foreign.
    let ensure = |repos: &mut std::collections::BTreeMap<String, CachedRepo>, dir: &str| -> bool {
        let Some((t, repo)) = parse_repo_dir(dir) else {
            return false;
        };
        repos.entry(dir.to_string()).or_insert_with(|| CachedRepo {
            repo_type: t.plural().trim_end_matches('s').to_string(),
            repo,
            ..Default::default()
        });
        true
    };
    let dirs = |p: PathBuf| {
        std::fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
            .map(|e| (e.file_name().to_string_lossy().to_string(), e.path()))
            .collect::<Vec<_>>()
    };

    for (name, path) in dirs(root.join("meta/refs")) {
        if !ensure(&mut repos, &name) {
            continue;
        }
        let refs: Vec<(String, String)> = std::fs::read_dir(&path)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let rev = e.file_name().to_string_lossy().to_string();
                if rev.contains(".tmp.") {
                    return None;
                }
                let rev = percent_encoding::percent_decode_str(&rev)
                    .decode_utf8_lossy()
                    .into_owned();
                let commit = std::fs::read_to_string(e.path()).ok()?.trim().to_string();
                Some((rev, commit))
            })
            .collect();
        if let Some(r) = repos.get_mut(&name) {
            r.refs.extend(refs);
        }
    }
    for (name, path) in dirs(root.join("meta/files")) {
        if !ensure(&mut repos, &name) {
            continue;
        }
        let mut revisions = Vec::new();
        for (commit, cpath) in dirs(path) {
            let mut rev = CachedRevision {
                commit,
                ..Default::default()
            };
            // Shared metadata, plus per-token copies in `scoped/<scope>/`, each file once.
            let mut files: std::collections::BTreeMap<std::ffi::OsString, PathBuf> =
                Default::default();
            for (_, scope_dir) in dirs(cpath.join("scoped")) {
                for e in std::fs::read_dir(scope_dir).into_iter().flatten().flatten() {
                    files.insert(e.file_name(), e.path());
                }
            }
            for e in std::fs::read_dir(&cpath).into_iter().flatten().flatten() {
                files.insert(e.file_name(), e.path());
            }
            for path in files.into_values() {
                let Ok(data) = std::fs::read(path) else {
                    continue;
                };
                let Ok(meta) = serde_json::from_slice::<FileMeta>(&data) else {
                    continue;
                };
                rev.files_known += 1;
                let name = blob_name(&meta.etag);
                let blob = std::iter::once(root.join("blobs").join(&name))
                    .chain(stores.iter().map(|(_, d)| d.join("blobs").join(&name)))
                    .find(|p| p.is_file());
                if let Some(m) = blob.and_then(|b| std::fs::metadata(b).ok()) {
                    rev.files_cached += 1;
                    rev.bytes_cached += m.len();
                }
            }
            revisions.push(rev);
        }
        if let Some(r) = repos.get_mut(&name) {
            r.revisions = revisions;
        }
    }
    repos.into_values().collect()
}

// ---- hashing ------------------------------------------------------------------------------

/// Normalize an ETag header value: drop `W/` and quotes.
pub fn normalize_etag(raw: &str) -> String {
    raw.trim()
        .trim_start_matches("W/")
        .trim_matches('"')
        .to_string()
}

fn is_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn blob_name(etag: &str) -> String {
    if is_hex(etag, 64) || is_hex(etag, 40) {
        etag.to_string()
    } else {
        format!("x{}", sha256_hex(etag.as_bytes()))
    }
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(data))
}

/// The Hub's etag hash: sha256 of the content for LFS/XET files (64 hex chars), git blob
/// sha1 (`"blob {len}\0"` + content) for regular files (40 hex chars).
enum Hasher {
    Sha256(sha2::Sha256),
    Sha1(sha1::Sha1),
}

impl Hasher {
    /// `None` if `etag` is neither kind, or for a git sha1 whose length isn't known up front.
    fn for_etag(etag: &str, size: Option<u64>) -> Option<Self> {
        if is_hex(etag, 64) {
            Some(Self::Sha256(sha2::Sha256::new()))
        } else if is_hex(etag, 40) {
            let mut h = sha1::Sha1::new();
            h.update(format!("blob {}\0", size?).as_bytes());
            Some(Self::Sha1(h))
        } else {
            None
        }
    }

    fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(h) => h.update(data),
            Self::Sha1(h) => h.update(data),
        }
    }

    /// Feed the first `len` bytes of `path`.
    async fn update_from_file(&mut self, path: &Path, len: u64) -> std::io::Result<()> {
        let mut file = tokio::fs::File::open(path).await?.take(len);
        let mut buf = vec![0u8; 1 << 20];
        let mut read = 0;
        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            self.update(&buf[..n]);
            read += n as u64;
        }
        if read != len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "part file shorter than expected",
            ));
        }
        Ok(())
    }

    fn finish(self) -> String {
        match self {
            Self::Sha256(h) => hex::encode(h.finalize()),
            Self::Sha1(h) => hex::encode(h.finalize()),
        }
    }
}

/// Hash a whole file the way the Hub computes its etag. `None` if the etag is neither kind.
async fn hash_file(path: &Path, etag: &str, size: Option<u64>) -> std::io::Result<Option<String>> {
    let len = match size {
        Some(s) => s,
        None => tokio::fs::metadata(path).await?.len(),
    };
    let Some(mut h) = Hasher::for_etag(etag, Some(len)) else {
        return Ok(None);
    };
    h.update_from_file(path, len).await?;
    Ok(Some(h.finish()))
}

/// Complete blobs as (count, bytes), and downloads in progress; see `Store::blob_stats_split`.
#[derive(Debug, Default, Clone, Copy)]
pub struct BlobStats {
    pub shared: (u64, u64),
    pub stores: (u64, u64),
    pub partial: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etag_normalization_and_names() {
        assert_eq!(normalize_etag("W/\"abc\""), "abc");
        let sha = "a".repeat(64);
        assert_eq!(blob_name(&sha), sha);
        assert!(blob_name("../../etc").starts_with('x'));
    }

    #[tokio::test]
    async fn git_sha1_matches_git() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, b"hello\n").unwrap();
        // `echo hello | git hash-object --stdin`
        let etag = "ce013625030ba8dba906f756967f9e9ca394464a";
        assert_eq!(
            hash_file(&p, etag, None).await.unwrap().as_deref(),
            Some(etag)
        );
    }

    #[tokio::test]
    async fn streamed_hash_with_resumed_prefix_matches_whole_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&p, &data[..1_234_567]).unwrap();
        for etag in ["a".repeat(64), "b".repeat(40)] {
            let size = Some(data.len() as u64);
            let mut h = Hasher::for_etag(&etag, size).unwrap();
            h.update_from_file(&p, 1_234_567).await.unwrap();
            h.update(&data[1_234_567..]);
            let mut whole = Hasher::for_etag(&etag, size).unwrap();
            whole.update(&data);
            assert_eq!(h.finish(), whole.finish());
        }
        // A prefix longer than the file is an error, not a silently wrong hash.
        let mut h = Hasher::for_etag(&"a".repeat(64), None).unwrap();
        assert!(h.update_from_file(&p, 2_000_000).await.is_err());
        // git sha1 needs the length up front.
        assert!(Hasher::for_etag(&"b".repeat(40), None).is_none());
    }

    #[tokio::test]
    async fn unfinished_downloads_count_as_written() {
        // Eviction's estimate must grow with `.part` files, not only with published blobs.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let meta = FileMeta {
            commit: "0".repeat(40),
            etag: "e".repeat(64),
            size: Some(10 << 20),
            file: "big.bin".into(),
            scope: None,
            xet_hash: None,
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let reader = store
            .open_blob(&meta, move |mut dl| async move {
                let chunk = Bytes::from(vec![0u8; 3 << 20]);
                let body = futures_util::stream::iter([Ok::<_, String>(chunk)]);
                // Ends early: resumable, nothing published.
                let _ = tx.send(dl.write_from(0, body).await);
            })
            .await
            .unwrap();
        assert_eq!(rx.await.unwrap(), Ok(false));
        assert!(!reader.is_complete());
        assert_eq!(store.written_bytes(), 3 << 20);
    }

    #[tokio::test]
    async fn lock_guard_only_removes_its_own_lock() {
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join("x.lock");
        let token = lock_token();
        assert!(try_create_lock(&lock, &token).await.unwrap());
        assert!(!try_create_lock(&lock, "other").await.unwrap());
        let guard = LockGuard::new(lock.clone(), token);
        // Another node declared it stale and took over.
        std::fs::write(&lock, "someone-else\n").unwrap();
        drop(guard);
        assert_eq!(std::fs::read_to_string(&lock).unwrap(), "someone-else\n");
        // Our own lock is removed on drop.
        std::fs::remove_file(&lock).unwrap();
        let token = lock_token();
        assert!(try_create_lock(&lock, &token).await.unwrap());
        drop(LockGuard::new(lock.clone(), token));
        assert!(!lock.exists());
    }

    #[tokio::test]
    async fn leases_take_over_only_stale_locks() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let lock = dir.path().join("p/sync.lock");
        let held = store.try_lease(&lock).await.unwrap().unwrap();
        assert!(store.try_lease(&lock).await.unwrap().is_none());
        assert!(store.lease_alive(&lock).await);
        drop(held);
        assert!(!lock.exists());
        // A lock left by a dead node is taken over once its lease expired.
        std::fs::write(&lock, "dead\n").unwrap();
        let old = SystemTime::now() - Duration::from_secs(120);
        std::fs::File::open(&lock)
            .unwrap()
            .set_modified(old)
            .unwrap();
        let taken = store.try_lease(&lock).await.unwrap();
        assert!(taken.is_some());
        assert_ne!(std::fs::read_to_string(&lock).unwrap(), "dead\n");
        // Nothing but the lock is left behind.
        let names: Vec<_> = std::fs::read_dir(dir.path().join("p")).unwrap().collect();
        assert_eq!(names.len(), 1);
    }

    #[test]
    fn api_cache_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - Duration::from_secs(3600);
        for i in 0..10u64 {
            let p = dir.path().join(format!("{i:064}"));
            std::fs::write(&p, vec![0u8; 100]).unwrap();
            let t = old + Duration::from_secs(i);
            std::fs::File::open(&p).unwrap().set_modified(t).unwrap();
        }
        // Over 500 bytes: the 5 oldest go.
        assert_eq!(
            prune_api_dir(dir.path(), 500, Duration::from_secs(86400)),
            5
        );
        assert!(!dir.path().join(format!("{:064}", 4)).exists());
        assert!(dir.path().join(format!("{:064}", 5)).exists());
        // Everything older than the max age goes, whatever the size.
        assert_eq!(
            prune_api_dir(dir.path(), u64::MAX, Duration::from_secs(60)),
            5
        );
    }

    #[tokio::test]
    async fn meta_and_refs_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let rp = crate::hub::parse_resolve("/org/name/resolve/main/a/b.bin").unwrap();
        let commit = "0123456789abcdef0123456789abcdef01234567";
        assert!(store.read_ref(&rp, None).await.is_none());
        store.write_ref(&rp, commit, None).await;
        assert_eq!(store.read_ref(&rp, None).await.as_deref(), Some(commit));
        // A token's own ref is separate from the shared one.
        let newer = "1123456789abcdef0123456789abcdef01234567";
        let scope = "d".repeat(64);
        store.write_ref(&rp, newer, Some(&scope)).await;
        assert_eq!(
            store.read_ref(&rp, Some(&scope)).await.as_deref(),
            Some(newer)
        );
        assert_eq!(store.read_ref(&rp, None).await.as_deref(), Some(commit));
        assert!(store.read_ref(&rp, Some("../x")).await.is_none());
        let meta = FileMeta {
            commit: commit.into(),
            etag: "e".repeat(64),
            size: Some(3),
            file: rp.file.clone(),
            scope: None,
            xet_hash: None,
        };
        store.write_meta(&rp, &meta).await;
        assert_eq!(store.read_meta(&rp, commit).await, Some(meta.clone()));
        // Scoped copies are per token and invisible to other callers.
        let alice = "a".repeat(64);
        let bob = "b".repeat(64);
        let other = crate::hub::parse_resolve("/org/name/resolve/main/private.bin").unwrap();
        for scope in [&alice, &bob] {
            let m = FileMeta {
                file: other.file.clone(),
                scope: Some(scope.clone()),
                xet_hash: None,
                ..meta.clone()
            };
            store.write_meta(&other, &m).await;
        }
        assert!(store.read_meta(&other, commit).await.is_none());
        assert!(store.read_meta_for(&other, commit, None).await.is_none());
        for scope in [&alice, &bob] {
            let got = store.read_meta_for(&other, commit, Some(scope)).await;
            assert_eq!(got.unwrap().scope.as_deref(), Some(scope.as_str()));
        }
        assert!(store
            .read_meta_for(&other, commit, Some(&"c".repeat(64)))
            .await
            .is_none());
        // The shared copy is visible to everyone.
        assert!(store
            .read_meta_for(&rp, commit, Some(&alice))
            .await
            .is_some());
        // The catalog counts each file once, shared or scoped.
        let catalog = store.catalog().await;
        let repo = catalog.iter().find(|r| r.repo == "org/name").unwrap();
        assert_eq!(repo.revisions.len(), 1);
        assert_eq!(repo.revisions[0].files_known, 2);
        // Legacy entries with an unverifiable etag are ignored.
        let legacy = crate::hub::parse_resolve("/org/name/resolve/main/legacy.bin").unwrap();
        store
            .write_meta(
                &legacy,
                &FileMeta {
                    etag: "not-a-hash".into(),
                    file: legacy.file.clone(),
                    ..meta.clone()
                },
            )
            .await;
        assert!(store.read_meta(&legacy, commit).await.is_none());
        // Non-commit ids are never used as paths.
        assert!(store.read_meta(&rp, "../x").await.is_none());
    }
}
