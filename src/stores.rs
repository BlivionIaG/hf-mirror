//! Project stores: a replication project's pinned files in a directory of its own,
//! `cache_dir/stores/<project>/blobs/<etag>`, instead of the shared `blobs/`.
//!
//! Chosen by `project_storage`:
//! - `shared` (default): no stores, every file lives in `blobs/`.
//! - `directories`: the mirror creates `stores/<project>/` itself. Works on any filesystem
//!   (local disk, NFS, an iSCSI LUN). Files are hard-linked in and out of `blobs/`, so moving
//!   them costs nothing.
//! - `datasets`: `stores/<project>/` is only used once it is a separate mount, normally a ZFS
//!   dataset that `hf-mirror zfs sync` created on the host with the project's quota. The
//!   mirror never creates it and never runs `zfs`: it stays unprivileged. Until the dataset
//!   shows up, the project's files simply stay in the shared cache.
//!
//! After every sync (and every few minutes, to catch up after a crash or a new dataset) the
//! node holding the project's sync lease *settles* its store: files the project no longer
//! pins go back to the shared cache (or are dropped if a copy is there already), then every
//! pinned file is linked or copied in and its shared copy removed. So a store holds exactly
//! the project's pinned files, and a snapshot of it is a complete copy of the project.
//! A file pinned by two projects is in both stores (hard-linked when they share a filesystem).
//!
//! Stores are never written by downloads: files are always downloaded into `blobs/`, verified
//! there, then moved. Readers look in `blobs/` first, then in the stores. Eviction only scans
//! `blobs/`, so `max_cache_size` no longer counts files that moved into a store.
//! A project that is deleted leaves an orphan store: its files go back to the shared cache
//! (where eviction can drop them), then an orphan directory is removed (a dataset is left for
//! the host admin, `hf-mirror zfs sync` lists it).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde_json::{json, Value};
use tracing::{info, warn};

use crate::config::ProjectStorage;
use crate::server::SharedState;
use crate::store::{blob_name, sibling, temp_path, LeaseWatch};

/// Directory of the project stores, under `cache_dir`.
pub const DIR: &str = "stores";

/// `(project, directory)` for every directory in `cache_dir/stores/` named like a project.
/// Symlinks are ignored.
pub fn store_dirs(root: &Path) -> Vec<(String, PathBuf)> {
    let mut out: Vec<(String, PathBuf)> = std::fs::read_dir(root.join(DIR))
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            crate::projects::valid_name(&name).then(|| (name, e.path()))
        })
        .collect();
    out.sort();
    out
}

/// The stores readers may use: with `datasets`, only those that are separate mounts (files in
/// an unmounted dataset's mountpoint are outside its quota and snapshots, so they don't count).
pub fn readable_store_dirs(root: &Path, mode: ProjectStorage) -> Vec<(String, PathBuf)> {
    let mut dirs = store_dirs(root);
    if mode == ProjectStorage::Datasets {
        dirs.retain(|(_, d)| is_separate_mount(d));
    }
    dirs
}

/// Whether `dir` is the root of a filesystem other than its parent's (a mounted dataset, an
/// NFS export of one, any mount). Same-filesystem bind mounts don't count.
#[cfg(unix)]
pub fn is_separate_mount(dir: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Some(parent) = dir.parent() else {
        return false;
    };
    match (std::fs::symlink_metadata(dir), std::fs::metadata(parent)) {
        (Ok(m), Ok(p)) => m.is_dir() && m.dev() != p.dev(),
        _ => false,
    }
}

#[cfg(not(unix))]
pub fn is_separate_mount(_dir: &Path) -> bool {
    false
}

fn store_dir(state: &SharedState, project: &str) -> PathBuf {
    state.store.root().join(DIR).join(project)
}

/// The project's store, ready to receive files, or why it can't be used (then its files stay
/// in the shared cache).
async fn target(state: &SharedState, project: &str) -> Result<PathBuf, String> {
    let dir = store_dir(state, project);
    match state.config.project_storage {
        ProjectStorage::Shared => return Err("project_storage is \"shared\"".into()),
        ProjectStorage::Directories => {}
        ProjectStorage::Datasets => {
            let d = dir.clone();
            let mounted = tokio::task::spawn_blocking(move || is_separate_mount(&d))
                .await
                .unwrap_or(false);
            if !mounted {
                return Err(format!(
                    "{} is not a dataset of its own yet: run `hf-mirror zfs sync` on the host \
                     (files stay in the shared cache until then)",
                    dir.display()
                ));
            }
        }
    }
    tokio::fs::create_dir_all(dir.join("blobs"))
        .await
        .map_err(|e| format!("cannot create {}: {e}", dir.join("blobs").display()))?;
    Ok(dir)
}

/// Complete blobs in a store's `blobs/`: (file name, path).
fn list_blobs(dir: &Path) -> Vec<(String, PathBuf)> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            (!name.contains('.')).then(|| (name, e.path()))
        })
        .collect()
}

fn exists(p: &Path) -> bool {
    std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file())
}

/// Put a copy of `src` at `dst`: a hard link when both are on one filesystem, else a full
/// copy (`copy_file_range`, which ZFS 2.2+ may turn into block cloning within one pool),
/// written to a temp name, synced and renamed, so `dst` is never seen half written.
fn link_or_copy(src: &Path, dst: &Path) -> std::io::Result<()> {
    match std::fs::hard_link(src, dst) {
        Ok(()) => return Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
        Err(_) => {} // other filesystem (EXDEV), or links not supported: copy
    }
    let tmp = temp_path(dst);
    let result = (|| {
        let expected = std::fs::metadata(src)?.len();
        let copied = std::fs::copy(src, &tmp)?;
        if copied != expected {
            return Err(std::io::Error::other(format!(
                "copied {copied} of {expected} bytes"
            )));
        }
        std::fs::File::open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, dst)?;
        if let Some(parent) = dst.parent() {
            if let Ok(d) = std::fs::File::open(parent) {
                let _ = d.sync_all();
            }
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

async fn link_or_copy_async(src: PathBuf, dst: PathBuf) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || link_or_copy(&src, &dst))
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
}

/// Whether an error means the store is full (quota or disk): no point trying more files.
fn is_full(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
    ) || matches!(e.raw_os_error(), Some(libc::ENOSPC) | Some(libc::EDQUOT))
}

/// Remove `path` under its lock (the lock readers and eviction take), if free right now.
async fn remove_locked(state: &SharedState, path: &Path) -> bool {
    match state.store.try_lease(&sibling(path, ".lock")).await {
        Ok(Some(_lease)) => tokio::fs::remove_file(path).await.is_ok(),
        _ => false,
    }
}

/// What a settle pass did.
#[derive(Debug, Default, Clone)]
pub struct Settled {
    /// Files linked or copied into the store.
    pub placed: u64,
    /// Pinned files that were already there.
    pub present: u64,
    /// Files the project stopped pinning, released from the store.
    pub released: u64,
    /// Pinned files left in the shared cache for now (busy, or the store is full).
    pub deferred: u64,
    /// The store filled up (its quota, or the disk).
    pub full: Option<String>,
}

impl Settled {
    pub fn summary(&self, dir: &Path) -> String {
        let mut s = format!(
            "store {}: {} files placed, {} already there, {} released",
            dir.display(),
            self.placed,
            self.present,
            self.released
        );
        if self.deferred > 0 {
            s.push_str(&format!(
                ", {} left in the shared cache for now",
                self.deferred
            ));
        }
        if let Some(full) = &self.full {
            s.push_str(&format!(" ({full})"));
        }
        s
    }
}

/// Make the project's store hold exactly `pinned` (etag -> size). The caller holds the
/// project's sync lease (`lease`); the pass stops if it is lost.
pub async fn settle(
    state: &SharedState,
    project: &str,
    pinned: &HashMap<String, Option<u64>>,
    lease: &LeaseWatch,
) -> Result<(PathBuf, Settled), String> {
    let dir = target(state, project).await?;
    let blobs = dir.join("blobs");
    let wanted: HashMap<String, &String> = pinned.keys().map(|e| (blob_name(e), e)).collect();
    let mut out = Settled::default();
    let lost = || "lost the project's sync lock to another node".to_string();

    // Leftover temp files of an interrupted copy: only a settle (under this lease) writes them.
    let b = blobs.clone();
    let _ = tokio::task::spawn_blocking(move || {
        for e in std::fs::read_dir(&b).into_iter().flatten().flatten() {
            if e.file_name().to_string_lossy().contains(".tmp.") {
                let _ = std::fs::remove_file(e.path());
            }
        }
    })
    .await;

    // 1. Release what the project no longer pins first: it frees quota for the new files.
    let b = blobs.clone();
    let present = tokio::task::spawn_blocking(move || list_blobs(&b))
        .await
        .unwrap_or_default();
    for (name, path) in &present {
        if wanted.contains_key(name) {
            continue;
        }
        if !lease.held().await {
            return Err(lost());
        }
        match release(state, project, name, path).await {
            Ok(true) => out.released += 1,
            Ok(false) => {}
            Err(e) => warn!(
                "project '{project}': cannot release {}: {e}",
                path.display()
            ),
        }
    }

    // 2. Bring every pinned file in.
    let mut names: Vec<_> = wanted.iter().collect();
    names.sort();
    for (name, etag) in names {
        if !lease.held().await {
            return Err(lost());
        }
        if out.full.is_some() {
            out.deferred += 1;
            continue;
        }
        match place(state, project, etag, &blobs.join(name)).await {
            Ok(Placement::Present) => out.present += 1,
            Ok(Placement::Copied) => out.placed += 1,
            Ok(Placement::Missing) => {} // not cached (yet): nothing to place
            Err(e) if is_full(&e) => {
                warn!("project '{project}': store full: {e}");
                out.full = Some(format!("store full: {e}"));
                out.deferred += 1;
            }
            Err(e) => {
                warn!("project '{project}': cannot place {etag} in its store: {e}");
                out.deferred += 1;
            }
        }
    }
    Ok((dir, out))
}

enum Placement {
    Present,
    Copied,
    Missing,
}

/// Bring one pinned blob into the store at `dst`, from the shared cache (then removed there)
/// or from another project's store (then kept there).
async fn place(
    state: &SharedState,
    project: &str,
    etag: &str,
    dst: &Path,
) -> std::io::Result<Placement> {
    let shared = state.store.blob_path(etag);
    if exists(dst) {
        // A shared copy left by an interrupted move, or downloaded again meanwhile.
        if exists(&shared) {
            remove_locked(state, &shared).await;
        }
        return Ok(Placement::Present);
    }
    if exists(&shared) {
        // The shared blob is pinned (eviction leaves it alone) and complete blobs are never
        // rewritten, so it can be copied without holding its lock for minutes, which would
        // stall readers. Only the removal takes the lock. A reader that saw the shared path
        // just before it went away downloads the file again; the next settle drops that copy.
        link_or_copy_async(shared.clone(), dst.to_path_buf()).await?;
        remove_locked(state, &shared).await;
        return Ok(Placement::Copied);
    }
    let root = state.store.root().to_path_buf();
    let name = blob_name(etag);
    let mode = state.config.project_storage;
    let other = tokio::task::spawn_blocking(move || {
        readable_store_dirs(&root, mode)
            .into_iter()
            .map(|(_, d)| d.join("blobs").join(&name))
            .find(|p| exists(p))
    })
    .await
    .ok()
    .flatten();
    match other {
        Some(src) if src != dst => {
            info!("project '{project}': copying {etag} from {}", src.display());
            link_or_copy_async(src, dst.to_path_buf()).await?;
            Ok(Placement::Copied)
        }
        _ => Ok(Placement::Missing),
    }
}

/// Take a blob out of a store: dropped if the shared cache or another store has it, else
/// moved back to the shared cache, where it is an ordinary (evictable) cached file.
/// False if its lock was busy (a reader recording a hit): tried again next time.
async fn release(
    state: &SharedState,
    project: &str,
    name: &str,
    path: &Path,
) -> std::io::Result<bool> {
    let Some(_lease) = state.store.try_lease(&sibling(path, ".lock")).await? else {
        return Ok(false);
    };
    let root = state.store.root().to_path_buf();
    let shared = root.join("blobs").join(name);
    // The shared blob's lock serializes releases of one file across projects (and nodes):
    // two stores releasing their copies at once could each see the other's and drop both.
    let Some(_shared_lease) = state.store.try_lease(&sibling(&shared, ".lock")).await? else {
        return Ok(false);
    };
    let (n, p, own) = (name.to_string(), project.to_string(), path.to_path_buf());
    let mode = state.config.project_storage;
    let elsewhere = tokio::task::spawn_blocking(move || {
        exists(&root.join("blobs").join(&n))
            || readable_store_dirs(&root, mode)
                .into_iter()
                .filter(|(other, _)| *other != p)
                .any(|(_, d)| {
                    let candidate = d.join("blobs").join(&n);
                    candidate != own && exists(&candidate)
                })
    })
    .await
    .unwrap_or(false);
    if !elsewhere {
        link_or_copy_async(path.to_path_buf(), shared.clone()).await?;
        // Recently used as far as eviction is concerned: it was pinned until now.
        let s = shared.clone();
        let _ = tokio::task::spawn_blocking(move || {
            std::fs::File::open(&s).and_then(|f| f.set_modified(SystemTime::now()))
        })
        .await;
    }
    tokio::fs::remove_file(path).await?;
    Ok(true)
}

/// Empty the stores of projects that no longer exist (`known` = current project names).
/// Directory stores are removed once empty; datasets are left for the host admin.
pub async fn evacuate_orphans(state: &SharedState, known: &HashSet<String>) {
    let root = state.store.root().to_path_buf();
    let dirs = tokio::task::spawn_blocking(move || store_dirs(&root))
        .await
        .unwrap_or_default();
    for (name, dir) in dirs {
        if known.contains(&name) {
            continue;
        }
        let d = dir.clone();
        let mounted = tokio::task::spawn_blocking(move || is_separate_mount(&d))
            .await
            .unwrap_or(false);
        if state.config.project_storage == ProjectStorage::Datasets && !mounted {
            continue; // the empty mountpoint of a dataset that isn't mounted
        }
        let b = dir.join("blobs");
        let blobs = tokio::task::spawn_blocking(move || list_blobs(&b))
            .await
            .unwrap_or_default();
        if blobs.is_empty() && mounted {
            continue;
        }
        // The project's own sync lease: a project re-created under the same name can't sync
        // (and settle this store) while it is emptied, and is seen by the re-check below.
        let project_dir = state.store.root().join("projects").join(&name);
        let Ok(Some(lease)) = state.store.try_lease(&project_dir.join("sync.lock")).await else {
            continue;
        };
        if state.projects.get(&name).await.is_some() {
            continue; // re-created meanwhile: its own settle takes care of the store
        }
        let mut moved = 0;
        for (blob, path) in &blobs {
            if !lease.held().await {
                break;
            }
            match release(state, &name, blob, path).await {
                Ok(true) => moved += 1,
                Ok(false) => {}
                Err(e) => warn!("orphan store {}: {e}", dir.display()),
            }
        }
        if moved > 0 {
            info!(
                "store of deleted project '{name}': {moved} files moved back to the shared cache"
            );
        }
        if !mounted && moved == blobs.len() {
            let _ = tokio::fs::remove_dir(dir.join("blobs")).await;
            let _ = tokio::fs::remove_dir(&dir).await;
        }
        drop(lease);
        // Only if empty: the lease's directory, unless the project was re-created meanwhile.
        let _ = tokio::fs::remove_dir(&project_dir).await;
    }
}

/// How often stores are settled outside of syncs (crash recovery, new datasets, orphans).
pub const MAINTAIN_INTERVAL: Duration = Duration::from_secs(300);

/// Store state for a project's view and `disk_usage`.
pub async fn info(state: &SharedState, project: &str) -> Value {
    let mode = state.config.project_storage;
    if mode == ProjectStorage::Shared {
        return json!({ "mode": mode.name() });
    }
    let dir = store_dir(state, project);
    let d = dir.clone();
    let (separate, files, bytes, space) = tokio::task::spawn_blocking(move || {
        let blobs = list_blobs(&d.join("blobs"));
        let bytes: u64 = blobs
            .iter()
            .filter_map(|(_, p)| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum();
        let separate = is_separate_mount(&d);
        let space = separate
            .then(|| crate::usage::filesystem_space(&d))
            .flatten();
        (separate, blobs.len(), bytes, space)
    })
    .await
    .unwrap_or_default();
    let ready = match mode {
        ProjectStorage::Datasets => separate,
        _ => true,
    };
    json!({
        "mode": mode.name(),
        "path": dir,
        "ready": ready,
        "separate_filesystem": separate,
        "files": files,
        "bytes": bytes,
        // On a separate filesystem: its size and free space. For a ZFS dataset with a quota
        // or refquota, the quota is the size.
        "filesystem_total_bytes": space.map(|(t, _)| t),
        "filesystem_free_bytes": space.map(|(_, f)| f),
    })
}
