//! Disk usage: free space, cache size against its limit, and how much each repo takes.
//!
//! Everything is computed from disk on request (`GET /_mirror/usage`, MCP `disk_usage`):
//! a scan of `blobs/` for sizes and last-used times, and of `meta/files/` to know which
//! repo each blob belongs to. A file shared by several repos (or revisions) is stored once
//! and counted once per repo; `cache.blob_bytes` is the real total. The XET chunk cache
//! (`cache.xet_bytes`) is shared by every repo, so it is not split per repo. Files moved into
//! project stores (`stores.rs`) count for their repos but not in `cache`, which is what
//! `max_cache_size` limits.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::admin::OpResult;
use crate::server::SharedState;
use crate::store::{parse_repo_dir, FileMeta};

/// (total, available to this process) bytes of the filesystem holding `path`.
#[cfg(unix)]
pub fn filesystem_space(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated string and `st` a valid out-pointer.
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let frsize = st.f_frsize as u64;
    Some((
        (st.f_blocks as u64).saturating_mul(frsize),
        (st.f_bavail as u64).saturating_mul(frsize),
    ))
}

#[cfg(not(unix))]
pub fn filesystem_space(_path: &Path) -> Option<(u64, u64)> {
    None
}

struct Blob {
    size: u64,
    mtime: u64,
}

#[derive(Default)]
struct RepoUsage {
    repo_type: String,
    repo: String,
    blobs: HashSet<String>,
    /// "commit/path" of each cached file: two identical files share one blob.
    paths: HashSet<String>,
    revisions: usize,
}

struct Scan {
    /// The shared cache (`blobs/`): what `max_cache_size` and eviction apply to.
    blobs: HashMap<String, Blob>,
    /// Files in project stores (`stores/<project>/blobs/`), each counted once.
    stored: HashMap<String, Blob>,
    /// Bytes each file really takes in the stores: one copy per store on separate datasets,
    /// counted once when stores hard-link the same inode (`directories`).
    stored_bytes: HashMap<String, u64>,
    partial_bytes: u64,
    /// "type:repo" (lowercase) -> usage
    repos: BTreeMap<String, RepoUsage>,
}

fn secs(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// (device, inode) of a file, to count hard links once.
#[cfg(unix)]
fn inode(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn inode(_path: &Path) -> Option<(u64, u64)> {
    None
}

/// Complete blobs in `dir`, and the bytes of its `.part` files.
fn scan_blobs(dir: &Path) -> (HashMap<String, Blob>, u64) {
    let mut blobs = HashMap::new();
    let mut partial_bytes = 0;
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let Ok(m) = e.metadata() else { continue };
        if name.ends_with(".part") {
            partial_bytes += m.len();
        } else if !name.contains('.') && m.is_file() {
            let mtime = m.modified().map(secs).unwrap_or(0);
            blobs.insert(
                name,
                Blob {
                    size: m.len(),
                    mtime,
                },
            );
        }
    }
    (blobs, partial_bytes)
}

fn scan(root: &Path, mode: crate::config::ProjectStorage) -> Scan {
    let (blobs, partial_bytes) = scan_blobs(&root.join("blobs"));
    let mut stored = HashMap::new();
    let mut stored_bytes: HashMap<String, u64> = HashMap::new();
    let mut inodes = HashSet::new();
    for (_, dir) in crate::stores::readable_store_dirs(root, mode) {
        for (name, b) in scan_blobs(&dir.join("blobs")).0 {
            if inodes.insert(inode(&dir.join("blobs").join(&name))) {
                *stored_bytes.entry(name.clone()).or_insert(0) += b.size;
            }
            stored.entry(name).or_insert(b);
        }
    }

    let dirs = |p: &Path| {
        std::fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .map(|e| (e.file_name().to_string_lossy().to_string(), e.path()))
            .collect::<Vec<_>>()
    };
    let mut repos = BTreeMap::new();
    for (name, path) in dirs(&root.join("meta/files")) {
        let Some((t, repo)) = parse_repo_dir(&name) else {
            continue;
        };
        let t = t.plural().trim_end_matches('s').to_string();
        let mut etags = HashSet::new();
        let mut paths = HashSet::new();
        let commits = dirs(&path);
        for (_, cpath) in &commits {
            let mut files: Vec<std::path::PathBuf> = Vec::new();
            for (_, scope) in dirs(&cpath.join("scoped")) {
                files.extend(
                    std::fs::read_dir(scope)
                        .into_iter()
                        .flatten()
                        .flatten()
                        .map(|e| e.path()),
                );
            }
            files.extend(
                std::fs::read_dir(cpath)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|e| e.path()),
            );
            for f in files {
                let Ok(data) = std::fs::read(&f) else {
                    continue;
                };
                if let Ok(meta) = serde_json::from_slice::<FileMeta>(&data) {
                    if blobs.contains_key(&meta.etag) || stored.contains_key(&meta.etag) {
                        paths.insert((meta.commit.clone(), meta.file.clone()));
                    }
                    etags.insert(meta.etag);
                }
            }
        }
        // The Hub is case-insensitive: `Org/Model` and `org/model` are one repo, possibly
        // cached under two directories. Merge them.
        let entry = repos
            .entry(format!("{t}:{}", repo.to_lowercase()))
            .or_insert_with(|| RepoUsage {
                repo_type: t,
                repo,
                ..Default::default()
            });
        entry.blobs.extend(etags);
        entry
            .paths
            .extend(paths.into_iter().map(|(c, p)| format!("{c}/{p}")));
        entry.revisions += commits.len();
    }
    Scan {
        blobs,
        stored,
        stored_bytes,
        partial_bytes,
        repos,
    }
}

/// Free space, cache usage against `max_cache_size`, per-project quota use, and the size of
/// each cached repo (largest first, at most `limit`; `repo` filters by a substring).
pub async fn disk_usage(state: &SharedState, limit: usize, repo: Option<&str>) -> OpResult {
    let root = state.store.root().to_path_buf();
    let fs_root = root.clone();
    let mode = state.config.project_storage;
    let (scan, space) =
        tokio::task::spawn_blocking(move || (scan(&fs_root, mode), filesystem_space(&fs_root)))
            .await
            .map_err(|e| {
                crate::admin::OpError::new(
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    e.to_string(),
                )
            })?;
    let pinned = state.projects.pinned().await;
    let (xet_ranges, xet_bytes, xet_partial) = crate::xet::stats(&root).await;

    let blob_bytes: u64 = scan.blobs.values().map(|b| b.size).sum();
    let partial_bytes = scan.partial_bytes + xet_partial;
    let used = blob_bytes + partial_bytes + xet_bytes;
    let pinned_bytes: u64 = scan
        .blobs
        .iter()
        .filter(|(name, _)| pinned.contains_key(*name))
        .map(|(_, b)| b.size)
        .sum();
    let max = state.config.max_cache_size.map(|m| m.0);
    let fs_free = space.map(|(_, free)| free);
    // What can still be downloaded before hitting the limit or filling the disk.
    let remaining = match (max, fs_free) {
        (Some(max), Some(free)) => Some(max.saturating_sub(used).min(free)),
        (Some(max), None) => Some(max.saturating_sub(used)),
        (None, free) => free,
    };

    let mut attributed = HashSet::new();
    let mut repos: Vec<Value> = Vec::new();
    for r in scan.repos.values() {
        let (t, name, etags, paths, revisions) =
            (&r.repo_type, &r.repo, &r.blobs, &r.paths, r.revisions);
        let (mut bytes, mut blobs, mut pinned_b, mut last_used) = (0u64, 0u64, 0u64, 0u64);
        let mut in_stores = 0u64;
        for etag in etags {
            in_stores += scan.stored_bytes.get(etag).copied().unwrap_or(0);
            let (b, stored) = match (scan.blobs.get(etag), scan.stored.get(etag)) {
                (Some(b), _) => (b, false),
                (None, Some(b)) => (b, true),
                (None, None) => continue,
            };
            bytes += b.size;
            blobs += 1;
            last_used = last_used.max(b.mtime);
            if !stored {
                attributed.insert(etag.as_str());
            }
            if stored || pinned.contains_key(etag) {
                pinned_b += b.size;
            }
        }
        if blobs == 0 {
            continue;
        }
        if let Some(filter) = repo {
            if !name.to_lowercase().contains(&filter.to_lowercase()) {
                continue;
            }
        }
        repos.push(json!({
            "repo_type": t,
            "repo": name,
            "bytes": bytes,
            "files": paths.len(),
            "blobs": blobs,
            "revisions": revisions,
            "pinned_bytes": pinned_b,
            "evictable_bytes": bytes - pinned_b,
            "project_store_bytes": in_stores,
            "last_used": last_used,
        }));
    }
    let repo_count = repos.len();
    repos.sort_by_key(|r| std::cmp::Reverse(r["bytes"].as_u64().unwrap_or(0)));
    repos.truncate(limit.max(1));
    let unattributed: u64 = scan
        .blobs
        .iter()
        .filter(|(name, _)| !attributed.contains(name.as_str()))
        .map(|(_, b)| b.size)
        .sum();

    let projects: Vec<Value> = match crate::projects::list(state).await {
        Ok(v) => v["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| {
                let quota = p["quota"].as_u64();
                let used = p["pinned_bytes"].as_u64().unwrap_or(0);
                json!({
                    "name": p["name"],
                    "quota": quota,
                    "pinned_bytes": used,
                    "quota_remaining": quota.map(|q| q.saturating_sub(used)),
                    "storage": p["storage"],
                })
            })
            .collect(),
        Err(_) => Vec::new(),
    };

    Ok(json!({
        "filesystem": {
            "path": root,
            "total_bytes": space.map(|(total, _)| total),
            "free_bytes": fs_free,
        },
        "cache": {
            "used_bytes": used,
            "blob_bytes": blob_bytes,
            "blobs": scan.blobs.len(),
            "partial_bytes": partial_bytes,
            "max_cache_size": max,
            "remaining_bytes": remaining,
            "pinned_bytes": pinned_bytes,
            "evictable_bytes": blob_bytes - pinned_bytes + xet_bytes,
            "xet_ranges": xet_ranges,
            "xet_bytes": xet_bytes,
            "unattributed_bytes": unattributed,
        },
        "project_storage": state.config.project_storage.name(),
        "project_stores": {
            "files": scan.stored.len(),
            "bytes": scan.stored_bytes.values().sum::<u64>(),
        },
        "projects": projects,
        "repos_total": repo_count,
        "repos": repos,
    }))
}
