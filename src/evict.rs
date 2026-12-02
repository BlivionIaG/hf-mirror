//! Cache size limit: least-recently-used eviction of unpinned blobs.
//!
//! When `max_cache_size` is set, a background task (every node, one at a time thanks to a
//! lease on `meta/evict.lock`) checks the size of `blobs/` every minute. Over the limit, it
//! deletes complete blobs, least recently used first, until usage is back under 90% of it.
//!
//! "Used" is the blob's mtime: the mirror bumps it when it serves or prefetches a blob (at
//! most every 5 minutes per blob), so it works with `atime=off`. Never deleted:
//! - blobs pinned by a replication project (including files a running sync just fetched);
//! - blobs used in the last `GRACE` (a download that just finished, a client mid-request);
//! - anything with a live `.lock`, and `.part` files of running downloads.
//!
//! Abandoned `.part` files (no live lock, untouched for `STALE_PART`) are removed too.
//! Deleting a blob only removes the bytes: its metadata stays, so the next request for that
//! file downloads it again. A reader that already has the file open keeps reading it.

use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use axum::http::StatusCode;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::admin::{OpError, OpResult};
use crate::server::SharedState;

/// How often each node checks the cache size.
const INTERVAL: Duration = Duration::from_secs(60);
/// Blobs used more recently than this are never evicted.
pub const GRACE: Duration = Duration::from_secs(10 * 60);
const _: () = assert!(crate::store::TOUCH_INTERVAL.as_secs() < GRACE.as_secs());
/// A `.part` nobody has written for this long (and with no live lock) is abandoned.
const STALE_PART: Duration = Duration::from_secs(24 * 3600);
/// Eviction frees space down to this fraction of the limit, so it doesn't run constantly.
const LOW_WATERMARK: f64 = 0.9;

struct Entry {
    name: String,
    size: u64,
    mtime: SystemTime,
}

/// What's in `blobs/`: complete blobs, part files, and names with a lock file.
fn scan(dir: &Path) -> (Vec<Entry>, Vec<Entry>, HashSet<String>) {
    let (mut blobs, mut parts, mut locks) = (Vec::new(), Vec::new(), HashSet::new());
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let Ok(m) = e.metadata() else { continue };
        let entry = |name: &str| Entry {
            name: name.to_string(),
            size: m.len(),
            mtime: m.modified().unwrap_or(SystemTime::UNIX_EPOCH),
        };
        if let Some(base) = name.strip_suffix(".lock") {
            locks.insert(base.to_string());
        } else if let Some(base) = name.strip_suffix(".part") {
            parts.push(entry(base));
        } else if !name.contains('.') && m.is_file() {
            blobs.push(entry(&name));
        }
    }
    (blobs, parts, locks)
}

fn age(t: SystemTime) -> Duration {
    SystemTime::now().duration_since(t).unwrap_or_default()
}

/// Run one eviction pass now. Returns what it did (also when there is nothing to do).
pub async fn run(state: &SharedState) -> OpResult {
    let Some(max) = state.config.max_cache_size.map(|m| m.0) else {
        return Ok(json!({ "enabled": false }));
    };
    let lock = state.store.root().join("meta/evict.lock");
    let _lease = state
        .store
        .try_lease(&lock)
        .await
        .map_err(|e| OpError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("cannot lock eviction: {e}"),
        })?
        .ok_or_else(|| OpError {
            status: StatusCode::CONFLICT,
            message: "eviction is running on another node".into(),
        })?;

    let dir = state.store.root().join("blobs");
    let scan_dir = dir.clone();
    let (mut blobs, parts, locks) = tokio::task::spawn_blocking(move || scan(&scan_dir))
        .await
        .unwrap_or_default();
    let mut used: u64 = blobs.iter().chain(&parts).map(|e| e.size).sum();
    let before = used;
    let target = (max as f64 * LOW_WATERMARK) as u64;
    let (mut evicted, mut freed, mut pinned_bytes) = (0u64, 0u64, 0u64);
    let mut kept_recent = 0u64;

    if before > max {
        // Abandoned partial downloads first.
        for p in &parts {
            let base = dir.join(&p.name);
            let lock = dir.join(format!("{}.lock", p.name));
            if age(p.mtime) <= STALE_PART {
                continue;
            }
            // Hold the download lock while deleting, so no download can start resuming this
            // part in between (downloaders take the same lock before touching it).
            let Ok(Some(_lock)) = state.store.try_lease(&lock).await else {
                continue;
            };
            let part = dir.join(format!("{}.part", p.name));
            let still_stale = tokio::fs::metadata(&part)
                .await
                .and_then(|m| m.modified())
                .is_ok_and(|t| age(t) > STALE_PART);
            if still_stale && tokio::fs::remove_file(&part).await.is_ok() {
                info!("evicted abandoned partial download {}", base.display());
                used = used.saturating_sub(p.size);
                freed += p.size;
            }
        }
    }

    let pinned = state.projects.pinned().await;
    for b in &blobs {
        if pinned.contains_key(&b.name) {
            pinned_bytes += b.size;
        }
    }

    if before > max {
        blobs.retain(|b| !pinned.contains_key(&b.name));
        // A lock beside a complete blob is normally a download that just published; one left
        // by a crashed node is stale and must not keep the blob forever.
        let mut live_locks = HashSet::new();
        for name in &locks {
            if state
                .store
                .lease_alive(&dir.join(format!("{name}.lock")))
                .await
            {
                live_locks.insert(name.clone());
            }
        }
        blobs.retain(|b| !live_locks.contains(&b.name));
        blobs.sort_by_key(|b| b.mtime);
        for b in blobs {
            if used <= target {
                break;
            }
            let path = dir.join(&b.name);
            // Re-check right before deleting: it may have been used since the scan.
            let mtime = match tokio::fs::metadata(&path).await.and_then(|m| m.modified()) {
                Ok(t) => t,
                Err(_) => continue,
            };
            // A hit within TOUCH_INTERVAL of the last bump leaves mtime unchanged, so allow
            // for it: any use in the last GRACE keeps the blob.
            if age(mtime) < GRACE + crate::store::TOUCH_INTERVAL {
                kept_recent += 1;
                continue;
            }
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {
                    used = used.saturating_sub(b.size);
                    freed += b.size;
                    evicted += 1;
                    state.metrics.evicted_blobs.fetch_add(1, Ordering::Relaxed);
                    state
                        .metrics
                        .evicted_bytes
                        .fetch_add(b.size, Ordering::Relaxed);
                }
                Err(e) => warn!("cannot evict {}: {e}", path.display()),
            }
        }
        if evicted > 0 {
            info!("evicted {evicted} blobs ({freed} bytes): cache now {used} of {max} bytes");
        }
        if used > max {
            warn!(
                "cache is {used} bytes, over max_cache_size ({max}) after eviction: \
                 {pinned_bytes} bytes are pinned by replication projects and {kept_recent} \
                 blobs were used in the last {} minutes",
                GRACE.as_secs() / 60
            );
        }
    }
    Ok(json!({
        "enabled": true,
        "max_cache_size": max,
        "target": target,
        "bytes_before": before,
        "bytes_after": used,
        "evicted_blobs": evicted,
        "freed_bytes": freed,
        "pinned_bytes": pinned_bytes,
        "kept_recently_used": kept_recent,
        "over_limit": used > max,
    }))
}

/// Background eviction loop (no-op unless `max_cache_size` is set).
pub fn start(state: &SharedState) {
    if state.config.max_cache_size.is_none() || tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let weak = std::sync::Arc::downgrade(state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(INTERVAL).await;
            let Some(state) = weak.upgrade() else { return };
            if let Err(e) = run(&state).await {
                if e.status != StatusCode::CONFLICT {
                    warn!("eviction failed: {e}");
                }
            }
        }
    });
}

pub async fn status(state: &SharedState) -> Value {
    match state.config.max_cache_size {
        None => json!({ "enabled": false }),
        Some(max) => {
            let pinned = state.projects.pinned().await;
            let mut pinned_bytes = 0;
            for (etag, size) in &pinned {
                if state.store.has_blob(etag).await {
                    pinned_bytes += size.unwrap_or(0);
                }
            }
            json!({ "enabled": true, "max_cache_size": max.0, "pinned_bytes": pinned_bytes })
        }
    }
}
