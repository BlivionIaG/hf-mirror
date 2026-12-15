//! Cache size limit and idle expiry: eviction of unpinned blobs and XET chunk ranges.
//!
//! When `max_cache_size` or `max_idle` is set, a background task (every node, one at a time
//! thanks to a lease on `meta/evict.lock`) scans `blobs/` and `xet/xorbs/`:
//! - with `max_idle`, at least every `IDLE_SCAN_GAP`, it deletes complete blobs and XET ranges
//!   (a range with its `.hashes` and `.verified` siblings) not used for `max_idle`, whatever
//!   the cache size, and abandoned partial downloads;
//! - with `max_cache_size`, every minute, over the limit it deletes them least recently used
//!   first until usage is back under 90% of it.
//!
//! `xet/recon`, `xet/bind` and `xet/secret` are small and never touched.
//!
//! "Used" is the blob's mtime: the mirror bumps it when it serves or prefetches a blob (at
//! most every 5 minutes per blob), so it works with `atime=off`. Never deleted:
//! - blobs pinned by a replication project (including files a running sync just fetched);
//! - blobs used in the last `GRACE` (a download that just finished, a client mid-request);
//! - anything with a live `.lock` (eviction takes the blob's lock before deleting it), and
//!   `.part` files of running downloads.
//!
//! Abandoned `.part` files (no live lock, untouched for `STALE_PART`) are removed too.
//! Deleting a blob only removes the bytes: its metadata stays, so the next request for that
//! file downloads it again. A reader that already has the file open keeps reading it.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

use axum::http::StatusCode;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::admin::{OpError, OpResult};
use crate::server::SharedState;
use crate::store::sibling;

/// How often each node checks the cache size.
const INTERVAL: Duration = Duration::from_secs(60);
/// Blobs used more recently than this are never evicted.
pub const GRACE: Duration = Duration::from_secs(10 * 60);
const _: () = assert!(crate::store::TOUCH_INTERVAL.as_secs() < GRACE.as_secs());
/// A `.part` nobody has written for this long (and with no live lock) is abandoned.
const STALE_PART: Duration = Duration::from_secs(24 * 3600);
/// Eviction frees space down to this fraction of the limit, so it doesn't run constantly.
const LOW_WATERMARK: f64 = 0.9;
/// Between full scans, a node estimates usage as "last scan + what it wrote into downloads since". While
/// that stays under the low watermark the scan is skipped, but never for longer than this
/// (other nodes sharing the cache add files this node doesn't count).
const MAX_SCAN_GAP: Duration = Duration::from_secs(10 * 60);
/// With `max_idle` alone, how often the cache is scanned for files idle past it.
const IDLE_SCAN_GAP: Duration = Duration::from_secs(3600);
/// Smallest accepted `max_idle`: anything used in the last `GRACE` (+ the touch interval) is
/// kept anyway, so shorter values would only make the setting confusing.
pub const MIN_IDLE: Duration = Duration::from_secs(3600);
const _: () =
    assert!(GRACE.as_secs() + crate::store::TOUCH_INTERVAL.as_secs() < MIN_IDLE.as_secs());

/// A complete object (or, in `parts`, a partial download) eviction may delete.
struct Entry {
    /// The object's path (for a part file: without `.part`). Its lock is `<path>.lock`.
    path: PathBuf,
    /// Blob etag (what projects pin); `None` for an XET range.
    etag: Option<String>,
    /// Bytes freed by deleting it (an XET range counts its `.hashes`/`.verified` too).
    size: u64,
    mtime: SystemTime,
}

fn files(dir: &Path) -> Vec<(String, PathBuf, std::fs::Metadata)> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let m = e.metadata().ok()?;
            Some((e.file_name().to_string_lossy().to_string(), e.path(), m))
        })
        .collect()
}

/// Complete objects and part files in `blobs/` and `xet/xorbs/<xx>/<xorb>/`.
fn scan(root: &Path) -> (Vec<Entry>, Vec<Entry>) {
    let (mut objects, mut parts) = (Vec::new(), Vec::new());
    let mtime = |m: &std::fs::Metadata| m.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    for (name, path, m) in files(&root.join("blobs")) {
        if let Some(base) = name.strip_suffix(".part") {
            parts.push(Entry {
                path: root.join("blobs").join(base),
                etag: None,
                size: m.len(),
                mtime: mtime(&m),
            });
        } else if !name.contains('.') && m.is_file() {
            objects.push(Entry {
                path,
                etag: Some(name),
                size: m.len(),
                mtime: mtime(&m),
            });
        }
    }
    for (_, prefix, _) in files(&root.join("xet/xorbs")) {
        for (_, xorb, m) in files(&prefix) {
            if !m.is_dir() {
                continue;
            }
            let entries = files(&xorb);
            let size_of = |n: &str| {
                entries
                    .iter()
                    .find(|(name, _, _)| name == n)
                    .map_or(0, |(_, _, m)| m.len())
            };
            for (name, path, m) in &entries {
                if let Some(base) = name.strip_suffix(".part") {
                    if crate::xet::is_range_name(base) {
                        parts.push(Entry {
                            path: xorb.join(base),
                            etag: None,
                            size: m.len(),
                            mtime: mtime(m),
                        });
                    }
                } else if crate::xet::is_range_name(name) && m.is_file() {
                    objects.push(Entry {
                        path: path.clone(),
                        etag: None,
                        size: m.len()
                            + size_of(&format!("{name}.hashes"))
                            + size_of(&format!("{name}.verified")),
                        mtime: mtime(m),
                    });
                }
            }
        }
    }
    (objects, parts)
}

fn age(t: SystemTime) -> Duration {
    SystemTime::now().duration_since(t).unwrap_or_default()
}

/// Outcome of trying to delete one object.
enum Delete {
    Deleted,
    /// Used since the scan (or more recently than the age asked for): kept.
    Recent,
    /// Its lock is busy, it is already gone, or deleting failed.
    Skipped,
}

/// Delete `e` if it still hasn't been used for `min_age`, holding its lock. A download that
/// just published still holds it (a crashed node's stale lock is taken over), and a reader,
/// prefetch or project sync takes it to record a hit, so none of them sees the object vanish.
async fn delete_unused(state: &SharedState, e: &Entry, min_age: Duration) -> Delete {
    let path = &e.path;
    let Ok(Some(_lock)) = state.store.try_lease(&sibling(path, ".lock")).await else {
        return Delete::Skipped;
    };
    // Re-check right before deleting: it may have been used since the scan.
    let mtime = match tokio::fs::metadata(path).await.and_then(|m| m.modified()) {
        Ok(t) => t,
        Err(_) => return Delete::Skipped,
    };
    if age(mtime) < min_age {
        return Delete::Recent;
    }
    let removed = match e.etag {
        Some(_) => tokio::fs::remove_file(path).await,
        None => crate::xet::remove_range(path).await,
    };
    match removed {
        Ok(()) => {
            state.metrics.evicted_blobs.fetch_add(1, Ordering::Relaxed);
            state
                .metrics
                .evicted_bytes
                .fetch_add(e.size, Ordering::Relaxed);
            Delete::Deleted
        }
        Err(err) => {
            warn!("cannot evict {}: {err}", path.display());
            Delete::Skipped
        }
    }
}

/// Run one eviction pass now. Returns what it did (also when there is nothing to do).
pub async fn run(state: &SharedState) -> OpResult {
    let max = state.config.max_cache_size.map(|m| m.0);
    let idle = state.config.max_idle.map(|a| a.0.max(MIN_IDLE));
    if max.is_none() && idle.is_none() {
        return Ok(json!({ "enabled": false }));
    }
    let lock = state.store.root().join("meta/evict.lock");
    let _lease = state
        .store
        .try_lease(&lock)
        .await
        .map_err(|e| {
            OpError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot lock eviction: {e}"),
            )
        })?
        .ok_or_else(|| OpError::new(StatusCode::CONFLICT, "eviction is running on another node"))?;

    let root = state.store.root().to_path_buf();
    let (mut blobs, parts) = tokio::task::spawn_blocking(move || scan(&root))
        .await
        .unwrap_or_default();
    let mut used: u64 = blobs.iter().chain(&parts).map(|e| e.size).sum();
    let before = used;
    let over = max.is_some_and(|max| before > max);
    let target = max.map(|max| (max as f64 * LOW_WATERMARK) as u64);
    let (mut evicted, mut freed, mut pinned_bytes) = (0u64, 0u64, 0u64);
    let (mut expired, mut expired_bytes) = (0u64, 0u64);
    let mut kept_recent = 0u64;

    if over || idle.is_some() {
        // Abandoned partial downloads first.
        for p in &parts {
            let base = &p.path;
            let lock = sibling(base, ".lock");
            if age(p.mtime) <= STALE_PART {
                continue;
            }
            // Hold the download lock while deleting, so no download can start resuming this
            // part in between (downloaders take the same lock before touching it).
            let Ok(Some(_lock)) = state.store.try_lease(&lock).await else {
                continue;
            };
            let part = sibling(base, ".part");
            let still_stale = tokio::fs::metadata(&part)
                .await
                .and_then(|m| m.modified())
                .is_ok_and(|t| age(t) > STALE_PART);
            if still_stale && tokio::fs::remove_file(&part).await.is_ok() {
                info!("evicted abandoned partial download {}", base.display());
                used = used.saturating_sub(p.size);
                freed += p.size;
                state
                    .metrics
                    .evicted_bytes
                    .fetch_add(p.size, Ordering::Relaxed);
            }
        }
    }

    let pinned = state.projects.pinned().await;
    let is_pinned = |e: &Entry| e.etag.as_ref().is_some_and(|t| pinned.contains_key(t));
    for b in &blobs {
        if is_pinned(b) {
            pinned_bytes += b.size;
        }
    }
    blobs.retain(|b| !is_pinned(b));

    if let Some(idle) = idle {
        let mut kept = Vec::with_capacity(blobs.len());
        for b in blobs {
            if age(b.mtime) <= idle {
                kept.push(b);
                continue;
            }
            match delete_unused(state, &b, idle).await {
                Delete::Deleted => {
                    used = used.saturating_sub(b.size);
                    freed += b.size;
                    evicted += 1;
                    expired += 1;
                    expired_bytes += b.size;
                }
                Delete::Recent | Delete::Skipped => kept.push(b),
            }
        }
        blobs = kept;
        if expired > 0 {
            info!(
                "expired {expired} blobs and XET ranges unused for {} hours ({expired_bytes} \
                 bytes): cache now {used} bytes",
                idle.as_secs() / 3600
            );
        }
    }

    if let (Some(max), Some(target)) = (max, target) {
        if used > max {
            let evicted_before = evicted;
            let freed_before = freed;
            blobs.sort_by_key(|b| b.mtime);
            for b in blobs {
                if used <= target {
                    break;
                }
                // A hit within TOUCH_INTERVAL of the last bump leaves mtime unchanged, so
                // allow for it: any use in the last GRACE keeps the blob.
                match delete_unused(state, &b, GRACE + crate::store::TOUCH_INTERVAL).await {
                    Delete::Deleted => {
                        used = used.saturating_sub(b.size);
                        freed += b.size;
                        evicted += 1;
                    }
                    Delete::Recent => kept_recent += 1,
                    Delete::Skipped => {}
                }
            }
            if evicted > evicted_before {
                info!(
                    "evicted {} blobs and XET ranges ({} bytes): cache now {used} of {max} bytes",
                    evicted - evicted_before,
                    freed - freed_before
                );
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
    }
    if evicted > 0 {
        // Rescan on the next scrape (project stores included) rather than publish this
        // pass's `blobs/`-only view.
        state.metrics.invalidate_cache_size();
    }
    Ok(json!({
        "enabled": true,
        "max_cache_size": max,
        "max_idle_secs": idle.map(|d| d.as_secs()),
        "target": target,
        "bytes_before": before,
        "bytes_after": used,
        "evicted_blobs": evicted,
        "expired_idle_blobs": expired,
        "expired_idle_bytes": expired_bytes,
        "freed_bytes": freed,
        "pinned_bytes": pinned_bytes,
        "kept_recently_used": kept_recent,
        "over_limit": max.is_some_and(|max| used > max),
    }))
}

/// Background eviction loop (no-op unless `max_cache_size` is set).
///
/// Scanning stats every cached file, which is slow on network storage with many XET ranges,
/// so a node skips it while its own estimate (last scan + bytes it wrote since) says the cache is comfortably under the limit.
pub fn start(state: &SharedState) {
    let max = state.config.max_cache_size.map(|m| m.0);
    let idle = state.config.max_idle.is_some();
    if max.is_none() && !idle {
        return;
    }
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let weak = std::sync::Arc::downgrade(state);
    tokio::spawn(async move {
        // (when, bytes in the cache after it, `written_bytes` then) of the last full scan.
        let mut last: Option<(Instant, u64, u64)> = None;
        loop {
            tokio::time::sleep(INTERVAL).await;
            let Some(state) = weak.upgrade() else { return };
            let written = state.store.written_bytes();
            if let Some((at, used, written_then)) = last {
                if !needs_scan(max, idle, at.elapsed(), used, written - written_then) {
                    continue;
                }
            }
            match run(&state).await {
                Ok(report) => {
                    last = report["bytes_after"]
                        .as_u64()
                        .map(|used| (Instant::now(), used, written));
                }
                Err(e) => {
                    last = None;
                    if e.status != StatusCode::CONFLICT {
                        warn!("eviction failed: {e}");
                    }
                }
            }
        }
    });
}

/// Whether to rescan, `since` after a scan that found `used` bytes, this node having
/// written `added` bytes into downloads since (finished or not: scans count `.part` files).
/// `idle`: `max_idle` is set, so files may expire even with no size limit.
fn needs_scan(max: Option<u64>, idle: bool, since: Duration, used: u64, added: u64) -> bool {
    let size = max.is_some_and(|max| {
        since >= MAX_SCAN_GAP || used.saturating_add(added) >= (max as f64 * LOW_WATERMARK) as u64
    });
    size || (idle && since >= IDLE_SCAN_GAP)
}

pub async fn status(state: &SharedState) -> Value {
    let max = state.config.max_cache_size.map(|m| m.0);
    let idle = state.config.max_idle.map(|a| a.0.as_secs());
    match (max, idle) {
        (None, None) => json!({ "enabled": false }),
        _ => {
            let pinned = state.projects.pinned().await;
            let mut pinned_bytes = 0;
            for (etag, size) in &pinned {
                if state.store.has_blob(etag).await {
                    pinned_bytes += size.unwrap_or(0);
                }
            }
            json!({
                "enabled": true,
                "max_cache_size": max,
                "max_idle_secs": idle,
                "pinned_bytes": pinned_bytes,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_are_skipped_only_well_under_the_limit() {
        let min = Duration::from_secs(60);
        assert!(!needs_scan(Some(1000), false, min, 500, 100));
        assert!(needs_scan(Some(1000), false, min, 500, 400)); // estimate reaches 90%
        assert!(needs_scan(Some(1000), false, min, 950, 0)); // still over after the last pass
        assert!(needs_scan(Some(1000), false, MAX_SCAN_GAP, 0, 0)); // other nodes may have added files
    }

    #[test]
    fn idle_expiry_alone_scans_hourly() {
        assert!(!needs_scan(None, true, MAX_SCAN_GAP, u64::MAX, 0));
        assert!(needs_scan(None, true, IDLE_SCAN_GAP, 0, 0));
        assert!(!needs_scan(None, false, IDLE_SCAN_GAP, 0, 0));
        // With a size limit too, its own (more frequent) checks still apply.
        assert!(needs_scan(Some(1000), true, MAX_SCAN_GAP, 0, 0));
    }
}
