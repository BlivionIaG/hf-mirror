//! Cache size limit: least-recently-used eviction of unpinned blobs and XET chunk ranges.
//!
//! When `max_cache_size` is set, a background task (every node, one at a time thanks to a
//! lease on `meta/evict.lock`) checks the size of `blobs/` and `xet/xorbs/` every minute. Over
//! the limit, it deletes complete blobs and XET ranges (a range with its `.hashes` and
//! `.verified` siblings), least recently used first, until usage is back under 90% of it.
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

    let root = state.store.root().to_path_buf();
    let (mut blobs, parts) = tokio::task::spawn_blocking(move || scan(&root))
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

    // What the cache holds (complete objects), kept up to date below for the metrics gauges.
    let (mut n_blobs, mut blob_bytes, mut n_ranges, mut range_bytes) = (0u64, 0u64, 0u64, 0u64);
    for b in &blobs {
        match b.etag {
            Some(_) => (n_blobs, blob_bytes) = (n_blobs + 1, blob_bytes + b.size),
            None => (n_ranges, range_bytes) = (n_ranges + 1, range_bytes + b.size),
        }
    }

    let pinned = state.projects.pinned().await;
    let is_pinned = |e: &Entry| e.etag.as_ref().is_some_and(|t| pinned.contains_key(t));
    for b in &blobs {
        if is_pinned(b) {
            pinned_bytes += b.size;
        }
    }

    if before > max {
        blobs.retain(|b| !is_pinned(b));
        blobs.sort_by_key(|b| b.mtime);
        for b in blobs {
            if used <= target {
                break;
            }
            let path = &b.path;
            // Hold the blob's lock while checking and deleting: a download that just published
            // still holds it (a crashed node's stale lock is taken over), and a prefetch or
            // project sync takes it to record a hit, so neither sees the blob vanish.
            let Ok(Some(_lock)) = state.store.try_lease(&sibling(path, ".lock")).await else {
                continue;
            };
            // Re-check right before deleting: it may have been used since the scan.
            let mtime = match tokio::fs::metadata(path).await.and_then(|m| m.modified()) {
                Ok(t) => t,
                Err(_) => continue,
            };
            // A hit within TOUCH_INTERVAL of the last bump leaves mtime unchanged, so allow
            // for it: any use in the last GRACE keeps the blob.
            if age(mtime) < GRACE + crate::store::TOUCH_INTERVAL {
                kept_recent += 1;
                continue;
            }
            let removed = match b.etag {
                Some(_) => tokio::fs::remove_file(path).await,
                None => crate::xet::remove_range(path).await,
            };
            match removed {
                Ok(()) => {
                    match b.etag {
                        Some(_) => {
                            n_blobs -= 1;
                            blob_bytes -= b.size;
                        }
                        None => {
                            n_ranges -= 1;
                            range_bytes -= b.size;
                        }
                    }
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
            info!(
                "evicted {evicted} blobs and XET ranges ({freed} bytes): cache now {used} of \
                 {max} bytes"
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
    state
        .metrics
        .set_cache_size(n_blobs, blob_bytes, n_ranges, range_bytes);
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
///
/// Scanning stats every cached file, which is slow on network storage with many XET ranges,
/// so a node skips it while its own estimate (last scan + bytes it wrote since) says the cache is comfortably under the limit.
pub fn start(state: &SharedState) {
    let Some(max) = state.config.max_cache_size.map(|m| m.0) else {
        return;
    };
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
                if !needs_scan(max, at.elapsed(), used, written - written_then) {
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
fn needs_scan(max: u64, since: Duration, used: u64, added: u64) -> bool {
    since >= MAX_SCAN_GAP || used.saturating_add(added) >= (max as f64 * LOW_WATERMARK) as u64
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_are_skipped_only_well_under_the_limit() {
        let min = Duration::from_secs(60);
        assert!(!needs_scan(1000, min, 500, 100));
        assert!(needs_scan(1000, min, 500, 400)); // estimate reaches 90%
        assert!(needs_scan(1000, min, 950, 0)); // still over after the last pass
        assert!(needs_scan(1000, MAX_SCAN_GAP, 0, 0)); // other nodes may have added files
    }
}
