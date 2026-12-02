//! Prometheus counters exposed at `GET /metrics`.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Metrics {
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub downloads_completed: AtomicU64,
    pub downloads_failed: AtomicU64,
    pub upstream_bytes: AtomicU64,
    pub offline_fallbacks: AtomicU64,
    pub access_denied: AtomicU64,
    pub evicted_blobs: AtomicU64,
    pub evicted_bytes: AtomicU64,
    pub xet_reconstructions: AtomicU64,
    pub xet_range_hits: AtomicU64,
    pub xet_range_misses: AtomicU64,
    pub xet_files_verified: AtomicU64,
    pub xet_verify_failures: AtomicU64,
}

impl Metrics {
    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn render(&self) -> String {
        let rows = [
            (
                "hfmirror_cache_hits_total",
                "File requests served from a complete cached blob",
                &self.cache_hits,
            ),
            (
                "hfmirror_cache_misses_total",
                "File requests that needed an upstream download",
                &self.cache_misses,
            ),
            (
                "hfmirror_downloads_completed_total",
                "Upstream downloads verified and stored",
                &self.downloads_completed,
            ),
            (
                "hfmirror_downloads_failed_total",
                "Upstream downloads that failed or failed verification",
                &self.downloads_failed,
            ),
            (
                "hfmirror_upstream_bytes_total",
                "Bytes downloaded from upstream",
                &self.upstream_bytes,
            ),
            (
                "hfmirror_offline_fallbacks_total",
                "Requests answered from cache because upstream was unreachable",
                &self.offline_fallbacks,
            ),
            (
                "hfmirror_access_denied_total",
                "Requests rejected by the allow/deny lists",
                &self.access_denied,
            ),
            (
                "hfmirror_evicted_blobs_total",
                "Cached files deleted to stay under max_cache_size",
                &self.evicted_blobs,
            ),
            (
                "hfmirror_evicted_bytes_total",
                "Bytes freed by eviction",
                &self.evicted_bytes,
            ),
            (
                "hfmirror_xet_reconstructions_total",
                "XET file reconstructions served to hf_xet clients",
                &self.xet_reconstructions,
            ),
            (
                "hfmirror_xet_range_hits_total",
                "XET xorb range requests served from the chunk cache",
                &self.xet_range_hits,
            ),
            (
                "hfmirror_xet_range_misses_total",
                "XET xorb range requests that needed an upstream download",
                &self.xet_range_misses,
            ),
            (
                "hfmirror_xet_files_verified_total",
                "XET files whose cached chunks were checked against the file hash",
                &self.xet_files_verified,
            ),
            (
                "hfmirror_xet_verify_failures_total",
                "XET files whose cached chunks did not match the file hash (ranges dropped)",
                &self.xet_verify_failures,
            ),
        ];
        let mut out = String::new();
        for (name, help, value) in rows {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}\n",
                value.load(Ordering::Relaxed)
            ));
        }
        out
    }
}
