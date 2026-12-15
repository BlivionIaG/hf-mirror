//! Prometheus metrics, rendered in the text exposition format (0.0.4) at `GET /metrics`
//! (on `metrics_listen` when set, else on the main port).
//!
//! Hand-rolled on purpose: a few dozen series of plain atomics (`Relaxed`, no locks on the
//! request path) don't need a metrics crate. Labels are fixed small sets, never repo names or
//! URLs. Cache-size gauges are the only values that need the disk: they are refreshed at most
//! every `CACHE_SIZE_REFRESH` on scrape, and on the next scrape after an eviction pass deleted
//! something.

use std::fmt::Write as _;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::server::SharedState;

/// Cache-size gauges older than this are recomputed (from a directory scan) on scrape.
pub const CACHE_SIZE_REFRESH: Duration = Duration::from_secs(60);

/// Upper bounds (seconds) of the upstream latency histogram buckets (`+Inf` is implicit).
pub const LATENCY_BUCKETS: [f64; 9] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];

/// Why an upstream request failed (the `kind` label of `hfmirror_upstream_errors_total`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpstreamError {
    /// Could not connect (DNS, refused, TLS handshake...).
    Connect,
    /// Timed out (connect, headers or a body read).
    Timeout,
    /// Any other failure before response headers.
    Request,
    /// The response body broke off mid-download.
    Body,
    /// Answered with a 4xx (not found, gated, bad token... are relayed to clients).
    Status4xx,
    /// Answered with a 5xx.
    Status5xx,
    /// Downloaded content failed verification (checksum, size, XET chunk parsing).
    Verify,
}

impl UpstreamError {
    const ALL: [UpstreamError; 7] = [
        Self::Connect,
        Self::Timeout,
        Self::Request,
        Self::Body,
        Self::Status4xx,
        Self::Status5xx,
        Self::Verify,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::Request => "request",
            Self::Body => "body",
            Self::Status4xx => "status_4xx",
            Self::Status5xx => "status_5xx",
            Self::Verify => "verify",
        }
    }

    pub fn of(e: &reqwest::Error) -> Self {
        if e.is_timeout() {
            Self::Timeout
        } else if e.is_connect() {
            Self::Connect
        } else if e.is_body() || e.is_decode() {
            Self::Body
        } else {
            Self::Request
        }
    }
}

/// Where served file bytes came from (the `source` label of `hfmirror_served_bytes_total`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// A complete cached blob or XET range.
    Cache,
    /// An object being downloaded while it is served (a cache miss).
    Upstream,
}

/// Fixed-bucket histogram over atomics. Buckets are stored non-cumulative (one `fetch_add`
/// per observation) and summed when rendered; `_count` is their total, so it always agrees.
pub struct Histogram {
    /// One per `LATENCY_BUCKETS` entry, then `+Inf`.
    buckets: [AtomicU64; LATENCY_BUCKETS.len() + 1],
    sum_micros: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_micros: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    pub fn observe(&self, d: Duration) {
        let secs = d.as_secs_f64();
        let i = LATENCY_BUCKETS
            .iter()
            .position(|&le| secs <= le)
            .unwrap_or(LATENCY_BUCKETS.len());
        self.buckets[i].fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(
            d.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        let mut cumulative = 0;
        for (i, b) in self.buckets.iter().enumerate() {
            cumulative += b.load(Ordering::Relaxed);
            match LATENCY_BUCKETS.get(i) {
                Some(le) => {
                    let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}");
                }
                None => {
                    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {cumulative}");
                }
            }
        }
        let sum = self.sum_micros.load(Ordering::Relaxed) as f64 / 1e6;
        let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {cumulative}");
    }
}

/// Counts an in-flight operation in a gauge for as long as it lives.
pub struct InFlight<'a>(&'a AtomicU64);

impl<'a> InFlight<'a> {
    pub fn new(gauge: &'a AtomicU64) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        Self(gauge)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct Metrics {
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub downloads_completed: AtomicU64,
    pub downloads_failed: AtomicU64,
    pub upstream_bytes: AtomicU64,
    pub served_cache_bytes: AtomicU64,
    pub served_upstream_bytes: AtomicU64,
    pub offline_fallbacks: AtomicU64,
    pub access_denied: AtomicU64,
    pub evicted_blobs: AtomicU64,
    pub evicted_bytes: AtomicU64,
    pub xet_reconstructions: AtomicU64,
    pub xet_range_hits: AtomicU64,
    pub xet_range_misses: AtomicU64,
    pub xet_files_verified: AtomicU64,
    pub xet_verify_failures: AtomicU64,
    /// Indexed like `UpstreamError::ALL`.
    upstream_errors: [AtomicU64; UpstreamError::ALL.len()],
    pub upstream_latency: Histogram,
    pub downloads_in_flight: AtomicU64,
    pub xet_range_fetches_in_flight: AtomicU64,
    // Cache-size gauges (see `refresh_cache_size`).
    cache_blobs: AtomicU64,
    cache_blob_bytes: AtomicU64,
    cache_xet_ranges: AtomicU64,
    cache_xet_bytes: AtomicU64,
    cache_store_blobs: AtomicU64,
    cache_store_bytes: AtomicU64,
    /// Bumped by `invalidate_cache_size`: a scan only publishes if it didn't change meanwhile.
    cache_size_gen: std::sync::Mutex<u64>,
    /// Milliseconds after `started` of the last cache-size update, plus one (0: never).
    cache_size_at: AtomicU64,
    cache_size_refreshing: AtomicBool,
    started: Instant,
    start_time: f64,
}

impl Default for Metrics {
    fn default() -> Self {
        let z = || AtomicU64::new(0);
        Self {
            cache_hits: z(),
            cache_misses: z(),
            downloads_completed: z(),
            downloads_failed: z(),
            upstream_bytes: z(),
            served_cache_bytes: z(),
            served_upstream_bytes: z(),
            offline_fallbacks: z(),
            access_denied: z(),
            evicted_blobs: z(),
            evicted_bytes: z(),
            xet_reconstructions: z(),
            xet_range_hits: z(),
            xet_range_misses: z(),
            xet_files_verified: z(),
            xet_verify_failures: z(),
            upstream_errors: std::array::from_fn(|_| z()),
            upstream_latency: Histogram::default(),
            downloads_in_flight: z(),
            xet_range_fetches_in_flight: z(),
            cache_blobs: z(),
            cache_blob_bytes: z(),
            cache_xet_ranges: z(),
            cache_xet_bytes: z(),
            cache_store_blobs: z(),
            cache_store_bytes: z(),
            cache_size_gen: std::sync::Mutex::new(0),
            cache_size_at: z(),
            cache_size_refreshing: AtomicBool::new(false),
            started: Instant::now(),
            start_time: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0.0, |d| d.as_secs_f64()),
        }
    }
}

impl Metrics {
    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn upstream_error(&self, kind: UpstreamError) {
        let i = UpstreamError::ALL
            .iter()
            .position(|k| *k == kind)
            .unwrap_or(0);
        Self::inc(&self.upstream_errors[i]);
    }

    pub fn upstream_errors(&self, kind: UpstreamError) -> u64 {
        let i = UpstreamError::ALL
            .iter()
            .position(|k| *k == kind)
            .unwrap_or(0);
        self.upstream_errors[i].load(Ordering::Relaxed)
    }

    /// Count a failure while reading an upstream response body (after `upstream` returned Ok).
    pub fn body_error(&self, e: &reqwest::Error) {
        self.upstream_error(match UpstreamError::of(e) {
            UpstreamError::Timeout => UpstreamError::Timeout,
            _ => UpstreamError::Body,
        });
    }

    /// Send an upstream request: every call to upstream (Hub metadata, `/api`, file and XET
    /// downloads, XET tokens and reconstructions) goes through here, so time-to-headers lands
    /// in `upstream_latency` and failures / 4xx / 5xx in `upstream_errors`.
    pub fn upstream(
        &self,
        req: reqwest::RequestBuilder,
    ) -> impl Future<Output = reqwest::Result<reqwest::Response>> + Send + '_ {
        let started = Instant::now();
        let sent = req.send();
        async move {
            let result = sent.await;
            match &result {
                Ok(resp) => {
                    self.upstream_latency.observe(started.elapsed());
                    let status = resp.status();
                    if status.is_client_error() {
                        self.upstream_error(UpstreamError::Status4xx);
                    } else if status.is_server_error() {
                        self.upstream_error(UpstreamError::Status5xx);
                    }
                }
                Err(e) => self.upstream_error(UpstreamError::of(e)),
            }
            result
        }
    }

    fn served_counter(&self, source: Source) -> &AtomicU64 {
        match source {
            Source::Cache => &self.served_cache_bytes,
            Source::Upstream => &self.served_upstream_bytes,
        }
    }

    pub fn served_bytes(&self, source: Source) -> u64 {
        self.served_counter(source).load(Ordering::Relaxed)
    }

    /// Record cache sizes (from a refresh scan). `blobs`/`blob_bytes` are the shared cache only.
    pub fn set_cache_size(&self, blobs: u64, blob_bytes: u64, xet_ranges: u64, xet_bytes: u64) {
        self.set_store_size(0, 0);
        self.publish_cache_size(blobs, blob_bytes, xet_ranges, xet_bytes);
    }

    fn set_store_size(&self, blobs: u64, bytes: u64) {
        self.cache_store_blobs.store(blobs, Ordering::Relaxed);
        self.cache_store_bytes.store(bytes, Ordering::Relaxed);
    }

    fn publish_cache_size(&self, blobs: u64, blob_bytes: u64, xet_ranges: u64, xet_bytes: u64) {
        self.cache_blobs.store(blobs, Ordering::Relaxed);
        self.cache_blob_bytes.store(blob_bytes, Ordering::Relaxed);
        self.cache_xet_ranges.store(xet_ranges, Ordering::Relaxed);
        self.cache_xet_bytes.store(xet_bytes, Ordering::Relaxed);
        let now = self.started.elapsed().as_millis() as u64 + 1;
        self.cache_size_at.store(now, Ordering::Relaxed);
    }

    /// Make the next scrape recompute the cache-size gauges (e.g. after an eviction pass).
    pub fn invalidate_cache_size(&self) {
        // Under the lock, so a scan that already passed its generation check can't publish
        // a fresh timestamp after this (see `refresh_cache_size`).
        let mut gen = self
            .cache_size_gen
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *gen += 1;
        self.cache_size_at.store(0, Ordering::Release);
    }

    fn cache_size_is_stale(&self) -> bool {
        let at = self.cache_size_at.load(Ordering::Relaxed);
        at == 0
            || self.started.elapsed().as_millis() as u64 + 1 - at
                >= CACHE_SIZE_REFRESH.as_millis() as u64
    }

    pub fn render(&self, max_cache_size: Option<u64>) -> String {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let counters = [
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
                "Bytes downloaded from upstream (files and XET ranges)",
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
                "Cached files deleted by eviction (max_cache_size or max_idle)",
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
        let mut out = String::with_capacity(8 * 1024);
        let header = |out: &mut String, name: &str, kind: &str, help: &str| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        };
        for (name, help, value) in counters {
            header(&mut out, name, "counter", help);
            let _ = writeln!(out, "{name} {}", load(value));
        }

        let name = "hfmirror_served_bytes_total";
        header(
            &mut out,
            name,
            "counter",
            "File and XET range bytes sent to clients, by where they came from",
        );
        for (label, source) in [("cache", Source::Cache), ("upstream", Source::Upstream)] {
            let _ = writeln!(
                out,
                "{name}{{source=\"{label}\"}} {}",
                self.served_bytes(source)
            );
        }

        let name = "hfmirror_upstream_errors_total";
        header(
            &mut out,
            name,
            "counter",
            "Failed upstream requests and downloads, by kind",
        );
        for kind in UpstreamError::ALL {
            let _ = writeln!(
                out,
                "{name}{{kind=\"{}\"}} {}",
                kind.label(),
                self.upstream_errors(kind)
            );
        }

        self.upstream_latency.render(
            &mut out,
            "hfmirror_upstream_request_duration_seconds",
            "Time from sending an upstream request to its response headers",
        );

        let mut gauges = vec![
            (
                "hfmirror_downloads_in_flight",
                "Upstream file downloads in progress on this node",
                load(&self.downloads_in_flight),
            ),
            (
                "hfmirror_xet_range_fetches_in_flight",
                "Upstream XET xorb range downloads in progress on this node",
                load(&self.xet_range_fetches_in_flight),
            ),
            (
                "hfmirror_cache_blobs",
                "Complete files in the shared blob cache, the part max_cache_size covers (refreshed at most every minute)",
                load(&self.cache_blobs),
            ),
            (
                "hfmirror_cache_blob_bytes",
                "Bytes of complete files in the shared blob cache, the part max_cache_size covers (refreshed at most every minute)",
                load(&self.cache_blob_bytes),
            ),
            (
                "hfmirror_cache_xet_ranges",
                "Cached XET xorb ranges (refreshed at most every minute)",
                load(&self.cache_xet_ranges),
            ),
            (
                "hfmirror_cache_xet_bytes",
                "Bytes of cached XET xorb ranges and their indexes (refreshed at most every minute)",
                load(&self.cache_xet_bytes),
            ),
            (
                "hfmirror_project_store_blobs",
                "Files in replication project stores, outside eviction (refreshed at most every minute)",
                load(&self.cache_store_blobs),
            ),
            (
                "hfmirror_project_store_bytes",
                "Bytes of files in replication project stores, outside eviction (refreshed at most every minute)",
                load(&self.cache_store_bytes),
            ),
        ];
        if let Some(max) = max_cache_size {
            gauges.push((
                "hfmirror_max_cache_size_bytes",
                "Configured max_cache_size",
                max,
            ));
        }
        for (name, help, value) in gauges {
            header(&mut out, name, "gauge", help);
            let _ = writeln!(out, "{name} {value}");
        }

        let name = "hfmirror_build_info";
        header(
            &mut out,
            name,
            "gauge",
            "Always 1, labelled with the version",
        );
        let _ = writeln!(out, "{name}{{version=\"{}\"}} 1", env!("CARGO_PKG_VERSION"));
        let name = "hfmirror_process_start_time_seconds";
        header(
            &mut out,
            name,
            "gauge",
            "Start time of the process since the Unix epoch, in seconds",
        );
        let _ = writeln!(out, "{name} {:.3}", self.start_time);
        out
    }
}

/// Recompute the cache-size gauges from disk if they are older than `CACHE_SIZE_REFRESH`.
/// One refresh at a time: concurrent scrapes get the previous values meanwhile. Runs in its own
/// task so a scrape that times out can't leave the refresh half done.
pub async fn refresh_cache_size(state: &SharedState) {
    let m = &state.metrics;
    if !m.cache_size_is_stale() || m.cache_size_refreshing.swap(true, Ordering::AcqRel) {
        return;
    }
    let state = state.clone();
    let task = tokio::spawn(async move {
        let m = &state.metrics;
        let gen = *m.cache_size_gen.lock().unwrap_or_else(|e| e.into_inner());
        let b = state.store.blob_stats_split().await;
        let (ranges, xet_bytes, _) = crate::xet::stats(state.store.root()).await;
        // An eviction pass during the scan made it out of date: stay stale, rescan next time.
        // Check and publish under the lock invalidation takes. Only scrapes and eviction
        // passes take it, never requests.
        {
            let current = m.cache_size_gen.lock().unwrap_or_else(|e| e.into_inner());
            if *current == gen {
                m.set_store_size(b.stores.0, b.stores.1);
                m.publish_cache_size(b.shared.0, b.shared.1, ranges, xet_bytes);
            }
        }
        state
            .metrics
            .cache_size_refreshing
            .store(false, Ordering::Release);
    });
    let _ = task.await;
}

/// Wrap a response body so the bytes actually sent to the client are counted (a client that
/// disconnects early only counts what it got).
pub fn count_served<S, E>(
    state: &SharedState,
    source: Source,
    stream: S,
) -> impl futures_util::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static
where
    S: futures_util::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static,
{
    use futures_util::StreamExt;
    let state = state.clone();
    stream.inspect(move |chunk| {
        if let Ok(c) = chunk {
            state
                .metrics
                .served_counter(source)
                .fetch_add(c.len() as u64, Ordering::Relaxed);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_are_cumulative() {
        let h = Histogram::default();
        h.observe(Duration::from_millis(10)); // 0.05
        h.observe(Duration::from_millis(50)); // 0.05 (le is inclusive)
        h.observe(Duration::from_millis(300)); // 0.5
        h.observe(Duration::from_secs(60)); // +Inf
        let mut out = String::new();
        h.render(&mut out, "x", "help");
        assert!(
            out.starts_with("# HELP x help\n# TYPE x histogram\n"),
            "{out}"
        );
        assert!(out.contains("x_bucket{le=\"0.05\"} 2\n"), "{out}");
        assert!(out.contains("x_bucket{le=\"0.1\"} 2\n"), "{out}");
        assert!(out.contains("x_bucket{le=\"0.25\"} 2\n"), "{out}");
        assert!(out.contains("x_bucket{le=\"0.5\"} 3\n"), "{out}");
        assert!(out.contains("x_bucket{le=\"30\"} 3\n"), "{out}");
        assert!(out.contains("x_bucket{le=\"+Inf\"} 4\n"), "{out}");
        assert!(out.contains("x_sum 60.36\n"), "{out}");
        assert!(out.contains("x_count 4\n"), "{out}");
    }

    #[test]
    fn render_is_valid_exposition_format() {
        let m = Metrics::default();
        Metrics::inc(&m.cache_hits);
        m.upstream_error(UpstreamError::Status5xx);
        m.served_cache_bytes.fetch_add(42, Ordering::Relaxed);
        m.set_cache_size(3, 300, 2, 20);
        let _g = InFlight::new(&m.downloads_in_flight);
        let out = m.render(Some(1000));
        assert!(
            out.contains("# TYPE hfmirror_cache_hits_total counter\nhfmirror_cache_hits_total 1\n")
        );
        assert!(out.contains("hfmirror_upstream_errors_total{kind=\"status_5xx\"} 1\n"));
        assert!(out.contains("hfmirror_upstream_errors_total{kind=\"connect\"} 0\n"));
        assert!(out.contains("hfmirror_served_bytes_total{source=\"cache\"} 42\n"));
        assert!(out.contains("hfmirror_downloads_in_flight 1\n"));
        assert!(out.contains("hfmirror_cache_blob_bytes 300\n"));
        assert!(out.contains("hfmirror_cache_xet_ranges 2\n"));
        assert!(out.contains("hfmirror_max_cache_size_bytes 1000\n"));
        assert!(out.contains(&format!(
            "hfmirror_build_info{{version=\"{}\"}} 1\n",
            env!("CARGO_PKG_VERSION")
        )));
        assert!(!m.render(None).contains("hfmirror_max_cache_size_bytes"));
        drop(_g);
        assert_eq!(m.downloads_in_flight.load(Ordering::Relaxed), 0);

        // Every sample belongs to the family announced by the preceding HELP/TYPE lines,
        // each family is announced once, and every value parses as a number.
        let mut families = std::collections::HashSet::new();
        let mut current = String::new();
        for line in out.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let name = rest.split(' ').next().unwrap().to_string();
                assert!(families.insert(name.clone()), "duplicate {name}");
                current = name;
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split(' ');
                assert_eq!(parts.next(), Some(current.as_str()));
                assert!(matches!(
                    parts.next(),
                    Some("counter" | "gauge" | "histogram")
                ));
            } else {
                assert!(line.starts_with(&current), "{line} outside {current}");
                assert!(line.starts_with("hfmirror_"), "{line}");
                let value = line.rsplit(' ').next().unwrap();
                assert!(value.parse::<f64>().is_ok(), "{line}");
            }
        }
    }

    #[test]
    fn cache_size_staleness() {
        let m = Metrics::default();
        assert!(m.cache_size_is_stale());
        m.set_cache_size(0, 0, 0, 0);
        assert!(!m.cache_size_is_stale());
        m.invalidate_cache_size();
        assert!(m.cache_size_is_stale());
        assert_eq!(*m.cache_size_gen.lock().unwrap(), 1);
    }
}
