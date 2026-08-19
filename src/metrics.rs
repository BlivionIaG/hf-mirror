//! Lightweight in-process metrics exposed at `GET /metrics` in Prometheus text
//! format. Counters are plain atomics so recording is cheap and lock-free.

use std::sync::atomic::{AtomicU64, Ordering};

use axum::{extract::State, http::header, response::IntoResponse};

use crate::download::ProxyState;

#[derive(Default)]
pub struct Metrics {
    /// Requests served from the local cache without contacting upstream.
    pub cache_hits: AtomicU64,
    /// Files downloaded from upstream (cache misses).
    pub cache_misses: AtomicU64,
    /// Requests rejected by the whitelist/blacklist.
    pub access_denied: AtomicU64,
    /// Chunk manifests built/served by the swarm tracker.
    pub swarm_manifests: AtomicU64,
    /// Chunks served by the master seed.
    pub swarm_chunks_served: AtomicU64,
    /// Peer announcements received by the tracker.
    pub swarm_announces: AtomicU64,
}

impl Metrics {
    pub fn inc_cache_hits(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_cache_misses(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_access_denied(&self) {
        self.access_denied.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_swarm_manifests(&self) {
        self.swarm_manifests.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_swarm_chunks_served(&self) {
        self.swarm_chunks_served.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_swarm_announces(&self) {
        self.swarm_announces.fetch_add(1, Ordering::Relaxed);
    }

    /// Render all counters in Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        let counters: [(&str, &str, u64); 6] = [
            (
                "hfmirror_cache_hits_total",
                "Requests served from the local cache",
                self.cache_hits.load(Ordering::Relaxed),
            ),
            (
                "hfmirror_cache_misses_total",
                "Files downloaded from upstream (cache misses)",
                self.cache_misses.load(Ordering::Relaxed),
            ),
            (
                "hfmirror_access_denied_total",
                "Requests rejected by access control",
                self.access_denied.load(Ordering::Relaxed),
            ),
            (
                "hfmirror_swarm_manifests_total",
                "Chunk manifests built/served by the swarm tracker",
                self.swarm_manifests.load(Ordering::Relaxed),
            ),
            (
                "hfmirror_swarm_chunks_served_total",
                "Chunks served by the master seed",
                self.swarm_chunks_served.load(Ordering::Relaxed),
            ),
            (
                "hfmirror_swarm_announces_total",
                "Peer announcements received by the tracker",
                self.swarm_announces.load(Ordering::Relaxed),
            ),
        ];

        let mut out = String::new();
        for (name, help, value) in counters {
            out.push_str(&format!("# HELP {name} {help}\n"));
            out.push_str(&format!("# TYPE {name} counter\n"));
            out.push_str(&format!("{name} {value}\n"));
        }
        out
    }
}

/// `GET /metrics` handler.
pub async fn metrics_handler(State(state): State<ProxyState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        state.metrics.render_prometheus(),
    )
}
