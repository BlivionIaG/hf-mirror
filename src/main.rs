use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use hf_mirror::config::Config;
use tracing::{info, warn};

/// Self-hosted cache/mirror for the Hugging Face Hub.
///
/// Point clients at it with `HF_ENDPOINT=http://<host>:8080`.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Optional TOML config file (see config.example.toml).
    #[arg(long, short, env = "HF_MIRROR_CONFIG", global = true)]
    config: Option<PathBuf>,
    #[arg(long, env = "HF_MIRROR_LISTEN")]
    listen: Option<SocketAddr>,
    /// Serve `/metrics` (and `/health`) on this separate address instead of the main one.
    #[arg(long, env = "HF_MIRROR_METRICS_LISTEN")]
    metrics_listen: Option<SocketAddr>,
    #[arg(long, env = "HF_MIRROR_CACHE_DIR")]
    cache_dir: Option<PathBuf>,
    #[arg(long, env = "HF_MIRROR_UPSTREAM")]
    upstream: Option<String>,
    /// Token for gated/private repos, used when a client doesn't send its own.
    #[arg(long, env = "HF_TOKEN", hide_env_values = true)]
    hf_token: Option<String>,
    /// Enables the admin API (/_mirror/*) and MCP endpoint (/mcp), protected by this token.
    #[arg(long, env = "HF_MIRROR_ADMIN_TOKEN", hide_env_values = true)]
    admin_token: Option<String>,
    /// Extra host names clients use to reach the mirror (comma-separated), e.g. `hf.example.com`.
    #[arg(long, env = "HF_MIRROR_ALLOWED_HOSTS", value_delimiter = ',')]
    allowed_hosts: Vec<String>,
    /// Evict least recently used, unpinned files past this size (e.g. `2TB`).
    #[arg(long, env = "HF_MIRROR_MAX_CACHE_SIZE", value_parser = hf_mirror::projects::ByteSize::parse)]
    max_cache_size: Option<hf_mirror::projects::ByteSize>,
    /// Delete unpinned cached files not used for this long (e.g. `30d`), whatever the size.
    #[arg(long, env = "HF_MIRROR_MAX_IDLE", value_parser = hf_mirror::config::Age::parse)]
    max_idle: Option<hf_mirror::config::Age>,
    /// Serve XET files chunk by chunk to hf_xet clients, caching deduplicated chunks
    /// (enabled by default; pass `--xet=false`, `--no-xet`, or `HF_MIRROR_XET=false` to disable).
    #[arg(
        long,
        env = "HF_MIRROR_XET",
        num_args = 0..=1,
        default_missing_value = "true",
        overrides_with = "no_xet"
    )]
    xet: Option<bool>,
    /// Disable the chunk-level XET cache and serve all files whole over HTTP.
    #[arg(long, overrides_with = "xet")]
    no_xet: bool,
    /// With XET on, serve plain HTTP downloads of XET files from the chunk cache instead of
    /// keeping a second, whole copy in blobs/.
    #[arg(
        long,
        env = "HF_MIRROR_XET_HTTP_FROM_CHUNKS",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    xet_http_from_chunks: Option<bool>,
    /// URL clients use to reach the mirror (for XET URLs), e.g. https://hf.example.com.
    #[arg(long, env = "HF_MIRROR_PUBLIC_URL")]
    public_url: Option<String>,
    /// Serve only from cache, never contact upstream.
    #[arg(long, env = "HF_MIRROR_OFFLINE")]
    offline: bool,
    /// Where replication projects keep their pinned files: shared, directories or datasets.
    #[arg(long, env = "HF_MIRROR_PROJECT_STORAGE", value_enum)]
    project_storage: Option<hf_mirror::config::ProjectStorage>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Host-side ZFS helper (run on the machine that owns the pool, not in the container):
    /// one dataset per replication project, with its quota, and snapshots after each sync.
    Zfs(hf_mirror::zfs::ZfsArgs),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `RUST_LOG` as `level` or `target=level,...` (e.g. `hf_mirror=debug,info`).
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|v| v.parse::<tracing_subscriber::filter::Targets>().ok())
        .unwrap_or_else(|| {
            tracing_subscriber::filter::Targets::new()
                .with_target("hf_mirror", tracing::Level::INFO)
        });
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(filter)
        .init();

    let cli = Cli::parse();
    let mut config = match &cli.config {
        Some(path) => Config::load(path)?,
        None => Config::default(),
    };
    if let Some(Command::Zfs(args)) = cli.command {
        return hf_mirror::zfs::run(&args, &config);
    }
    if let Some(v) = cli.project_storage {
        config.project_storage = v;
    }
    if let Some(v) = cli.listen {
        config.listen = v;
    }
    if cli.metrics_listen.is_some() {
        config.metrics_listen = cli.metrics_listen;
    }
    if let Some(v) = cli.cache_dir {
        config.cache_dir = v;
    }
    if let Some(v) = cli.upstream {
        config.upstream = v.trim_end_matches('/').to_string();
    }
    if cli.hf_token.is_some() {
        config.hf_token = cli.hf_token;
    }
    config.offline |= cli.offline;
    if cli.max_cache_size.is_some() {
        config.max_cache_size = cli.max_cache_size;
    }
    if cli.max_idle.is_some() {
        config.max_idle = cli.max_idle;
    }
    if let Some(idle) = config.max_idle {
        if idle.0 < hf_mirror::evict::MIN_IDLE {
            anyhow::bail!(
                "max_idle must be at least {} minutes",
                hf_mirror::evict::MIN_IDLE.as_secs() / 60
            );
        }
    }
    if cli.no_xet {
        config.xet = false;
    } else if let Some(xet) = cli.xet {
        config.xet = xet;
    }
    if let Some(v) = cli.xet_http_from_chunks {
        config.xet_http_from_chunks = v;
    }
    if cli.public_url.is_some() {
        config.public_url = cli.public_url;
    }
    info!(
        "xet chunk cache: {}",
        match (config.xet, config.xet_http_from_chunks) {
            (true, true) => "enabled, also for plain HTTP downloads",
            (true, false) => "enabled",
            (false, _) => "disabled (whole files over HTTP)",
        }
    );
    if config.xet_http_from_chunks && !config.xet {
        tracing::warn!("xet_http_from_chunks has no effect with xet disabled");
    }
    if cli.admin_token.is_some() {
        config.admin_token = cli.admin_token;
    }
    // Like every other flag/env var, replaces the config file's value.
    let hosts: Vec<String> = cli
        .allowed_hosts
        .into_iter()
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .collect();
    if !hosts.is_empty() {
        config.allowed_hosts = hosts;
    }
    match &config.admin_token {
        Some(t) if t.len() < 16 => anyhow::bail!("admin token must be at least 16 characters"),
        Some(_) => info!("admin API (/_mirror) and MCP (/mcp) enabled"),
        None => info!("admin API and MCP disabled (set HF_MIRROR_ADMIN_TOKEN to enable)"),
    }

    info!(
        "hf-mirror {} listening on {}, cache {}, upstream {}{}",
        env!("CARGO_PKG_VERSION"),
        config.listen,
        config.cache_dir.display(),
        config.upstream,
        if config.offline { " (offline)" } else { "" }
    );
    match config.max_cache_size {
        Some(max) => info!(
            "cache size limit: {} bytes (LRU eviction of unpinned files)",
            max.0
        ),
        None => info!("no cache size limit (set HF_MIRROR_MAX_CACHE_SIZE to enable eviction)"),
    }
    if let Some(idle) = config.max_idle {
        info!(
            "idle expiry: unpinned files not used for {} are deleted",
            fmt_age(idle.0)
        );
    }
    info!("project storage: {}", config.project_storage.name());
    if config.access.allow.is_empty() && config.access.deny.is_empty() {
        info!("access control: all repos allowed (no allow/deny rules)");
    } else {
        info!(
            "access control: allow {:?}, deny {:?}",
            config.access.allow, config.access.deny
        );
    }
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let metrics_listener = match config.metrics_listen {
        Some(addr) => {
            info!("metrics (/metrics, /health) on {addr}, not on the main port");
            Some(tokio::net::TcpListener::bind(addr).await?)
        }
        None => None,
    };
    let apps = hf_mirror::server::apps(config)?;
    // One signal handler; both listeners drain in parallel within the same grace period.
    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = stop.send(true);
    });
    let main = serve(listener, apps.main, stopped.clone());
    match (metrics_listener, apps.metrics) {
        (Some(l), Some(app)) => {
            tokio::join!(main, serve(l, app, stopped));
        }
        _ => main.await,
    }
    Ok(())
}

/// Slow clients must send request headers within this (also the idle limit between requests
/// on a kept-alive HTTP/1 connection).
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// On shutdown, in-flight requests get this long to finish (Docker kills after 10 s).
const SHUTDOWN_GRACE: Duration = Duration::from_secs(8);

/// Like `axum::serve`, plus header/idle timeouts and graceful shutdown once `stop` turns true
/// (on SIGTERM/Ctrl-C).
async fn serve(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    use hyper_util::server::conn::auto::Builder;

    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(20));
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    let mut shutdown = std::pin::pin!(stop.wait_for(|stop| *stop));
    loop {
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(conn) => conn,
                Err(e) => {
                    // EMFILE and friends: back off instead of spinning.
                    warn!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            _ = &mut shutdown => break,
        };
        let _ = stream.set_nodelay(true);
        let service = hyper_util::service::TowerToHyperService::new(app.clone());
        let conn = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
        let conn = graceful.watch(conn.into_owned());
        tokio::spawn(async move {
            let _ = conn.await;
        });
    }
    let addr = listener
        .local_addr()
        .map_or_else(|_| "?".to_string(), |a| a.to_string());
    info!("shutting down {addr}: waiting up to {SHUTDOWN_GRACE:?} for in-flight requests");
    drop(listener);
    if tokio::time::timeout(SHUTDOWN_GRACE, graceful.shutdown())
        .await
        .is_err()
    {
        warn!(
            "in-flight requests on {addr} still running after {SHUTDOWN_GRACE:?}, exiting anyway"
        );
    }
}

/// `30d`, `12h`, `90m` or `45s`: the largest unit that divides the duration exactly.
fn fmt_age(d: Duration) -> String {
    let s = d.as_secs();
    for (unit, n) in [("d", 86400), ("h", 3600), ("m", 60)] {
        if s.is_multiple_of(n) {
            return format!("{}{unit}", s / n);
        }
    }
    format!("{s}s")
}

/// Ctrl-C, or SIGTERM (what `docker stop` and systemd send; as PID 1 in a container the
/// process would otherwise ignore it and be killed 10 s later).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!("cannot listen for SIGTERM: {e}");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_xet_flags_override_default_and_can_disable() {
        let cli = Cli::try_parse_from(["hf-mirror"]).unwrap();
        assert_eq!(cli.xet, None);
        assert!(!cli.no_xet);

        let cli = Cli::try_parse_from(["hf-mirror", "--xet"]).unwrap();
        assert_eq!(cli.xet, Some(true));

        let cli = Cli::try_parse_from(["hf-mirror", "--xet=false"]).unwrap();
        assert_eq!(cli.xet, Some(false));

        let cli = Cli::try_parse_from(["hf-mirror", "--no-xet"]).unwrap();
        assert!(cli.no_xet);
    }

    #[test]
    fn cli_xet_http_from_chunks() {
        let cli = Cli::try_parse_from(["hf-mirror"]).unwrap();
        assert_eq!(cli.xet_http_from_chunks, None);
        let cli = Cli::try_parse_from(["hf-mirror", "--xet-http-from-chunks"]).unwrap();
        assert_eq!(cli.xet_http_from_chunks, Some(true));
        let cli = Cli::try_parse_from(["hf-mirror", "--xet-http-from-chunks=false"]).unwrap();
        assert_eq!(cli.xet_http_from_chunks, Some(false));
    }

    #[test]
    fn cli_max_idle() {
        let cli = Cli::try_parse_from(["hf-mirror"]).unwrap();
        assert_eq!(cli.max_idle, None);
        let cli = Cli::try_parse_from(["hf-mirror", "--max-idle", "30d"]).unwrap();
        assert_eq!(cli.max_idle.map(|a| a.0.as_secs()), Some(30 * 86400));
        assert!(Cli::try_parse_from(["hf-mirror", "--max-idle", "30"]).is_err());
        assert_eq!(fmt_age(Duration::from_secs(30 * 86400)), "30d");
        assert_eq!(fmt_age(Duration::from_secs(36 * 3600)), "36h");
        assert_eq!(fmt_age(Duration::from_secs(90)), "90s");
    }

    #[test]
    fn cli_metrics_listen() {
        let cli = Cli::try_parse_from(["hf-mirror"]).unwrap();
        assert_eq!(cli.metrics_listen, None);
        let cli = Cli::try_parse_from(["hf-mirror", "--metrics-listen", "127.0.0.1:9101"]).unwrap();
        assert_eq!(cli.metrics_listen.map(|a| a.port()), Some(9101));
        assert!(Cli::try_parse_from(["hf-mirror", "--metrics-listen", "nope"]).is_err());
    }
}
