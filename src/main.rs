use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use hf_mirror::config::Config;
use tracing::info;

/// Self-hosted cache/mirror for the Hugging Face Hub.
///
/// Point clients at it with `HF_ENDPOINT=http://<host>:8080`.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Optional TOML config file (see config.example.toml).
    #[arg(long, short, env = "HF_MIRROR_CONFIG")]
    config: Option<PathBuf>,
    #[arg(long, env = "HF_MIRROR_LISTEN")]
    listen: Option<SocketAddr>,
    #[arg(long, env = "HF_MIRROR_CACHE_DIR")]
    cache_dir: Option<PathBuf>,
    #[arg(long, env = "HF_MIRROR_UPSTREAM")]
    upstream: Option<String>,
    /// Token for gated/private repos, used when a client doesn't send its own.
    #[arg(long, env = "HF_TOKEN", hide_env_values = true)]
    hf_token: Option<String>,
    /// Serve only from cache, never contact upstream.
    #[arg(long, env = "HF_MIRROR_OFFLINE")]
    offline: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "hf_mirror=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let mut config = match &cli.config {
        Some(path) => Config::load(path)?,
        None => Config::default(),
    };
    if let Some(v) = cli.listen {
        config.listen = v;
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

    info!(
        "hf-mirror {} listening on {}, cache {}, upstream {}{}",
        env!("CARGO_PKG_VERSION"),
        config.listen,
        config.cache_dir.display(),
        config.upstream,
        if config.offline { " (offline)" } else { "" }
    );
    if config.access.allow.is_empty() && config.access.deny.is_empty() {
        info!("access control: all repos allowed (no allow/deny rules)");
    } else {
        info!(
            "access control: allow {:?}, deny {:?}",
            config.access.allow, config.access.deny
        );
    }
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let app = hf_mirror::server::router(config)?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
