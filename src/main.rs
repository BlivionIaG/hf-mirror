use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing::{error, info};

mod access;
mod config;
mod download;
mod proxy;

use config::Config;

#[derive(Parser)]
#[command(name = "hf-mirror")]
#[command(about = "A simple transparent proxy/cache for Hugging Face")]
#[command(version = "0.1.0")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Serve {
        #[arg(long)]
        listen: Option<SocketAddr>,
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        #[arg(long)]
        upstream: Option<String>,
        #[arg(long, default_value = "/etc/hf-mirror/config.toml")]
        config: PathBuf,
        #[arg(long, help = "Proxy mode: don't store files locally, stream directly from upstream", action = clap::ArgAction::SetTrue)]
        passthrough: bool,
    },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Serve {
            listen,
            cache_dir,
            upstream,
            config: config_path,
            passthrough,
        } => {
            let mut config = match Config::load(&config_path) {
                Ok(config) => config,
                Err(e) => {
                    error!("Failed to load config from {:?}: {}", config_path, e);
                    std::process::exit(1);
                }
            };

            // CLI flags override config file values
            if let Some(listen) = listen {
                config.listen = listen;
            }
            if let Some(cache_dir) = cache_dir {
                config.cache_dir = cache_dir;
            }
            if let Some(upstream) = upstream {
                config.upstream = upstream;
            }
            if passthrough {
                config.passthrough = true;
            }

            info!("Starting hf-mirror server on {}", config.listen);

            if config.passthrough {
                info!("Running in PASSTHROUGH mode (no local caching)");
            }

            info!("Whitelist: {:?}", config.access.whitelist);
            info!("Blacklist: {:?}", config.access.blacklist);

            if let Err(e) = run_server(config).await {
                error!("Server error: {}", e);
                std::process::exit(1);
            }
        }
    }
}

async fn run_server(config: Config) -> anyhow::Result<()> {
    let app = proxy::router(config.clone())?;

    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    info!("Server listening on {}", config.listen);
    info!("Upstream: {}", config.upstream);
    info!("Cache dir: {:?}", config.cache_dir);

    axum::serve(listener, app).await?;
    Ok(())
}
