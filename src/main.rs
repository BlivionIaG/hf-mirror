use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tracing::{error, info};

mod access;
mod catalog;
mod chunk;
mod client;
mod config;
mod download;
mod metrics;
mod proxy;
mod swarm;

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
    /// Run the mirror server (and swarm tracker/seed when enabled).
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
    /// Client-side commands for swarm downloads and inspection.
    #[command(subcommand)]
    Client(ClientCommands),
}

#[derive(Subcommand)]
enum ClientCommands {
    /// Download a file from the swarm (peers + master seed), verifying shards.
    Get {
        #[arg(long)]
        master: String,
        #[arg(long)]
        repo: String,
        #[arg(long)]
        file: String,
        #[arg(long)]
        repo_type: Option<String>,
        #[arg(long)]
        revision: Option<String>,
        #[arg(long, help = "Local object store directory (also used to re-serve)")]
        store: PathBuf,
        #[arg(long, help = "Optional path to also write the assembled file")]
        out: Option<PathBuf>,
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
        #[arg(long, help = "This node's peer id (enables announcing after download)")]
        self_id: Option<String>,
        #[arg(long, help = "This node's reachable base URL, e.g. http://host:8091")]
        self_addr: Option<String>,
        #[arg(long, help = "Print download stats as JSON (for scripting/tests)")]
        json: bool,
        #[arg(
            long,
            default_value_t = 60,
            help = "Per-chunk fetch timeout in seconds (slow/hung sources fail over)"
        )]
        chunk_timeout_secs: u64,
    },
    /// Run a peer daemon that serves the shards this node holds.
    Daemon {
        #[arg(long)]
        listen: SocketAddr,
        #[arg(long)]
        master: String,
        #[arg(long)]
        store: PathBuf,
        #[arg(
            long,
            help = "Reachable base URL to advertise (default: http://<listen>)"
        )]
        advertise: Option<String>,
    },
    /// List what a mirror currently has in its cache.
    Catalog {
        #[arg(long)]
        master: String,
    },
    /// Search models: local cache matches first, blended with Hugging Face.
    Search {
        #[arg(long)]
        master: String,
        #[arg(long)]
        query: String,
        #[arg(long, default_value_t = 20)]
        limit: u32,
        #[arg(long, help = "Only search the mirror's local catalog (offline)")]
        local_only: bool,
    },
    /// Typeahead autocomplete for repo ids (ranked: exact, prefix, substring).
    Autocomplete {
        #[arg(long)]
        master: String,
        #[arg(long)]
        query: String,
        #[arg(long, default_value_t = 10)]
        limit: u32,
        #[arg(long, help = "Only use the mirror's local catalog (offline)")]
        local_only: bool,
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
        Commands::Client(cmd) => {
            if let Err(e) = run_client(cmd).await {
                error!("Client error: {}", e);
                std::process::exit(1);
            }
        }
    }
}

async fn run_client(cmd: ClientCommands) -> anyhow::Result<()> {
    match cmd {
        ClientCommands::Get {
            master,
            repo,
            file,
            repo_type,
            revision,
            store,
            out,
            concurrency,
            self_id,
            self_addr,
            json,
            chunk_timeout_secs,
        } => {
            let params = client::FileParams::new(repo, file, repo_type, revision);
            let stats = client::swarm_get(client::SwarmGetOptions {
                master,
                params,
                store,
                out,
                concurrency,
                self_id,
                self_addr,
                chunk_timeout: Duration::from_secs(chunk_timeout_secs),
            })
            .await?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "total_chunks": stats.total_chunks,
                        "total_bytes": stats.total_bytes,
                        "already_present": stats.already_present,
                        "per_source": stats.per_source,
                    })
                );
            } else {
                info!(
                    "Downloaded {} chunks ({} bytes), {} already present",
                    stats.total_chunks, stats.total_bytes, stats.already_present
                );
                for (source, count) in &stats.per_source {
                    info!("  from {}: {} chunks", source, count);
                }
                println!(
                    "OK: {} chunks, {} bytes; already_present={}; sources: {:?}",
                    stats.total_chunks, stats.total_bytes, stats.already_present, stats.per_source
                );
            }
        }
        ClientCommands::Daemon {
            listen,
            master,
            store,
            advertise,
        } => {
            let advertise = advertise.unwrap_or_else(|| format!("http://{}", listen));
            client::run_daemon(listen, advertise, master, store).await?;
        }
        ClientCommands::Catalog { master } => {
            let files = client::fetch_catalog(&master).await?;
            for f in &files {
                println!(
                    "{}\t{}\t{}\t{}\t{} bytes",
                    f.repo_type, f.repo, f.revision, f.file, f.size
                );
            }
            println!("({} files)", files.len());
        }
        ClientCommands::Search {
            master,
            query,
            limit,
            local_only,
        } => {
            let ids = client::search(&master, &query, limit, local_only).await?;
            for id in &ids {
                println!("{id}");
            }
            println!("({} results)", ids.len());
        }
        ClientCommands::Autocomplete {
            master,
            query,
            limit,
            local_only,
        } => {
            let ids = client::autocomplete(&master, &query, limit, local_only).await?;
            for id in &ids {
                println!("{id}");
            }
            println!("({} suggestions)", ids.len());
        }
    }
    Ok(())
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
