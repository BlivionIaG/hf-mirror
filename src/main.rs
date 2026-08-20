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
mod quant;
mod scores;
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
        #[arg(long, help = "Annotate results with Intelligence/Agentic scores")]
        scores: bool,
        #[arg(long, help = "API key for scores (or set ARTIFICIAL_ANALYSIS_API_KEY)")]
        api_key: Option<String>,
        #[arg(long, help = "Override the Artificial Analysis base URL (for testing)")]
        scores_url: Option<String>,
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
    /// Show model Intelligence + Agentic scores (data: Artificial Analysis).
    Scores {
        #[arg(long, help = "Hugging Face repo id to match (heuristic by name)")]
        repo: Option<String>,
        #[arg(
            long,
            help = "Free-text query; lists matching models ranked by intelligence"
        )]
        query: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
        #[arg(long, help = "Print results as JSON")]
        json: bool,
        #[arg(long, help = "API key (or set ARTIFICIAL_ANALYSIS_API_KEY)")]
        api_key: Option<String>,
        #[arg(long, help = "Override the Artificial Analysis base URL (for testing)")]
        scores_url: Option<String>,
    },
    /// List quantizations available for a model (GGUF levels, AWQ/GPTQ/EXL2).
    Quants {
        #[arg(long)]
        master: String,
        #[arg(long)]
        repo: String,
        #[arg(long)]
        repo_type: Option<String>,
        #[arg(long)]
        revision: Option<String>,
        #[arg(long, help = "Filter by format: gguf | awq | gptq | exl2")]
        format: Option<String>,
        #[arg(long, help = "Print results as JSON")]
        json: bool,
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
            scores,
            api_key,
            scores_url,
        } => {
            if scores {
                let key = api_key
                    .or_else(|| std::env::var(scores::API_KEY_ENV).ok())
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "missing API key: pass --api-key or set {} (add it in the Secrets panel)",
                            scores::API_KEY_ENV
                        )
                    })?;
                let base = scores_url.unwrap_or_else(|| scores::DEFAULT_BASE_URL.to_string());
                let results =
                    client::search_with_scores(&master, &query, limit, local_only, &base, &key)
                        .await?;
                let fmt = |v: Option<f64>| {
                    v.map(|x| format!("{x:.1}"))
                        .unwrap_or_else(|| "-".to_string())
                };
                println!("intelligence\tagentic\trepo");
                for r in &results {
                    println!("{}\t{}\t{}", fmt(r.intelligence), fmt(r.agentic), r.repo);
                }
                println!("({} results) {}", results.len(), scores::ATTRIBUTION);
            } else {
                let ids = client::search(&master, &query, limit, local_only).await?;
                for id in &ids {
                    println!("{id}");
                }
                println!("({} results)", ids.len());
            }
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
        ClientCommands::Scores {
            repo,
            query,
            limit,
            json,
            api_key,
            scores_url,
        } => {
            run_scores(repo, query, limit, json, api_key, scores_url).await?;
        }
        ClientCommands::Quants {
            master,
            repo,
            repo_type,
            revision,
            format,
            json,
        } => {
            let repo_type = repo_type.unwrap_or_else(|| "model".to_string());
            let revision = revision.unwrap_or_else(|| "main".to_string());
            let mut quants = client::find_quants(&master, &repo, &repo_type, &revision).await?;
            if let Some(fmt) = format.as_deref() {
                quants.retain(|q| q.format == fmt);
            }
            if json {
                println!("{}", serde_json::to_string_pretty(&quants)?);
            } else {
                for q in &quants {
                    let size = q
                        .size
                        .map(|s| format!("{:.1} MiB", s as f64 / (1024.0 * 1024.0)))
                        .unwrap_or_else(|| "?".to_string());
                    println!(
                        "{}\t{}\t{}\t{}",
                        q.format,
                        q.label.as_deref().unwrap_or("-"),
                        size,
                        q.file
                    );
                }
                println!("({} quant files)", quants.len());
            }
        }
    }
    Ok(())
}

async fn run_scores(
    repo: Option<String>,
    query: Option<String>,
    limit: u32,
    json: bool,
    api_key: Option<String>,
    scores_url: Option<String>,
) -> anyhow::Result<()> {
    if repo.is_none() && query.is_none() {
        return Err(anyhow::anyhow!("provide --repo or --query"));
    }
    let key = api_key
        .or_else(|| std::env::var(scores::API_KEY_ENV).ok())
        .filter(|k| !k.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "missing API key: pass --api-key or set {} (add it in the Secrets panel)",
                scores::API_KEY_ENV
            )
        })?;
    let base = scores_url.unwrap_or_else(|| scores::DEFAULT_BASE_URL.to_string());

    let models = scores::fetch_scores(&base, &key).await?;

    let selected: Vec<scores::ModelScore> = if let Some(repo) = repo {
        let q = scores::query_from_repo(&repo);
        match scores::match_model(&q, &models) {
            Some(m) => vec![m.clone()],
            None => {
                eprintln!("no scored model matched '{repo}' (tried '{q}')");
                Vec::new()
            }
        }
    } else {
        scores::search_ranked(&query.unwrap_or_default(), &models, limit as usize)
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&selected)?);
    } else {
        let fmt = |v: Option<f64>| {
            v.map(|x| format!("{x:.1}"))
                .unwrap_or_else(|| "-".to_string())
        };
        println!("intelligence\tagentic\tcoding\tmodel");
        for m in &selected {
            println!(
                "{}\t{}\t{}\t{} ({})",
                fmt(m.intelligence),
                fmt(m.agentic),
                fmt(m.coding),
                m.name,
                m.creator.as_deref().unwrap_or("?")
            );
        }
        println!("({} models) {}", selected.len(), scores::ATTRIBUTION);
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
