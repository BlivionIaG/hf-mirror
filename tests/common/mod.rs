use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::sleep;

use hf_mirror::config::{AccessConfig, Config, SwarmConfig};
use hf_mirror::proxy::router;

#[allow(dead_code)]
pub async fn spawn_test_server(cache_dir: std::path::PathBuf) -> SocketAddr {
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        cache_dir,
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist: vec![],
            blacklist: vec![],
        },
        passthrough: false,
        swarm: SwarmConfig::default(),
    };

    let app = router(config).expect("Failed to create router");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    sleep(Duration::from_millis(50)).await;
    addr
}

/// Spawn a master with the swarm tracker/seed enabled. `regen_from_upstream` is
/// off so tests never touch the network; seed files with `setup_cached_file`.
#[allow(dead_code)]
pub async fn spawn_master_with_swarm(cache_dir: PathBuf, chunk_size: u32) -> SocketAddr {
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        cache_dir,
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist: vec![],
            blacklist: vec![],
        },
        passthrough: false,
        swarm: SwarmConfig {
            enabled: true,
            chunk_size,
            regen_from_upstream: false,
        },
    };

    let app = router(config).expect("Failed to create router");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    sleep(Duration::from_millis(50)).await;
    addr
}

/// Spawn a client peer daemon serving whatever is in `store`.
#[allow(dead_code)]
pub async fn spawn_peer_daemon(store: PathBuf) -> SocketAddr {
    let app = hf_mirror::client::daemon_router(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    sleep(Duration::from_millis(50)).await;
    addr
}

#[allow(dead_code)]
pub fn setup_cached_file(cache_dir: &std::path::Path, repo: &str, file: &str, data: &[u8]) {
    let repo_dir = cache_dir.join(format!("models--{}", repo.replace('/', "--")));
    let snapshot_dir = repo_dir.join("snapshots").join("main");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::write(snapshot_dir.join(file), data).unwrap();

    let refs_dir = repo_dir.join("refs");
    std::fs::create_dir_all(&refs_dir).unwrap();
    std::fs::write(refs_dir.join("main"), "main").unwrap();
}
