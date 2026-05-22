use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::sleep;

use hf_mirror::config::{AccessConfig, Config};
use hf_mirror::proxy::router;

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
