use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::sleep;

use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get},
    Router,
};

use hf_mirror::config::{AccessConfig, Config, SwarmConfig};
use hf_mirror::proxy::router;

#[allow(dead_code)]
pub async fn spawn_test_server(cache_dir: std::path::PathBuf) -> SocketAddr {
    spawn_test_server_with_access(cache_dir, vec![], vec![]).await
}

#[allow(dead_code)]
pub async fn spawn_test_server_with_access(
    cache_dir: std::path::PathBuf,
    whitelist: Vec<String>,
    blacklist: Vec<String>,
) -> SocketAddr {
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        cache_dir,
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist,
            blacklist,
        },
        passthrough: false,
        swarm: SwarmConfig::default(),
    };

    spawn_with_config(config).await
}

#[allow(dead_code)]
pub async fn spawn_passthrough_server(upstream: String) -> SocketAddr {
    let config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        cache_dir: std::path::PathBuf::from("/tmp/hf-mirror-passthrough-unused"),
        upstream,
        access: AccessConfig {
            whitelist: vec![],
            blacklist: vec![],
        },
        passthrough: true,
        swarm: SwarmConfig::default(),
    };

    spawn_with_config(config).await
}

async fn spawn_with_config(config: Config) -> SocketAddr {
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

    spawn_with_config(config).await
}

/// Spawn a mock Artificial Analysis API returning `body` for the LLMs endpoint.
#[allow(dead_code)]
pub async fn spawn_mock_scores(body: serde_json::Value) -> SocketAddr {
    async fn handler(
        State(body): State<std::sync::Arc<serde_json::Value>>,
    ) -> axum::Json<serde_json::Value> {
        axum::Json((*body).clone())
    }
    let app = Router::new()
        .route("/api/v2/data/llms/models", get(handler))
        .with_state(std::sync::Arc::new(body));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    sleep(Duration::from_millis(50)).await;
    addr
}

/// Spawn a mock Hugging Face API that returns `body` for any `/api/*` path.
/// Used to test repo/tree parsing (e.g. quant discovery) without the network.
#[allow(dead_code)]
pub async fn spawn_mock_hf_api(body: serde_json::Value) -> SocketAddr {
    async fn handler(
        State(body): State<std::sync::Arc<serde_json::Value>>,
    ) -> axum::response::Json<serde_json::Value> {
        axum::response::Json((*body).clone())
    }
    let app = Router::new()
        .route("/api/{*rest}", get(handler))
        .with_state(std::sync::Arc::new(body));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    sleep(Duration::from_millis(50)).await;
    addr
}

/// Spawn a "peer" that accepts chunk requests but never responds (hangs).
/// Used to verify per-chunk timeout + failover to another source.
#[allow(dead_code)]
pub async fn spawn_hanging_peer() -> SocketAddr {
    async fn hang() -> &'static str {
        tokio::time::sleep(Duration::from_secs(60)).await;
        "ok"
    }
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/_swarm/chunk", get(hang));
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

/// Spawn a minimal in-process "upstream" that serves `body` for any path and
/// honors single `bytes=start-end` range requests. Used to test passthrough
/// mode without reaching the real Hugging Face Hub.
#[allow(dead_code)]
pub async fn spawn_mock_upstream(body: Vec<u8>) -> SocketAddr {
    let app = Router::new()
        .route("/{*path}", any(mock_upstream_handler))
        .with_state(std::sync::Arc::new(body));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    sleep(Duration::from_millis(50)).await;
    addr
}

async fn mock_upstream_handler(
    State(body): State<std::sync::Arc<Vec<u8>>>,
    headers: HeaderMap,
) -> Response {
    let total = body.len() as u64;

    if let Some(range) = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_bytes_range)
    {
        let (start, end) = range;
        let end = end.min(total.saturating_sub(1));
        if start > end {
            return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
        }
        let slice = body[start as usize..=end as usize].to_vec();
        return Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, slice.len())
            .header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{}", start, end, total),
            )
            .body(Body::from(slice))
            .unwrap();
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, total)
        .body(Body::from((*body).clone()))
        .unwrap()
}

fn parse_bytes_range(range: &str) -> Option<(u64, u64)> {
    let range = range.strip_prefix("bytes=")?;
    let (start, end) = range.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?))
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
