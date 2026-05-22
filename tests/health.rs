use std::time::{Duration, Instant};

mod common;

#[tokio::test]
async fn test_health_endpoint() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let start = Instant::now();
    let response = client
        .get(format!("http://{}/health", addr))
        .send()
        .await
        .unwrap();
    let elapsed = start.elapsed();

    assert!(response.status().is_success());

    let body = response.bytes().await.unwrap();
    let body_str = String::from_utf8_lossy(&body);
    assert!(body_str.contains("ok"));

    println!("Health check latency: {:?}", elapsed);
    assert!(
        elapsed < Duration::from_secs(1),
        "Health check took too long: {:?}",
        elapsed
    );

    let requests = 10;
    let start = Instant::now();

    for _ in 0..requests {
        let response = client
            .get(format!("http://{}/health", addr))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
    }

    let total_elapsed = start.elapsed();
    let avg_latency = total_elapsed / requests;
    let throughput = requests as f64 / total_elapsed.as_secs_f64();

    println!("Throughput test results:");
    println!("  Total time: {:?}", total_elapsed);
    println!("  Average latency: {:?}", avg_latency);
    println!("  Throughput: {:.2} requests/sec", throughput);

    assert!(
        avg_latency < Duration::from_millis(100),
        "Average latency too high: {:?}",
        avg_latency
    );
    assert!(
        throughput > 5.0,
        "Throughput too low: {:.2} req/s",
        throughput
    );
}

#[tokio::test]
async fn test_root_endpoint() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{}/", addr))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());

    let body = response.bytes().await.unwrap();
    let body_str = String::from_utf8_lossy(&body);
    assert!(body_str.contains("ok"));
}

#[tokio::test]
async fn test_ready_endpoint() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{}/ready", addr))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());

    let body = response.bytes().await.unwrap();
    let body_str = String::from_utf8_lossy(&body);
    assert!(body_str.contains("ready"));
}

#[tokio::test]
async fn test_live_endpoint() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{}/live", addr))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());

    let body = response.bytes().await.unwrap();
    let body_str = String::from_utf8_lossy(&body);
    assert!(body_str.contains("alive"));
}
