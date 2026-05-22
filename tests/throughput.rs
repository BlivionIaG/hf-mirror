use std::time::Instant;

mod common;

#[tokio::test]
async fn test_throughput_local_file() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir.clone()).await;
    let client = reqwest::Client::new();

    let test_sizes = vec![
        ("1KB", 1024usize),
        ("1MB", 1024 * 1024),
        ("10MB", 10 * 1024 * 1024),
    ];

    for (name, size) in test_sizes {
        let test_data = vec![0u8; size];
        common::setup_cached_file(&cache_dir, "test/repo", "test.bin", &test_data);

        let url = format!("http://{}/test/repo/resolve/main/test.bin", addr);

        let start = Instant::now();
        let resp = client.get(&url).send().await.unwrap();
        assert_eq!(resp.status(), 200);

        let bytes = resp.bytes().await.unwrap();
        let elapsed = start.elapsed();

        let throughput_mbps = (bytes.len() as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();

        println!(
            "Throughput test [{}]: {} bytes in {:?} = {:.2} MB/s",
            name,
            bytes.len(),
            elapsed,
            throughput_mbps
        );

        assert_eq!(bytes.len(), size, "Downloaded size mismatch for {}", name);
        assert!(throughput_mbps > 0.0, "Throughput should be positive");

        std::fs::remove_dir_all(cache_dir.join("models--test--repo")).unwrap();
    }
}

#[tokio::test]
async fn test_throughput_repeated_cache_reads() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir.clone()).await;
    let client = reqwest::Client::new();

    let test_data = vec![0u8; 1024 * 1024];
    common::setup_cached_file(&cache_dir, "test/repo", "test.bin", &test_data);

    let url = format!("http://{}/test/repo/resolve/main/test.bin", addr);
    let mut throughputs = Vec::new();

    for i in 0..3 {
        let start = Instant::now();
        let resp = client.get(&url).send().await.unwrap();
        assert_eq!(resp.status(), 200);

        let bytes = resp.bytes().await.unwrap();
        let elapsed = start.elapsed();

        let throughput_mbps = (bytes.len() as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        throughputs.push(throughput_mbps);

        println!(
            "Cache test run {}: {:?} = {:.2} MB/s",
            i, elapsed, throughput_mbps
        );
    }

    let avg_throughput = throughputs.iter().sum::<f64>() / throughputs.len() as f64;
    println!("Average cache throughput: {:.2} MB/s", avg_throughput);

    assert!(
        avg_throughput > 0.0,
        "Average throughput should be positive"
    );
}
