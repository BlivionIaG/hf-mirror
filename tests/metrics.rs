mod common;

fn metric_value(body: &str, name: &str) -> u64 {
    for line in body.lines() {
        if line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix(name) {
            if let Ok(v) = rest.trim().parse::<u64>() {
                return v;
            }
        }
    }
    panic!("metric {name} not found in:\n{body}");
}

async fn get_metrics(addr: std::net::SocketAddr) -> String {
    reqwest::Client::new()
        .get(format!("http://{}/metrics", addr))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

#[tokio::test]
async fn metrics_track_cache_hits_and_swarm_activity() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let client = reqwest::Client::new();

    // Baseline.
    let before = get_metrics(master).await;
    assert_eq!(metric_value(&before, "hfmirror_cache_hits_total"), 0);
    assert_eq!(metric_value(&before, "hfmirror_swarm_manifests_total"), 0);

    // Cache hit via the download endpoint.
    let dl = client
        .get(format!(
            "http://{}/_hf/download?repo=org/model&file=weights.bin",
            master
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(dl.status(), 200);

    // Swarm activity: manifest + chunk + announce.
    client
        .get(format!(
            "http://{}/_swarm/manifest?repo=org/model&file=weights.bin",
            master
        ))
        .send()
        .await
        .unwrap();
    client
        .get(format!(
            "http://{}/_swarm/chunk?repo=org/model&file=weights.bin&index=0",
            master
        ))
        .send()
        .await
        .unwrap();
    client
        .post(format!(
            "http://{}/_swarm/announce?repo=org/model&file=weights.bin",
            master
        ))
        .json(&serde_json::json!({"peer_id":"p","addr":"http://x","have":[0u32]}))
        .send()
        .await
        .unwrap();

    let after = get_metrics(master).await;
    assert!(
        metric_value(&after, "hfmirror_cache_hits_total") >= 1,
        "cache hits should increase"
    );
    assert!(metric_value(&after, "hfmirror_swarm_manifests_total") >= 1);
    assert!(metric_value(&after, "hfmirror_swarm_chunks_served_total") >= 1);
    assert!(metric_value(&after, "hfmirror_swarm_announces_total") >= 1);
}

#[tokio::test]
async fn metrics_track_access_denied() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let addr =
        common::spawn_test_server_with_access(cache, vec!["allowed/*".to_string()], vec![]).await;
    let client = reqwest::Client::new();

    // A denied request bumps the counter.
    let resp = client
        .get(format!(
            "http://{}/blocked/repo/resolve/main/file.bin",
            addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    let body = get_metrics(addr).await;
    assert!(
        metric_value(&body, "hfmirror_access_denied_total") >= 1,
        "access denied should increase, got:\n{body}"
    );
}
