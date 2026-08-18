mod common;

use hf_mirror::chunk::Manifest;
use hf_mirror::client::{swarm_get, FileParams, SwarmGetOptions};
use hf_mirror::swarm::PeerInfo;

fn patterned(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 251) as u8).collect()
}

fn manifest_url(master: std::net::SocketAddr, repo: &str, file: &str) -> String {
    format!(
        "http://{}/_swarm/manifest?repo={}&file={}",
        master, repo, file
    )
}

#[tokio::test]
async fn manifest_and_chunk_served_by_master() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000);
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);

    let master = common::spawn_master_with_swarm(cache, 256).await;
    let client = reqwest::Client::new();

    let manifest: Manifest = client
        .get(manifest_url(master, "org/model", "weights.bin"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(manifest.size, 1000);
    assert_eq!(manifest.chunks.len(), 4);
    assert_eq!(manifest.chunk_size, 256);
    assert_eq!(manifest.repo, "org/model");

    // Fetch each chunk from the master seed and reassemble.
    let mut reassembled = Vec::new();
    for c in &manifest.chunks {
        let resp = client
            .get(format!(
                "http://{}/_swarm/chunk?repo=org/model&file=weights.bin&index={}",
                master, c.index
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert!(resp.headers().get("x-chunk-hash").is_some());
        reassembled.extend_from_slice(&resp.bytes().await.unwrap());
    }
    assert_eq!(reassembled, data);
}

#[tokio::test]
async fn announce_and_peers_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    common::setup_cached_file(&cache, "org/model", "f.bin", &patterned(100));
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let client = reqwest::Client::new();

    let announce_url = format!(
        "http://{}/_swarm/announce?repo=org/model&file=f.bin",
        master
    );
    let resp = client
        .post(&announce_url)
        .json(&serde_json::json!({
            "peer_id": "peerA",
            "addr": "http://127.0.0.1:9999",
            "have": [0u32],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let peers: Vec<PeerInfo> = client
        .get(format!(
            "http://{}/_swarm/peers?repo=org/model&file=f.bin",
            master
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].peer_id, "peerA");
    assert_eq!(peers[0].have, vec![0]);

    // Excluding the announcing peer yields an empty list.
    let excluded: Vec<PeerInfo> = client
        .get(format!(
            "http://{}/_swarm/peers?repo=org/model&file=f.bin&exclude=peerA",
            master
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(excluded.is_empty());
}

#[tokio::test]
async fn catalog_lists_cached_files() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    common::setup_cached_file(&cache, "org/model", "config.json", b"abc");
    common::setup_cached_file(&cache, "org/other", "weights.bin", &patterned(50));

    let master = common::spawn_master_with_swarm(cache, 256).await;
    let client = reqwest::Client::new();

    let files: Vec<serde_json::Value> = client
        .get(format!("http://{}/_hf/catalog", master))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(files.len(), 2);
    let repos: Vec<&str> = files.iter().map(|f| f["repo"].as_str().unwrap()).collect();
    assert!(repos.contains(&"org/model"));
    assert!(repos.contains(&"org/other"));
}

// End-to-end: a downloader pulls shards from BOTH a peer and the master seed.
#[tokio::test]
async fn swarm_get_distributes_across_peer_and_master() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000); // 4 chunks at 256 bytes
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);

    // Node A downloads the whole file from the master into its own store.
    let store_a = temp.path().join("store_a");
    let params = FileParams::new(
        "org/model".to_string(),
        "weights.bin".to_string(),
        None,
        None,
    );
    let stats_a = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params: params.clone(),
        store: store_a.clone(),
        out: None,
        concurrency: 4,
        self_id: None,
        self_addr: None,
    })
    .await
    .unwrap();
    assert_eq!(stats_a.total_chunks, 4);
    assert_eq!(*stats_a.per_source.get("master").unwrap(), 4);

    // A starts serving as a peer and announces to the master.
    let peer_a = common::spawn_peer_daemon(store_a.clone()).await;
    let peer_a_url = format!("http://{}", peer_a);
    let client = reqwest::Client::new();
    client
        .post(format!(
            "http://{}/_swarm/announce?repo=org/model&file=weights.bin",
            master
        ))
        .json(&serde_json::json!({
            "peer_id": peer_a_url,
            "addr": peer_a_url,
            "have": [0u32, 1, 2, 3],
        }))
        .send()
        .await
        .unwrap();

    // Node B downloads: chunks should come from BOTH peer A and the master.
    let store_b = temp.path().join("store_b");
    let out_b = temp.path().join("out_b.bin");
    let stats_b = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params,
        store: store_b.clone(),
        out: Some(out_b.clone()),
        concurrency: 4,
        self_id: Some("peerB".to_string()),
        self_addr: None,
    })
    .await
    .unwrap();

    assert_eq!(stats_b.total_chunks, 4);
    // Multi-source: peer A contributed at least one chunk, and so did the master.
    let from_peer = stats_b.per_source.get(&peer_a_url).copied().unwrap_or(0);
    let from_master = stats_b.per_source.get("master").copied().unwrap_or(0);
    assert!(
        from_peer > 0,
        "expected some chunks from peer A, stats: {:?}",
        stats_b.per_source
    );
    assert!(
        from_master > 0,
        "expected some chunks from master, stats: {:?}",
        stats_b.per_source
    );
    assert_eq!(from_peer + from_master, 4);

    // The reassembled file must match the original byte-for-byte.
    let assembled = std::fs::read(&out_b).unwrap();
    assert_eq!(assembled, data);
}
