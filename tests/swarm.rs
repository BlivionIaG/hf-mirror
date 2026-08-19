mod common;

use hf_mirror::chunk::Manifest;
use hf_mirror::client::{
    announce_local, autocomplete, seed_object, swarm_get, FileParams, SwarmGetOptions,
};
use hf_mirror::swarm::PeerInfo;

fn patterned(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 251) as u8).collect()
}

fn chunk_bytes(data: &[u8], m: &Manifest, index: u32) -> Vec<u8> {
    let c = &m.chunks[index as usize];
    data[c.offset as usize..c.offset as usize + c.size as usize].to_vec()
}

async fn fetch_manifest_for(master: std::net::SocketAddr, repo: &str, file: &str) -> Manifest {
    reqwest::Client::new()
        .get(manifest_url(master, repo, file))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn model_params(repo: &str, file: &str) -> FileParams {
    FileParams::new(repo.to_string(), file.to_string(), None, None)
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

// End-to-end: when a peer holds the whole file, the downloader offloads the
// master entirely and pulls every chunk from the peer.
#[tokio::test]
async fn swarm_get_prefers_peers_over_master() {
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
        chunk_timeout: std::time::Duration::from_secs(300),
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
        chunk_timeout: std::time::Duration::from_secs(300),
    })
    .await
    .unwrap();

    assert_eq!(stats_b.total_chunks, 4);
    // Peer A holds everything, so it serves all 4 chunks and the master is offloaded.
    assert_eq!(stats_b.per_source.get(&peer_a_url).copied().unwrap_or(0), 4);
    assert_eq!(stats_b.per_source.get("master").copied().unwrap_or(0), 0);

    // The reassembled file must match the original byte-for-byte.
    let assembled = std::fs::read(&out_b).unwrap();
    assert_eq!(assembled, data);
}

// End-to-end: the master seed fills chunks that no peer holds (fallback).
#[tokio::test]
async fn swarm_get_falls_back_to_master_for_missing_chunks() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000);
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);
    let manifest = fetch_manifest_for(master, "org/model", "weights.bin").await;

    // Peer A holds only the first two chunks; nobody holds the last two.
    let store_a = temp.path().join("store_a");
    seed_object(
        &store_a,
        &manifest,
        &[
            (0, chunk_bytes(&data, &manifest, 0)),
            (1, chunk_bytes(&data, &manifest, 1)),
        ],
    )
    .await
    .unwrap();
    let peer_a = common::spawn_peer_daemon(store_a.clone()).await;
    let peer_a_url = format!("http://{}", peer_a);
    announce_local(&reqwest::Client::new(), &store_a, &master_url, &peer_a_url).await;

    let out_b = temp.path().join("out_b.bin");
    let stats = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params: model_params("org/model", "weights.bin"),
        store: temp.path().join("store_b"),
        out: Some(out_b.clone()),
        concurrency: 4,
        self_id: Some("peerB".to_string()),
        self_addr: None,
        chunk_timeout: std::time::Duration::from_secs(300),
    })
    .await
    .unwrap();

    assert_eq!(stats.per_source.get(&peer_a_url).copied().unwrap_or(0), 2);
    assert_eq!(stats.per_source.get("master").copied().unwrap_or(0), 2);
    assert_eq!(std::fs::read(&out_b).unwrap(), data);
}

// Partial peers: peer A holds chunks [0,1], peer C holds [2,3]; the downloader
// assembles the whole file from both, without touching the master seed.
#[tokio::test]
async fn swarm_get_assembles_from_two_partial_peers() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000); // 4 chunks @ 256
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);
    let manifest = fetch_manifest_for(master, "org/model", "weights.bin").await;

    // Seed two partial peers directly.
    let store_a = temp.path().join("store_a");
    let store_c = temp.path().join("store_c");
    seed_object(
        &store_a,
        &manifest,
        &[
            (0, chunk_bytes(&data, &manifest, 0)),
            (1, chunk_bytes(&data, &manifest, 1)),
        ],
    )
    .await
    .unwrap();
    seed_object(
        &store_c,
        &manifest,
        &[
            (2, chunk_bytes(&data, &manifest, 2)),
            (3, chunk_bytes(&data, &manifest, 3)),
        ],
    )
    .await
    .unwrap();

    let peer_a = common::spawn_peer_daemon(store_a.clone()).await;
    let peer_c = common::spawn_peer_daemon(store_c.clone()).await;
    let peer_a_url = format!("http://{}", peer_a);
    let peer_c_url = format!("http://{}", peer_c);

    // Announce their partial holdings via the keepalive path.
    let client = reqwest::Client::new();
    announce_local(&client, &store_a, &master_url, &peer_a_url).await;
    announce_local(&client, &store_c, &master_url, &peer_c_url).await;

    let out_b = temp.path().join("out_b.bin");
    let stats = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params: model_params("org/model", "weights.bin"),
        store: temp.path().join("store_b"),
        out: Some(out_b.clone()),
        concurrency: 4,
        self_id: Some("peerB".to_string()),
        self_addr: None,
        chunk_timeout: std::time::Duration::from_secs(300),
    })
    .await
    .unwrap();

    assert_eq!(stats.total_chunks, 4);
    assert_eq!(stats.per_source.get(&peer_a_url).copied().unwrap_or(0), 2);
    assert_eq!(stats.per_source.get(&peer_c_url).copied().unwrap_or(0), 2);
    // Peers covered everything; the master seed was not needed.
    assert_eq!(stats.per_source.get("master").copied().unwrap_or(0), 0);
    assert_eq!(std::fs::read(&out_b).unwrap(), data);
}

// Resume: a store that already holds some chunks only fetches the rest.
#[tokio::test]
async fn swarm_get_resumes_existing_chunks() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000);
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);
    let manifest = fetch_manifest_for(master, "org/model", "weights.bin").await;

    // Pre-seed the downloader's store with the first two chunks.
    let store_b = temp.path().join("store_b");
    seed_object(
        &store_b,
        &manifest,
        &[
            (0, chunk_bytes(&data, &manifest, 0)),
            (1, chunk_bytes(&data, &manifest, 1)),
        ],
    )
    .await
    .unwrap();

    let out_b = temp.path().join("out_b.bin");
    let stats = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params: model_params("org/model", "weights.bin"),
        store: store_b,
        out: Some(out_b.clone()),
        concurrency: 4,
        self_id: None,
        self_addr: None,
        chunk_timeout: std::time::Duration::from_secs(300),
    })
    .await
    .unwrap();

    assert_eq!(stats.already_present, 2);
    // Only the two missing chunks were fetched (from the master, the only source).
    assert_eq!(stats.per_source.get("master").copied().unwrap_or(0), 2);
    assert_eq!(std::fs::read(&out_b).unwrap(), data);
}

// The keepalive announce path registers a peer's partial have-set on the tracker.
#[tokio::test]
async fn announce_local_registers_partial_holdings() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000);
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);
    let manifest = fetch_manifest_for(master, "org/model", "weights.bin").await;

    let store = temp.path().join("store");
    seed_object(
        &store,
        &manifest,
        &[
            (0, chunk_bytes(&data, &manifest, 0)),
            (2, chunk_bytes(&data, &manifest, 2)),
        ],
    )
    .await
    .unwrap();

    let client = reqwest::Client::new();
    let announced = announce_local(&client, &store, &master_url, "http://peer:9000").await;
    assert_eq!(announced, 1);

    let peers: Vec<PeerInfo> = client
        .get(format!(
            "http://{}/_swarm/peers?repo=org/model&file=weights.bin",
            master
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].have, vec![0, 2]);
}

// A slow/hung peer must time out per-chunk and fail over to another source
// (here the master), so the download still completes.
#[tokio::test]
async fn slow_peer_times_out_and_fails_over_to_master() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let data = patterned(1000); // 4 chunks @ 256
    common::setup_cached_file(&cache, "org/model", "weights.bin", &data);
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);

    // Announce a hanging peer that claims to hold every chunk but never responds.
    let hang = common::spawn_hanging_peer().await;
    let hang_url = format!("http://{}", hang);
    reqwest::Client::new()
        .post(format!(
            "http://{}/_swarm/announce?repo=org/model&file=weights.bin",
            master
        ))
        .json(&serde_json::json!({
            "peer_id": hang_url,
            "addr": hang_url,
            "have": [0u32, 1, 2, 3],
        }))
        .send()
        .await
        .unwrap();

    let out_b = temp.path().join("out_b.bin");
    let stats = swarm_get(SwarmGetOptions {
        master: master_url.clone(),
        params: model_params("org/model", "weights.bin"),
        store: temp.path().join("store_b"),
        out: Some(out_b.clone()),
        concurrency: 4,
        self_id: Some("peerB".to_string()),
        self_addr: None,
        chunk_timeout: std::time::Duration::from_millis(300),
    })
    .await
    .unwrap();

    // The hung peer served nothing; the master filled in after timeouts.
    assert_eq!(stats.per_source.get(&hang_url).copied().unwrap_or(0), 0);
    assert_eq!(stats.per_source.get("master").copied().unwrap_or(0), 4);
    assert_eq!(std::fs::read(&out_b).unwrap(), data);
}

// Autocomplete ranks locally-cached repo ids for typeahead (offline).
#[tokio::test]
async fn autocomplete_ranks_local_catalog() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    common::setup_cached_file(&cache, "microsoft/phi-4", "config.json", b"a");
    common::setup_cached_file(&cache, "microsoft/phi-3", "config.json", b"b");
    common::setup_cached_file(&cache, "google/gemma", "config.json", b"c");
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);

    let suggestions = autocomplete(&master_url, "phi", 10, true).await.unwrap();
    assert_eq!(suggestions, vec!["microsoft/phi-3", "microsoft/phi-4"]);
}
