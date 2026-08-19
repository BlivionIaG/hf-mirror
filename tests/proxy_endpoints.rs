mod common;

fn patterned_data(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 256) as u8).collect()
}

#[tokio::test]
async fn range_request_returns_partial_content() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let data = patterned_data(4096);
    common::setup_cached_file(&cache_dir, "test/repo", "test.bin", &data);

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("http://{}/test/repo/resolve/main/test.bin", addr))
        .header(reqwest::header::RANGE, "bytes=100-199")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 206);
    assert_eq!(
        resp.headers()
            .get(reqwest::header::CONTENT_RANGE)
            .unwrap()
            .to_str()
            .unwrap(),
        "bytes 100-199/4096"
    );

    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len(), 100);
    assert_eq!(&body[..], &data[100..=199]);
}

#[tokio::test]
async fn range_beyond_end_is_clamped_to_file_size() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let data = patterned_data(1000);
    common::setup_cached_file(&cache_dir, "test/repo", "test.bin", &data);

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("http://{}/test/repo/resolve/main/test.bin", addr))
        .header(reqwest::header::RANGE, "bytes=990-100000")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 206);
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len(), 10);
    assert_eq!(&body[..], &data[990..=999]);
}

#[tokio::test]
async fn head_returns_content_length_for_cached_file() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let data = patterned_data(2048);
    common::setup_cached_file(&cache_dir, "test/repo", "test.bin", &data);

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let resp = client
        .head(format!("http://{}/test/repo/resolve/main/test.bin", addr))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap(),
        "2048"
    );
    let body = resp.bytes().await.unwrap();
    assert!(body.is_empty(), "HEAD response must have an empty body");
}

#[tokio::test]
async fn head_returns_not_found_for_uncached_file() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    // Nothing cached for this repo.
    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let resp = client
        .head(format!(
            "http://{}/never/cached/resolve/main/missing.bin",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn invalid_repo_type_returns_bad_request() {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    let addr = common::spawn_test_server(cache_dir).await;
    let client = reqwest::Client::new();

    let download = client
        .get(format!(
            "http://{}/_hf/download?repo=org/name&file=f.bin&repo_type=bogus",
            addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), 400);

    let list = client
        .get(format!(
            "http://{}/_hf/files?repo=org/name&repo_type=bogus",
            addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(list.status(), 400);
}

#[tokio::test]
async fn passthrough_streams_from_upstream() {
    let data = patterned_data(3000);
    let upstream_addr = common::spawn_mock_upstream(data.clone()).await;
    let addr = common::spawn_passthrough_server(format!("http://{}", upstream_addr)).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("http://{}/org/name/resolve/main/model.bin", addr))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let body = resp.bytes().await.unwrap();
    assert_eq!(&body[..], &data[..]);
}

#[tokio::test]
async fn passthrough_forwards_range_to_upstream() {
    let data = patterned_data(3000);
    let upstream_addr = common::spawn_mock_upstream(data.clone()).await;
    let addr = common::spawn_passthrough_server(format!("http://{}", upstream_addr)).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("http://{}/org/name/resolve/main/model.bin", addr))
        .header(reqwest::header::RANGE, "bytes=10-19")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 206);
    let body = resp.bytes().await.unwrap();
    assert_eq!(&body[..], &data[10..=19]);
}
