mod common;

/// End-to-end access control over HTTP. `spawn_test_server_with_access` seeds a
/// real whitelist/blacklist and a cached file, so the allow path streams from
/// cache and the deny path is rejected before any upstream call.
async fn setup() -> (tempfile::TempDir, std::net::SocketAddr, reqwest::Client) {
    let temp_dir = tempfile::tempdir().unwrap();
    let cache_dir = temp_dir.path().join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();

    common::setup_cached_file(
        &cache_dir,
        "good-org/model",
        "config.json",
        b"{\"ok\":true}",
    );

    let addr = common::spawn_test_server_with_access(
        cache_dir,
        vec!["good-org/*".to_string()],
        vec!["banned-org/*".to_string()],
    )
    .await;

    (temp_dir, addr, reqwest::Client::new())
}

#[tokio::test]
async fn allowed_repo_resolve_is_served_from_cache() {
    let (_tmp, addr, client) = setup().await;

    let resp = client
        .get(format!(
            "http://{}/good-org/model/resolve/main/config.json",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let body = resp.bytes().await.unwrap();
    assert_eq!(&body[..], b"{\"ok\":true}");
}

#[tokio::test]
async fn blacklisted_repo_resolve_is_forbidden() {
    let (_tmp, addr, client) = setup().await;

    let resp = client
        .get(format!(
            "http://{}/banned-org/model/resolve/main/config.json",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn non_whitelisted_repo_resolve_is_forbidden() {
    let (_tmp, addr, client) = setup().await;

    let resp = client
        .get(format!(
            "http://{}/other-org/model/resolve/main/config.json",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 403);
}

// Regression: non-`resolve` Hub URLs used to bypass access control and get
// proxied straight to upstream. They must now be blocked before any upstream
// call (so these assertions never touch the network).
#[tokio::test]
async fn blacklisted_repo_blob_path_is_forbidden() {
    let (_tmp, addr, client) = setup().await;

    let resp = client
        .get(format!(
            "http://{}/banned-org/model/blob/main/README.md",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn non_whitelisted_repo_tree_and_bare_paths_are_forbidden() {
    let (_tmp, addr, client) = setup().await;

    let tree = client
        .get(format!("http://{}/other-org/model/tree/main", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(tree.status(), 403);

    let bare = client
        .get(format!("http://{}/other-org/model", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(bare.status(), 403);
}

#[tokio::test]
async fn non_whitelisted_dataset_path_is_forbidden() {
    let (_tmp, addr, client) = setup().await;

    let resp = client
        .get(format!(
            "http://{}/datasets/other-org/set/blob/main/data.csv",
            addr
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn health_endpoints_bypass_access_control() {
    let (_tmp, addr, client) = setup().await;

    for path in ["/", "/health", "/ready", "/live"] {
        let resp = client
            .get(format!("http://{}{}", addr, path))
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "health path {} should bypass access control",
            path
        );
    }
}
