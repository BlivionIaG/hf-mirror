//! End-to-end tests against a fake Hub that mimics huggingface.co's resolve/CDN/XET behaviour.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use sha2::Digest;

use hf_mirror::config::Config;

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const CONFIG_JSON: &[u8] = b"{\"model_type\": \"test\"}\n";
const COMMIT2: &str = "1123456789abcdef0123456789abcdef01234567";
const SECRET: &[u8] = b"alice's private weights";

#[derive(Default)]
struct Hub {
    addr: Mutex<Option<SocketAddr>>,
    weights: Vec<u8>,
    cdn_hits: AtomicUsize,
    /// Metadata lookups (`HEAD` on the resolve URL) for weights.bin.
    weights_heads: AtomicUsize,
    cdn_ranges: Mutex<Vec<String>>,
    down: AtomicBool,
    corrupt: AtomicBool,
    corrupt_once: AtomicBool,
    slow: AtomicBool,
    /// The private repo's `main` moved to COMMIT2.
    private_advanced: AtomicBool,
}

impl Hub {
    fn sha(&self) -> String {
        hex::encode(sha2::Sha256::digest(&self.weights))
    }
}

fn git_sha1(data: &[u8]) -> String {
    let mut h = sha1::Sha1::new();
    h.update(format!("blob {}\0", data.len()).as_bytes());
    h.update(data);
    hex::encode(h.finalize())
}

async fn hub_handler(State(hub): State<Arc<Hub>>, req: Request) -> Response {
    if hub.down.load(Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let path = req.uri().path().to_string();
    let is_resolve = |file: &str| {
        path == format!("/org/model/resolve/main/{file}")
            || path == format!("/org/model/resolve/{COMMIT}/{file}")
    };
    if is_resolve("weights.bin") {
        if req.method() == axum::http::Method::HEAD {
            hub.weights_heads.fetch_add(1, Ordering::SeqCst);
        }
        let addr = hub.addr.lock().unwrap().unwrap();
        return Response::builder()
            .status(302)
            .header("x-repo-commit", COMMIT)
            .header("x-linked-etag", format!("\"{}\"", hub.sha()))
            .header("x-linked-size", hub.weights.len())
            .header("x-xet-hash", "deadbeef")
            .header("link", "<https://example/xet-read-token>; rel=\"xet-auth\"")
            .header("location", format!("http://{addr}/cdn/weights"))
            .body(Body::empty())
            .unwrap();
    }
    if is_resolve("config.json") {
        let body = if req.method() == Method::HEAD {
            Body::empty()
        } else {
            Body::from(CONFIG_JSON)
        };
        return Response::builder()
            .header("x-repo-commit", COMMIT)
            .header("etag", format!("\"{}\"", git_sha1(CONFIG_JSON)))
            .header("content-length", CONFIG_JSON.len())
            .body(body)
            .unwrap();
    }
    if path == "/cdn/weights" {
        hub.cdn_hits.fetch_add(1, Ordering::SeqCst);
        let mut data = hub.weights.clone();
        if hub.corrupt.load(Ordering::SeqCst) || hub.corrupt_once.swap(false, Ordering::SeqCst) {
            data[10] ^= 0xff;
        }
        let range = req
            .headers()
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let (status, start) = match &range {
            Some(r) => {
                hub.cdn_ranges.lock().unwrap().push(r.clone());
                let start: usize = r
                    .trim_start_matches("bytes=")
                    .trim_end_matches('-')
                    .parse()
                    .unwrap();
                (StatusCode::PARTIAL_CONTENT, start)
            }
            None => (StatusCode::OK, 0),
        };
        let data = data[start..].to_vec();
        let len = data.len();
        let slow = hub.slow.load(Ordering::SeqCst);
        let stream = futures_util::stream::unfold((data, 0usize), move |(data, pos)| async move {
            if pos >= data.len() {
                return None;
            }
            if slow {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let end = (pos + 64 * 1024).min(data.len());
            let chunk = bytes::Bytes::copy_from_slice(&data[pos..end]);
            Some((Ok::<_, std::io::Error>(chunk), (data, end)))
        });
        return Response::builder()
            .status(status)
            .header("content-length", len)
            .body(Body::from_stream(stream))
            .unwrap();
    }
    // A private repo only the token `alice` can read.
    if path == "/org/private/resolve/main/secret.bin"
        || path == format!("/org/private/resolve/{COMMIT}/secret.bin")
        || path == format!("/org/private/resolve/{COMMIT2}/secret.bin")
    {
        let authorized = req
            .headers()
            .get(header::AUTHORIZATION)
            .is_some_and(|v| v == "Bearer alice" || v == "Bearer carol");
        if !authorized {
            return Response::builder()
                .status(401)
                .header("x-error-code", "RepoNotFound")
                .body(Body::empty())
                .unwrap();
        }
        let body = if req.method() == Method::HEAD {
            Body::empty()
        } else {
            Body::from(SECRET)
        };
        let commit = if path.contains(COMMIT2)
            || (path.contains("/main/") && hub.private_advanced.load(Ordering::SeqCst))
        {
            COMMIT2
        } else {
            COMMIT
        };
        return Response::builder()
            .header("x-repo-commit", commit)
            .header("etag", format!("\"{}\"", git_sha1(SECRET)))
            .header("content-length", SECRET.len())
            .body(body)
            .unwrap();
    }
    // A file whose etag is no checksum at all.
    if is_resolve("unverifiable.bin") {
        hub.cdn_hits.fetch_add(1, Ordering::SeqCst);
        return Response::builder()
            .header("x-repo-commit", COMMIT)
            .header("etag", "\"not-a-hash\"")
            .header("content-length", 4)
            .body(Body::from("evil"))
            .unwrap();
    }
    if path.starts_with("/org/model/resolve/main/") {
        return Response::builder()
            .status(404)
            .header("x-error-code", "EntryNotFound")
            .header("x-error-message", "Entry not found")
            .body(Body::empty())
            .unwrap();
    }
    if path == "/api/whoami-v2" || path.starts_with("/api/repos/") {
        let auth = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("none")
            .to_string();
        return Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(format!("{{\"auth\":\"{auth}\"}}")))
            .unwrap();
    }
    if path == "/api/models/org/model/revision/main" {
        return axum::Json(serde_json::json!({ "id": "org/model", "sha": COMMIT })).into_response();
    }
    if path == format!("/api/models/org/model/tree/{COMMIT}") {
        let addr = hub.addr.lock().unwrap().unwrap();
        let page2 = req.uri().query().unwrap_or("").contains("cursor=2");
        if page2 {
            return axum::Json(serde_json::json!([
                { "type": "file", "path": "config.json", "size": CONFIG_JSON.len() },
            ]))
            .into_response();
        }
        return Response::builder()
            .header("content-type", "application/json")
            .header(
                "link",
                format!("<http://{addr}/api/models/org/model/tree/{COMMIT}?recursive=true&cursor=2>; rel=\"next\""),
            )
            .body(Body::from(
                serde_json::json!([
                    { "type": "directory", "path": "sub" },
                    { "type": "file", "path": "weights.bin", "size": hub.weights.len() },
                ])
                .to_string(),
            ))
            .unwrap();
    }
    // File listings advertising XET hashes: one a POST, one streamed without a length.
    // Media types are case-insensitive; this one is spelled oddly on purpose.
    if path == "/api/models/org/model/paths-info/main" {
        return Response::builder()
            .header("content-type", "Application/JSON; charset=utf-8")
            .body(Body::from(
                serde_json::json!([
                    { "type": "file", "path": "weights.bin", "xetHash": "ab".repeat(32) },
                ])
                .to_string(),
            ))
            .unwrap();
    }
    if path == "/api/models/org/model/tree/v1" {
        return axum::Json(serde_json::json!([
            { "type": "file", "path": "weights.bin", "xetHash": "ab".repeat(32) },
        ]))
        .into_response();
    }
    if path == "/api/models/org/model/tree/main" {
        let body = serde_json::json!([
            { "type": "file", "path": "weights.bin", "xetHash": "ab".repeat(32) },
        ])
        .to_string();
        let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(body)]);
        return Response::builder()
            .header("content-type", "application/json")
            .body(Body::from_stream(stream))
            .unwrap();
    }
    if path == "/api/models/org/model/tree/broken" {
        // An error streamed without a length.
        let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(
            r#"{"error":"broken"}"#.to_string(),
        )]);
        return Response::builder()
            .status(500)
            .header("content-type", "application/json")
            .body(Body::from_stream(stream))
            .unwrap();
    }
    if path == "/api/datasets" {
        // A search answer that breaks off mid-JSON.
        return Response::builder()
            .header("content-type", "application/json")
            .body(Body::from("[{\"id\": \"org/da"))
            .unwrap();
    }
    if path == "/api/models" {
        return axum::Json(serde_json::json!([
            { "id": "org/model", "downloads": 10 },
            { "id": "evil/model", "downloads": 5 },
        ]))
        .into_response();
    }
    if path == "/api/models/org/model" {
        return Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(format!(
                "{{\"id\":\"org/model\",\"sha\":\"{COMMIT}\"}}"
            )))
            .unwrap();
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn spawn(app: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn fake_hub(size: usize) -> Arc<Hub> {
    let hub = Arc::new(Hub {
        weights: (0..size).map(|i| (i * 7 % 251) as u8).collect(),
        ..Default::default()
    });
    let addr = spawn(Router::new().fallback(hub_handler).with_state(hub.clone())).await;
    *hub.addr.lock().unwrap() = Some(addr);
    hub
}

async fn mirror(hub: &Hub, cache: &std::path::Path, tweak: impl FnOnce(&mut Config)) -> String {
    let mut config = Config {
        cache_dir: cache.to_path_buf(),
        upstream: format!("http://{}", hub.addr.lock().unwrap().unwrap()),
        revision_ttl_secs: 0,
        ..Default::default()
    };
    tweak(&mut config);
    let addr = spawn(hf_mirror::server::router(config).unwrap()).await;
    format!("http://{addr}")
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

#[tokio::test]
async fn head_reports_hub_headers_without_xet() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.xet = false).await;

    let resp = client()
        .head(format!("{base}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let h = resp.headers();
    assert_eq!(h["x-repo-commit"], COMMIT);
    assert_eq!(h["etag"].to_str().unwrap(), format!("\"{}\"", hub.sha()));
    assert_eq!(h["x-linked-size"], "300000");
    assert_eq!(h["content-length"], "300000");
    assert!(h.get("x-xet-hash").is_none());
    assert!(h.get("link").is_none());
    assert!(h.get("location").is_none());
    // HEAD must not download anything.
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn get_downloads_once_then_serves_from_cache() {
    let hub = fake_hub(3_000_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");

    for _ in 0..3 {
        let body = client()
            .get(&url)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(body.as_ref(), hub.weights.as_slice());
    }
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 1);
    assert!(dir.path().join("blobs").join(hub.sha()).is_file());

    // Regular (non-LFS) files verify against the git sha1 etag.
    let body = client()
        .get(format!("{base}/org/model/resolve/main/config.json"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), CONFIG_JSON);
    assert!(dir
        .path()
        .join("blobs")
        .join(git_sha1(CONFIG_JSON))
        .is_file());
}

#[tokio::test]
async fn concurrent_clients_share_one_download() {
    let hub = fake_hub(2_000_000).await;
    hub.slow.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");

    let tasks: Vec<_> = (0..6)
        .map(|_| {
            let url = url.clone();
            tokio::spawn(async move {
                client()
                    .get(&url)
                    .send()
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
            })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.await.unwrap().as_ref(), hub.weights.as_slice());
    }
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 1);
    // The metadata lookup was shared too.
    assert_eq!(hub.weights_heads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn two_nodes_sharing_storage_download_once() {
    let hub = fake_hub(2_000_000).await;
    hub.slow.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let a = mirror(&hub, dir.path(), |_| {}).await;
    let b = mirror(&hub, dir.path(), |_| {}).await;

    let fa = client()
        .get(format!("{a}/org/model/resolve/main/weights.bin"))
        .send();
    let fb = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        client()
            .get(format!("{b}/org/model/resolve/main/weights.bin"))
            .send()
            .await
    };
    let (ra, rb) = tokio::join!(fa, fb);
    assert_eq!(
        ra.unwrap().bytes().await.unwrap().as_ref(),
        hub.weights.as_slice()
    );
    assert_eq!(
        rb.unwrap().bytes().await.unwrap().as_ref(),
        hub.weights.as_slice()
    );
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn range_requests() {
    let hub = fake_hub(100_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");

    // While downloading (first request) and once cached (second).
    for _ in 0..2 {
        let resp = client()
            .get(&url)
            .header("range", "bytes=1000-")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 206);
        assert_eq!(resp.headers()["content-range"], "bytes 1000-99999/100000");
        assert_eq!(resp.bytes().await.unwrap().as_ref(), &hub.weights[1000..]);
    }
    let resp = client()
        .get(&url)
        .header("range", "bytes=10-19")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.bytes().await.unwrap().as_ref(), &hub.weights[10..20]);
    let resp = client()
        .get(&url)
        .header("range", "bytes=200000-")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 416);
}

#[tokio::test]
async fn corrupt_upstream_data_is_never_cached() {
    let hub = fake_hub(500_000).await;
    hub.corrupt.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;

    let result = async {
        client()
            .get(format!("{base}/org/model/resolve/main/weights.bin"))
            .send()
            .await?
            .bytes()
            .await
    }
    .await;
    assert!(
        result.is_err(),
        "client must not receive a complete corrupt file"
    );
    assert!(!dir.path().join("blobs").join(hub.sha()).exists());
}

#[tokio::test]
async fn resumes_partial_download() {
    let hub = fake_hub(400_000).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("blobs")).unwrap();
    std::fs::write(
        dir.path().join("blobs").join(format!("{}.part", hub.sha())),
        &hub.weights[..150_000],
    )
    .unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;

    let body = client()
        .get(format!("{base}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), hub.weights.as_slice());
    assert_eq!(hub.cdn_ranges.lock().unwrap().as_slice(), ["bytes=150000-"]);
}

#[tokio::test]
async fn serves_cache_when_upstream_is_down() {
    let hub = fake_hub(50_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");
    client()
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    client()
        .get(format!("{base}/api/models/org/model"))
        .send()
        .await
        .unwrap();

    hub.down.store(true, Ordering::SeqCst);
    let resp = client().head(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-repo-commit"], COMMIT);
    let body = client()
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), hub.weights.as_slice());
    let api = client()
        .get(format!("{base}/api/models/org/model"))
        .send()
        .await
        .unwrap();
    assert_eq!(api.status(), 200);
    assert!(api.text().await.unwrap().contains(COMMIT));

    // Uncached file while offline: clear error.
    let resp = client()
        .head(format!("{base}/org/model/resolve/main/other.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 504);

    // Explicit offline mode on a fresh node sharing the cache works too.
    let off = mirror(&hub, dir.path(), |c| c.offline = true).await;
    let body = client()
        .get(format!("{off}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), hub.weights.as_slice());
}

#[tokio::test]
async fn upstream_errors_and_access_rules() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.access.deny = vec!["evil/*".into()]).await;

    let resp = client()
        .head(format!("{base}/org/model/resolve/main/missing.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    assert_eq!(resp.headers()["x-error-code"], "EntryNotFound");

    let resp = client()
        .get(format!("{base}/evil/model/resolve/main/x"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    let resp = client()
        .get(format!("{base}/api/models/evil/model"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    let headers: HeaderMap = client()
        .get(format!("{base}/health"))
        .send()
        .await
        .unwrap()
        .headers()
        .clone();
    assert!(headers.contains_key("content-type"));
}

#[tokio::test]
async fn cached_api_responses_are_not_shared_between_callers() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/api/models/org/model");
    let alice = client()
        .get(&url)
        .bearer_auth("alice")
        .send()
        .await
        .unwrap();
    assert_eq!(alice.status(), 200);

    hub.down.store(true, Ordering::SeqCst);
    let alice = client()
        .get(&url)
        .bearer_auth("alice")
        .send()
        .await
        .unwrap();
    assert_eq!(alice.status(), 200);
    let bob = client().get(&url).bearer_auth("bob").send().await.unwrap();
    assert_ne!(
        bob.status(),
        200,
        "bob must not get alice's cached response"
    );
    let anon = client().get(&url).send().await.unwrap();
    assert_ne!(anon.status(), 200);
}

#[tokio::test]
async fn access_rules_cannot_be_bypassed() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.access.allow = vec!["org/*".into(), "Good/*".into()];
        c.access.deny = vec!["org/secret*".into(), "datasets/*".into()];
    })
    .await;
    let status = |path: &'static str| {
        let url = format!("{base}{path}");
        async move { client().get(url).send().await.unwrap().status().as_u16() }
    };
    // Allowed.
    assert_eq!(status("/api/models/org/model").await, 200);
    // Deny rule, any casing, files and API alike.
    for p in [
        "/org/secret-model/resolve/main/x",
        "/ORG/Secret-Model/resolve/main/x",
        "/api/models/org/secret-model",
        "/api/models/Org/SECRET-model/revision/main",
    ] {
        assert_eq!(status(p).await, 403, "{p}");
    }
    // Not in the allow list.
    assert_eq!(status("/other/model/resolve/main/x").await, 403);
    assert_eq!(status("/api/spaces/other/app").await, 403);
    // Typed deny rule: datasets blocked even for an allowed org.
    assert_eq!(status("/datasets/org/data/resolve/main/x").await, 403);
    assert_eq!(status("/api/datasets/org/data").await, 403);
    // Odd spellings are rejected rather than parsed loosely.
    assert_eq!(
        status("/api/models/org%2Fsecret-model/revision/main").await,
        400
    );
    assert_eq!(status("/api/models//org/secret-model").await, 400);
    // Spellings an upstream proxy could normalize back to a repo path.
    for p in [
        "/api//models/org/secret-model",
        "/api/MODELS/org/secret-model",
        "/api/Datasets/org/data",
        "/api/models%2Forg%2Fsecret-model",
    ] {
        assert_eq!(status(p).await, 400, "{p}");
    }
    // A repo named like an API action is checked under both readings.
    assert_eq!(status("/api/models/org/tree/main").await, 403);
    // `x/resolve/resolve/...` is ambiguous (legacy repo `x` or repo `x/resolve`).
    assert_eq!(status("/org/resolve/resolve/main/x").await, 404);
    // (reqwest normalizes `..` client-side, so this arrives as the denied repo: still blocked;
    // the raw form is covered by hub::tests::api_targets.)
    assert!(matches!(
        status("/api/models/org/model/../../org/secret-model").await,
        400 | 403
    ));
    assert!(matches!(
        status("/api/whoami-v2/%2e%2e/models/org/secret-model").await,
        400 | 403
    ));
    assert_eq!(
        status("/org/model/resolve/..%5C..%5Corg%5Csecret-model/x").await,
        404
    );
    assert_eq!(status("/org%2Fsecret-model/resolve/main/x").await, 404);
    // Website / unknown paths are never proxied.
    assert_eq!(status("/org/secret-model/blob/main/x").await, 404);
    assert_eq!(status("/org/secret-model").await, 404);
}

#[tokio::test]
async fn mirror_is_read_only_and_does_not_lend_its_token_to_account_endpoints() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.hf_token = Some("mirror-secret".into())
    })
    .await;

    for (method, path) in [
        (Method::POST, "/api/repos/create"),
        (Method::DELETE, "/api/repos/delete"),
        (Method::POST, "/api/models/org/model/commit/main"),
        (Method::PUT, "/api/models/org/model/settings"),
    ] {
        let resp = client()
            .request(method.clone(), format!("{base}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 405, "{method} {path}");
    }
    // Read-only POST is fine.
    let resp = client()
        .post(format!("{base}/api/models/org/model/paths-info/main"))
        .body("paths=config.json")
        .send()
        .await
        .unwrap();
    assert_ne!(resp.status(), 405);

    // Account endpoint: the mirror's token is not used...
    let body = client()
        .get(format!("{base}/api/whoami-v2"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("\"none\""), "{body}");
    // ...but a client's own token is forwarded.
    let body = client()
        .get(format!("{base}/api/whoami-v2"))
        .bearer_auth("client-token")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("client-token"), "{body}");
}

const ADMIN: &str = "admin-token-0123456789";

async fn rpc(base: &str, body: serde_json::Value) -> serde_json::Value {
    client()
        .post(format!("{base}/mcp"))
        .bearer_auth(ADMIN)
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn admin_and_mcp_disabled_without_token_and_protected_with_it() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let off = mirror(&hub, dir.path(), |_| {}).await;
    assert_eq!(
        client()
            .get(format!("{off}/_mirror/stats"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client()
            .post(format!("{off}/mcp"))
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    let on = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;
    assert_eq!(
        client()
            .get(format!("{on}/_mirror/stats"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let resp = client()
        .get(format!("{on}/_mirror/stats"))
        .bearer_auth("wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    let resp = client()
        .get(format!("{on}/_mirror/stats"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Every admin route, whatever its method or body: 404 when off, 401 without the token
    // (checked before the body is parsed, so a malformed one doesn't change the answer).
    for (method, path) in [
        (Method::GET, "/_mirror/cached"),
        (Method::GET, "/_mirror/repo?repo=org/model"),
        (Method::POST, "/_mirror/prefetch"),
        (Method::GET, "/_mirror/jobs"),
        (Method::GET, "/_mirror/jobs/1"),
        (Method::GET, "/_mirror/stats"),
        (Method::GET, "/_mirror/usage"),
        (Method::POST, "/_mirror/evict"),
        (Method::GET, "/_mirror/search?q=x"),
        (Method::GET, "/_mirror/projects"),
        (Method::GET, "/_mirror/projects/p"),
        (Method::PUT, "/_mirror/projects/p"),
        (Method::DELETE, "/_mirror/projects/p"),
        (Method::POST, "/_mirror/projects/p/sync"),
        (Method::GET, "/mcp"),
        (Method::POST, "/mcp"),
    ] {
        for (base, expected) in [(&off, 404), (&on, 401)] {
            let resp = client()
                .request(method.clone(), format!("{base}{path}"))
                .header("content-type", "application/json")
                .body("not json")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), expected, "{method} {path}");
        }
    }
}

#[tokio::test]
async fn prefetch_warms_the_cache_over_http() {
    let hub = fake_hub(1_500_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;

    let status: serde_json::Value = client()
        .get(format!("{base}/_mirror/repo?repo=org/model"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["files_total"], 2, "{status}");
    assert_eq!(status["files_cached"], 0);

    let job: serde_json::Value = client()
        .post(format!("{base}/_mirror/prefetch"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({ "repo": "org/model" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = job["id"].as_u64().unwrap();
    let mut last = serde_json::Value::Null;
    for _ in 0..100 {
        last = client()
            .get(format!("{base}/_mirror/jobs/{id}"))
            .bearer_auth(ADMIN)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if last["status"] != "listing" && last["status"] != "downloading" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(last["status"], "done", "{last}");
    assert_eq!(last["files_done"], 2);
    assert!(dir.path().join("blobs").join(hub.sha()).is_file());
    assert!(dir
        .path()
        .join("blobs")
        .join(git_sha1(CONFIG_JSON))
        .is_file());

    // A client download afterwards is a pure cache hit.
    let before = hub.cdn_hits.load(Ordering::SeqCst);
    let body = client()
        .get(format!("{base}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), hub.weights.as_slice());
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), before);

    let cached: serde_json::Value = client()
        .get(format!("{base}/_mirror/cached"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cached["repos"][0]["repo"], "org/model", "{cached}");
    assert_eq!(cached["repos"][0]["revisions"][0]["files_cached"], 2);
}

#[tokio::test]
async fn mcp_tools() {
    let hub = fake_hub(200_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.access.deny = vec!["evil/*".into()];
    })
    .await;

    let init = rpc(&base, serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "t", "version": "0" } }
    }))
    .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "hf-mirror");
    let resp = client()
        .post(format!("{base}/mcp"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202);

    let list = rpc(
        &base,
        serde_json::json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await;
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "list_cached",
            "is_cached",
            "prefetch",
            "download_status",
            "cache_stats",
            "disk_usage",
            "list_projects",
            "set_project",
            "sync_project",
            "search_hub"
        ]
    );

    let call = |id: u64, name: &str, args: serde_json::Value| {
        rpc(
            &base,
            serde_json::json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": args } }),
        )
    };
    // Search hides denied repos.
    let r = call(3, "search_hub", serde_json::json!({ "query": "model" })).await;
    let ids: Vec<&str> = r["result"]["structuredContent"]["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["org/model"]);
    // Denied repos can't be prefetched.
    let r = call(4, "prefetch", serde_json::json!({ "repo": "evil/model" })).await;
    assert_eq!(r["result"]["isError"], true);
    // Prefetch only the weights, then check.
    let r = call(
        5,
        "prefetch",
        serde_json::json!({ "repo": "org/model", "include": ["*.bin"] }),
    )
    .await;
    assert_eq!(r["result"]["isError"], false, "{r}");
    let id = r["result"]["structuredContent"]["id"].as_u64().unwrap();
    for _ in 0..100 {
        let r = call(6, "download_status", serde_json::json!({ "job_id": id })).await;
        if r["result"]["structuredContent"]["status"] == "done" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let r = call(7, "is_cached", serde_json::json!({ "repo": "org/model" })).await;
    let st = &r["result"]["structuredContent"];
    assert_eq!(st["files_total"], 2, "{st}");
    assert_eq!(st["files_cached"], 1);
    assert_eq!(st["fully_cached"], false);
    let r = call(8, "cache_stats", serde_json::json!({})).await;
    assert_eq!(r["result"]["structuredContent"]["blobs"], 1);
    let r = rpc(
        &base,
        serde_json::json!({ "jsonrpc": "2.0", "id": 9, "method": "nope" }),
    )
    .await;
    assert_eq!(r["error"]["code"], -32601);
}

#[tokio::test]
async fn retries_after_a_corrupt_download_and_never_mixes_copies() {
    let hub = fake_hub(800_000).await;
    hub.corrupt_once.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");

    // The request that was streaming the corrupt copy must not end up with a complete file.
    let first = async { client().get(&url).send().await?.bytes().await }.await;
    if let Ok(body) = &first {
        assert_ne!(body.as_ref(), hub.weights.as_slice());
        assert!(body.len() < hub.weights.len());
    }
    // The mirror retried on its own and published the verified copy.
    let mut published = false;
    for _ in 0..100 {
        if dir.path().join("blobs").join(hub.sha()).is_file() {
            published = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        published,
        "verified blob should be published after the retry"
    );
    let body = client()
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), hub.weights.as_slice());
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn rejects_unknown_host_names() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.hf_token = Some("mirror-secret".into());
        c.allowed_hosts = vec!["hf.example.com".into()];
    })
    .await;
    let get = |host: &'static str| {
        let url = format!("{base}/api/models/org/model");
        async move {
            client()
                .get(url)
                .header(header::HOST, host)
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }
    };
    // DNS rebinding: a web page served from the attacker's domain, now resolving to the mirror.
    assert_eq!(get("attacker.example:8080").await, 421);
    assert_eq!(get("192.168.1.5.nip.io").await, 421);
    for ok in [
        "192.168.1.5:8080",
        "mirror.lan:8080",
        "mirror",
        "hf.example.com",
    ] {
        assert_eq!(get(ok).await, 200, "{ok}");
    }
}

#[tokio::test]
async fn private_files_fetched_with_a_client_token_are_not_served_to_others() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    // A long TTL so the in-memory revision cache would be used if it were shared.
    let base = mirror(&hub, dir.path(), |c| c.revision_ttl_secs = 3600).await;
    let by_branch = format!("{base}/org/private/resolve/main/secret.bin");
    let by_commit = format!("{base}/org/private/resolve/{COMMIT}/secret.bin");

    for url in [&by_branch, &by_commit] {
        let resp = client().get(url).bearer_auth("alice").send().await.unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.bytes().await.unwrap().as_ref(), SECRET);
    }
    // Now cached; still invisible to anyone else, by branch, commit, HEAD or GET.
    for url in [&by_branch, &by_commit] {
        for req in [
            client().get(url),
            client().head(url),
            client().get(url).bearer_auth("bob"),
        ] {
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 401, "{url}");
        }
    }
    // Carol can read it too; her fetch must not evict alice's copy of the metadata.
    let resp = client()
        .get(&by_branch)
        .bearer_auth("carol")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // Offline fallback doesn't leak it either, but both keep their offline access.
    hub.down.store(true, Ordering::SeqCst);
    let base2 = mirror(&hub, dir.path(), |_| {}).await;
    for path in ["main", COMMIT] {
        let url = format!("{base2}/org/private/resolve/{path}/secret.bin");
        assert_eq!(client().get(&url).send().await.unwrap().status(), 504);
        let bob = client().get(&url).bearer_auth("bob").send().await.unwrap();
        assert_eq!(bob.status(), 504);
        for token in ["alice", "carol"] {
            let resp = client().get(&url).bearer_auth(token).send().await.unwrap();
            assert_eq!(resp.status(), 200, "{token} {path}");
            assert_eq!(resp.bytes().await.unwrap().as_ref(), SECRET);
        }
    }
}

#[tokio::test]
async fn files_without_a_verifiable_etag_are_refused() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let resp = client()
        .get(format!("{base}/org/model/resolve/main/unverifiable.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502);
    assert_eq!(
        std::fs::read_dir(dir.path().join("blobs")).unwrap().count(),
        0
    );
}

#[tokio::test]
async fn a_tokens_own_branch_view_follows_upstream_when_offline() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base}/org/private/resolve/main/secret.bin");
    let commit_of = |resp: &reqwest::Response| resp.headers()["x-repo-commit"].clone();

    let resp = client()
        .get(&url)
        .bearer_auth("alice")
        .send()
        .await
        .unwrap();
    assert_eq!(commit_of(&resp), COMMIT);
    hub.private_advanced.store(true, Ordering::SeqCst);
    let resp = client()
        .get(&url)
        .bearer_auth("alice")
        .send()
        .await
        .unwrap();
    assert_eq!(commit_of(&resp), COMMIT2);

    hub.down.store(true, Ordering::SeqCst);
    let base2 = mirror(&hub, dir.path(), |_| {}).await;
    let url = format!("{base2}/org/private/resolve/main/secret.bin");
    let resp = client()
        .get(&url)
        .bearer_auth("alice")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(commit_of(&resp), COMMIT2);
    assert_eq!(client().get(&url).send().await.unwrap().status(), 504);
}

async fn admin_json(
    method: reqwest::Method,
    url: String,
    body: Option<serde_json::Value>,
) -> (u16, serde_json::Value) {
    let mut req = client().request(method, url).bearer_auth(ADMIN);
    if let Some(body) = body {
        req = req.json(&body);
    }
    let resp = req.send().await.unwrap();
    let status = resp.status().as_u16();
    (status, resp.json().await.unwrap_or_default())
}

/// Poll a project until its last run is no longer running.
async fn wait_project(base: &str, name: &str) -> serde_json::Value {
    let mut last = serde_json::Value::Null;
    for _ in 0..200 {
        last = admin_json(
            reqwest::Method::GET,
            format!("{base}/_mirror/projects/{name}"),
            None,
        )
        .await
        .1;
        if last["syncing"] == false && !last["last_run"].is_null() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    last
}

#[tokio::test]
async fn projects_sync_and_pin_their_repos() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;

    let (status, p) = admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/llms"),
        Some(serde_json::json!({
            "quota": "1MB",
            "schedule": "01:00-06:00",
            "repos": [{ "repo": "org/model", "include": ["*.bin", "*.json"] }]
        })),
    )
    .await;
    assert_eq!(status, 200, "{p}");
    assert_eq!(p["source"], "api");
    assert_eq!(p["quota"], 1_000_000);
    assert_eq!(p["pinned_files"], 0);

    let (status, run) = admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/llms/sync"),
        None,
    )
    .await;
    assert_eq!(status, 200, "{run}");
    assert_eq!(run["trigger"], "manual");
    let p = wait_project(&base, "llms").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    assert_eq!(p["last_run"]["repos"][0]["commit"], COMMIT);
    assert_eq!(p["pinned_files"], 2, "{p}");
    assert_eq!(
        p["pinned_bytes"],
        (hub.weights.len() + CONFIG_JSON.len()) as u64
    );
    assert!(dir.path().join("blobs").join(hub.sha()).is_file());
    let pins = std::fs::read_to_string(dir.path().join("projects/llms/pins.json")).unwrap();
    assert!(pins.contains(&hub.sha()), "{pins}");

    // Jobs started by the project show up with it.
    let (_, jobs) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/jobs"), None).await;
    assert_eq!(jobs["jobs"][0]["project"], "llms", "{jobs}");

    // A second node sharing the cache sees the same project and its result.
    let other = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;
    let (_, list) = admin_json(
        reqwest::Method::GET,
        format!("{other}/_mirror/projects"),
        None,
    )
    .await;
    assert_eq!(list["projects"][0]["name"], "llms");
    assert_eq!(list["projects"][0]["last_run"]["status"], "done");

    // Invalid definitions are refused.
    for bad in [
        serde_json::json!({ "repos": [{ "repo": "../x" }] }),
        serde_json::json!({ "schedule": "25:00", "repos": [] }),
        serde_json::json!({ "quota": "lots", "repos": [] }),
        serde_json::json!({ "repos": [{ "repo": "org/model" }, { "repo": "ORG/model" }] }),
    ] {
        let (status, _) = admin_json(
            reqwest::Method::PUT,
            format!("{base}/_mirror/projects/bad"),
            Some(bad.clone()),
        )
        .await;
        assert!(status == 400 || status == 422, "{bad}: {status}");
    }

    let (status, _) = admin_json(
        reqwest::Method::DELETE,
        format!("{base}/_mirror/projects/llms"),
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert!(!dir.path().join("projects/llms").exists());
    // Unpinned, not deleted.
    assert!(dir.path().join("blobs").join(hub.sha()).is_file());
}

#[tokio::test]
async fn project_quota_is_checked_before_downloading() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.projects = vec![toml::from_str(
            r#"
name = "small"
quota = "100KB"
[[repos]]
repo = "org/model"
"#,
        )
        .unwrap()];
    })
    .await;

    // Config projects are read-only through the API.
    let (status, _) = admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/small"),
        Some(serde_json::json!({ "repos": [] })),
    )
    .await;
    assert_eq!(status, 409);

    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/small/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "small").await;
    assert_eq!(p["source"], "config");
    assert_eq!(p["last_run"]["status"], "failed", "{p}");
    assert_eq!(p["last_run"]["repos"][0]["status"], "over_quota");
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn project_bandwidth_limit_throttles_sync() {
    let hub = fake_hub(1_500_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;
    let resp = rpc(
        &base,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "set_project", "arguments": {
                "name": "slow",
                "bandwidth_limit": "1MB/s",
                "repos": [{ "repo": "org/model", "repo_type": "model", "include": ["weights.bin"] }]
            }}
        }),
    )
    .await;
    assert_eq!(resp["result"]["isError"], false, "{resp}");

    let started = std::time::Instant::now();
    let resp = rpc(
        &base,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "sync_project", "arguments": { "name": "slow" } }
        }),
    )
    .await;
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    let p = wait_project(&base, "slow").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    // 1 MB of burst, then 0.5 MB at 1 MB/s.
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "{:?}",
        started.elapsed()
    );

    let resp = rpc(
        &base,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "list_projects", "arguments": {} }
        }),
    )
    .await;
    let projects = &resp["result"]["structuredContent"]["projects"];
    assert_eq!(projects[0]["name"], "slow", "{resp}");
    assert_eq!(projects[0]["pinned_files"], 1);
}

fn age_file(path: &std::path::Path, secs: u64) {
    let t = std::time::SystemTime::now() - Duration::from_secs(secs);
    std::fs::File::open(path).unwrap().set_modified(t).unwrap();
}

#[tokio::test]
async fn eviction_removes_least_recently_used_unpinned_blobs() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(1000));
    })
    .await;
    let blobs = dir.path().join("blobs");
    let name = |c: char| c.to_string().repeat(64);
    // a: oldest, b, c: older than the grace period, d: just used.
    for (c, age) in [('a', 3 * 3600), ('b', 2 * 3600), ('c', 1800), ('d', 0)] {
        let p = blobs.join(name(c));
        std::fs::write(&p, vec![0u8; 400]).unwrap();
        age_file(&p, age);
    }
    // `b` has a lock left behind by a crashed node: stale, so it doesn't protect it.
    let stale_lock = blobs.join(format!("{}.lock", name('b')));
    std::fs::write(&stale_lock, "dead-node\n").unwrap();
    age_file(&stale_lock, 3600);
    // An abandoned partial download, and one in progress.
    std::fs::write(blobs.join(format!("{}.part", name('e'))), vec![0u8; 100]).unwrap();
    age_file(&blobs.join(format!("{}.part", name('e'))), 3 * 86400);
    std::fs::write(blobs.join(format!("{}.part", name('f'))), vec![0u8; 50]).unwrap();

    // `a` is pinned by a project.
    let (status, _) = admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/keep"),
        Some(serde_json::json!({ "repos": [{ "repo": "org/model" }] })),
    )
    .await;
    assert_eq!(status, 200);
    std::fs::write(
        dir.path().join("projects/keep/pins.json"),
        serde_json::json!({ "repos": { "model:org/model@main": {
            "commit": COMMIT, "synced_at": 0,
            "files": [{ "path": "x", "etag": name('a'), "size": 400 }]
        }},
        // Left by a sync that died (no live sync.lock): must not pin `c`.
        "pending": [{ "path": "y", "etag": name('c'), "size": 400 }]})
        .to_string(),
    )
    .unwrap();

    let (status, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(status, 200, "{report}");
    // 1750 bytes: drop the stale part (100), then b and c: 850 left, under 90% of 1000.
    assert_eq!(report["bytes_before"], 1750, "{report}");
    assert_eq!(report["evicted_blobs"], 2, "{report}");
    assert_eq!(report["bytes_after"], 850, "{report}");
    assert_eq!(report["pinned_bytes"], 400);
    assert!(blobs.join(name('a')).exists(), "pinned");
    assert!(!blobs.join(name('b')).exists());
    assert!(!blobs.join(name('c')).exists());
    assert!(blobs.join(name('d')).exists(), "recently used");
    assert!(!blobs.join(format!("{}.part", name('e'))).exists());
    assert!(blobs.join(format!("{}.part", name('f'))).exists());

    let metrics = client()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("hfmirror_evicted_blobs_total 2"),
        "{metrics}"
    );

    // Still over the limit with only pinned / recent data: reported, nothing more deleted.
    std::fs::write(blobs.join(name('g')), vec![0u8; 400]).unwrap();
    let (_, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(report["evicted_blobs"], 0, "{report}");
    assert_eq!(report["over_limit"], true);
    assert_eq!(report["kept_recently_used"], 2);
}

#[tokio::test]
async fn eviction_covers_xet_ranges_with_their_siblings() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(1000));
    })
    .await;
    let xorb = "ab".repeat(32);
    let xdir = dir.path().join("xet/xorbs/ab").join(&xorb);
    std::fs::create_dir_all(&xdir).unwrap();
    // An old range (600 bytes with its siblings) and a recently used one (300).
    for (name, age) in [("0-10", 3 * 3600), ("10-20", 0)] {
        let p = xdir.join(name);
        std::fs::write(&p, vec![0u8; 250]).unwrap();
        std::fs::write(xdir.join(format!("{name}.hashes")), vec![0u8; 50]).unwrap();
        std::fs::write(xdir.join(format!("{name}.verified")), b"").unwrap();
        age_file(&p, age);
    }
    std::fs::write(xdir.join("0-10.hashes"), vec![0u8; 350]).unwrap();
    // An old blob, more recently used than the old range.
    let blob = dir.path().join("blobs").join("c".repeat(64));
    std::fs::write(&blob, vec![0u8; 300]).unwrap();
    age_file(&blob, 3600);
    // Never touched, whatever their age.
    for keep in [
        "xet/recon/ab/x.json",
        "xet/bind/model--org--m/anon/x",
        "xet/secret",
    ] {
        let p = dir.path().join(keep);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, vec![0u8; 10]).unwrap();
        age_file(&p, 10 * 86400);
    }

    let (status, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(status, 200, "{report}");
    // 600 + 300 + 300 = 1200 > 1000: the old range goes first (oldest), then 600 <= 900.
    assert_eq!(report["bytes_before"], 1200, "{report}");
    assert_eq!(report["evicted_blobs"], 1, "{report}");
    assert_eq!(report["bytes_after"], 600, "{report}");
    for f in ["0-10", "0-10.hashes", "0-10.verified"] {
        assert!(!xdir.join(f).exists(), "{f} evicted");
    }
    assert!(xdir.join("10-20").exists() && xdir.join("10-20.hashes").exists());
    assert!(blob.exists());
    for keep in [
        "xet/recon/ab/x.json",
        "xet/bind/model--org--m/anon/x",
        "xet/secret",
    ] {
        assert!(dir.path().join(keep).exists(), "{keep}");
    }

    // A range still downloading counts as partial bytes.
    std::fs::write(xdir.join("20-30.part"), vec![0u8; 70]).unwrap();
    let (_, usage) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/usage"), None).await;
    assert_eq!(usage["cache"]["xet_ranges"], 1, "{usage}");
    assert_eq!(usage["cache"]["xet_bytes"], 300, "{usage}");
    assert_eq!(usage["cache"]["partial_bytes"], 70, "{usage}");
    assert_eq!(usage["cache"]["used_bytes"], 670, "{usage}");
}

#[tokio::test]
async fn max_idle_expires_unused_files_without_a_size_limit() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let day = 86400;
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_idle = Some(hf_mirror::config::Age(Duration::from_secs(30 * day)));
    })
    .await;
    let blobs = dir.path().join("blobs");
    let name = |c: char| c.to_string().repeat(64);
    // a: unused for 40 days, b: 10 days, p: 40 days but pinned, l: 40 days with a live lock.
    for (c, age) in [
        ('a', 40 * day),
        ('b', 10 * day),
        ('p', 40 * day),
        ('l', 40 * day),
    ] {
        let p = blobs.join(name(c));
        std::fs::write(&p, vec![0u8; 100]).unwrap();
        age_file(&p, age);
    }
    // A live lock (fresh mtime): a download that just published, or a reader recording a hit.
    std::fs::write(blobs.join(format!("{}.lock", name('l'))), "other-node\n").unwrap();
    // An abandoned partial download, and one in progress.
    std::fs::write(blobs.join(format!("{}.part", name('e'))), vec![0u8; 10]).unwrap();
    age_file(&blobs.join(format!("{}.part", name('e'))), 3 * day);
    std::fs::write(blobs.join(format!("{}.part", name('f'))), vec![0u8; 10]).unwrap();
    // XET ranges: one idle for 31 days (with its siblings), one used today.
    let xorb = "cd".repeat(32);
    let xdir = dir.path().join("xet/xorbs/cd").join(&xorb);
    std::fs::create_dir_all(&xdir).unwrap();
    for (r, age) in [("0-10", 31 * day), ("10-20", 3600)] {
        let p = xdir.join(r);
        std::fs::write(&p, vec![0u8; 40]).unwrap();
        std::fs::write(xdir.join(format!("{r}.hashes")), vec![0u8; 10]).unwrap();
        std::fs::write(xdir.join(format!("{r}.verified")), b"").unwrap();
        age_file(&p, age);
    }
    let recon = dir.path().join("xet/recon/cd/x.json");
    std::fs::create_dir_all(recon.parent().unwrap()).unwrap();
    std::fs::write(&recon, b"{}").unwrap();
    age_file(&recon, 90 * day);

    let (status, _) = admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/keep"),
        Some(serde_json::json!({ "repos": [{ "repo": "org/model" }] })),
    )
    .await;
    assert_eq!(status, 200);
    std::fs::write(
        dir.path().join("projects/keep/pins.json"),
        serde_json::json!({ "repos": { "model:org/model@main": {
            "commit": COMMIT, "synced_at": 0,
            "files": [{ "path": "x", "etag": name('p'), "size": 100 }]
        }}})
        .to_string(),
    )
    .unwrap();

    let (status, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(status, 200, "{report}");
    // 4 blobs (400) + 2 parts (20) + 2 ranges (100) = 520. Gone: the stale part (10),
    // `a` (100) and the idle range (50): 360 left, although there is no size limit.
    assert_eq!(
        report["max_cache_size"],
        serde_json::Value::Null,
        "{report}"
    );
    assert_eq!(report["max_idle_secs"], 30 * day, "{report}");
    assert_eq!(report["bytes_before"], 520, "{report}");
    assert_eq!(report["expired_idle_blobs"], 2, "{report}");
    assert_eq!(report["expired_idle_bytes"], 150, "{report}");
    assert_eq!(report["evicted_blobs"], 2, "{report}");
    assert_eq!(report["bytes_after"], 360, "{report}");
    assert_eq!(report["over_limit"], false, "{report}");
    assert!(!blobs.join(name('a')).exists(), "idle past max_idle");
    assert!(blobs.join(name('b')).exists(), "used within max_idle");
    assert!(blobs.join(name('p')).exists(), "pinned");
    assert!(blobs.join(name('l')).exists(), "live lock");
    assert!(!blobs.join(format!("{}.part", name('e'))).exists());
    assert!(blobs.join(format!("{}.part", name('f'))).exists());
    for f in ["0-10", "0-10.hashes", "0-10.verified"] {
        assert!(!xdir.join(f).exists(), "{f} expired");
    }
    assert!(xdir.join("10-20").exists() && xdir.join("10-20.hashes").exists());
    assert!(recon.exists(), "xet/recon is never touched");

    let (_, stats) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/stats"), None).await;
    assert_eq!(stats["eviction"]["enabled"], true, "{stats}");
    assert_eq!(stats["eviction"]["max_idle_secs"], 30 * day, "{stats}");

    // Nothing left to expire: a second pass is a no-op.
    let (_, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(report["expired_idle_blobs"], 0, "{report}");
}

#[tokio::test]
async fn max_idle_and_size_limit_combine() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(1000));
        c.max_idle = Some(hf_mirror::config::Age(Duration::from_secs(7 * 86400)));
    })
    .await;
    let blobs = dir.path().join("blobs");
    let name = |c: char| c.to_string().repeat(64);
    // a: idle 10 days (expires), b: 3 hours, c: 2 hours, d: just used. 1600 bytes.
    for (c, age) in [
        ('a', 10 * 86400),
        ('b', 3 * 3600),
        ('c', 2 * 3600),
        ('d', 0),
    ] {
        let p = blobs.join(name(c));
        std::fs::write(&p, vec![0u8; 400]).unwrap();
        age_file(&p, age);
    }
    let (status, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(status, 200, "{report}");
    // `a` expires (1200 left, still over 1000), then LRU takes `b` (800 <= 900).
    assert_eq!(report["expired_idle_blobs"], 1, "{report}");
    assert_eq!(report["evicted_blobs"], 2, "{report}");
    assert_eq!(report["bytes_after"], 800, "{report}");
    assert!(!blobs.join(name('a')).exists());
    assert!(!blobs.join(name('b')).exists());
    assert!(blobs.join(name('c')).exists() && blobs.join(name('d')).exists());
}

#[tokio::test]
async fn serving_a_blob_marks_it_recently_used_and_evicted_files_come_back() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(100_000));
    })
    .await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");
    let get = || async {
        client()
            .get(&url)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    };
    assert_eq!(get().await.as_ref(), hub.weights.as_slice());
    let blob = dir.path().join("blobs").join(hub.sha());
    let mtime = || std::fs::metadata(&blob).unwrap().modified().unwrap();

    age_file(&blob, 2 * 3600);
    let aged = mtime();
    assert_eq!(get().await.as_ref(), hub.weights.as_slice());
    assert!(
        mtime() > aged,
        "a cache hit refreshes the blob's last-used time"
    );

    age_file(&blob, 2 * 3600);
    let (_, report) =
        admin_json(reqwest::Method::POST, format!("{base}/_mirror/evict"), None).await;
    assert_eq!(report["evicted_blobs"], 1, "{report}");
    assert!(!blob.exists());

    // The next request downloads it again.
    let hits = hub.cdn_hits.load(Ordering::SeqCst);
    assert_eq!(get().await.as_ref(), hub.weights.as_slice());
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), hits + 1);

    let (_, stats) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/stats"), None).await;
    assert_eq!(stats["eviction"]["max_cache_size"], 100_000, "{stats}");
}

#[tokio::test]
async fn disk_usage_reports_free_space_and_size_per_repo() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(1_000_000));
    })
    .await;
    for file in ["weights.bin", "config.json"] {
        client()
            .get(format!("{base}/org/model/resolve/main/{file}"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    }
    // A blob no metadata refers to.
    std::fs::write(dir.path().join("blobs").join("f".repeat(64)), vec![0u8; 7]).unwrap();

    // Same repo cached under another capitalization: merged, files counted once.
    let meta = dir.path().join("meta/files");
    let src = meta.join("models--org--model").join(COMMIT);
    let dst = meta.join("models--ORG--Model").join(COMMIT);
    std::fs::create_dir_all(&dst).unwrap();
    for e in std::fs::read_dir(&src).unwrap().flatten() {
        if e.path().is_file() {
            std::fs::copy(e.path(), dst.join(e.file_name())).unwrap();
        }
    }

    let (status, u) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/usage"), None).await;
    assert_eq!(status, 200, "{u}");
    let total = (hub.weights.len() + CONFIG_JSON.len()) as u64;
    assert!(
        u["repos"][0]["repo"]
            .as_str()
            .unwrap()
            .eq_ignore_ascii_case("org/model"),
        "{u}"
    );
    assert_eq!(u["repos"][0]["bytes"], total);
    assert_eq!(u["repos"][0]["files"], 2);
    assert_eq!(u["repos_total"], 1, "{u}");
    assert_eq!(u["repos"][0]["evictable_bytes"], total);
    assert_eq!(u["cache"]["used_bytes"], total + 7);
    assert_eq!(u["cache"]["unattributed_bytes"], 7);
    assert_eq!(u["cache"]["max_cache_size"], 1_000_000);
    let remaining = u["cache"]["remaining_bytes"].as_u64().unwrap();
    assert!(remaining <= 1_000_000 - total - 7, "{u}");
    assert!(u["filesystem"]["free_bytes"].as_u64().unwrap() > 0, "{u}");

    let resp = rpc(
        &base,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "disk_usage", "arguments": { "repo": "nothing-like-this" } }
        }),
    )
    .await;
    let v = &resp["result"]["structuredContent"];
    assert_eq!(v["repos"].as_array().unwrap().len(), 0, "{resp}");
    assert_eq!(v["cache"]["blobs"], 3);
}

/// Scrape `/metrics` at `url` and return the value of every sample, keyed by name+labels.
async fn scrape(url: String) -> std::collections::HashMap<String, f64> {
    let resp = client().get(url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/plain; version=0.0.4"));
    resp.text()
        .await
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|l| {
            let (k, v) = l.rsplit_once(' ').unwrap();
            (k.to_string(), v.parse().unwrap())
        })
        .collect()
}

#[tokio::test]
async fn metrics_count_hits_misses_bytes_and_latency() {
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.xet = false).await;
    let url = format!("{base}/org/model/resolve/main/weights.bin");

    let m0 = scrape(format!("{base}/metrics")).await;
    assert_eq!(m0["hfmirror_cache_hits_total"], 0.0);
    assert_eq!(m0["hfmirror_cache_blobs"], 0.0);
    assert_eq!(m0["hfmirror_upstream_request_duration_seconds_count"], 0.0);
    assert!(m0.contains_key(&format!(
        "hfmirror_build_info{{version=\"{}\"}}",
        env!("CARGO_PKG_VERSION")
    )));
    assert!(!m0.contains_key("hfmirror_max_cache_size_bytes"));

    // Miss: downloaded while served.
    let body = client()
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.len(), 300_000);
    // Hit: from the cache, and a range of it.
    let body = client()
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.len(), 300_000);
    let part = client()
        .get(&url)
        .header(header::RANGE, "bytes=0-99")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(part.len(), 100);
    // A 404 upstream is counted as a 4xx error.
    let missing = client()
        .get(format!("{base}/org/model/resolve/main/missing.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);

    let m = scrape(format!("{base}/metrics")).await;
    assert_eq!(m["hfmirror_cache_misses_total"], 1.0);
    assert_eq!(m["hfmirror_cache_hits_total"], 2.0);
    assert_eq!(m["hfmirror_upstream_bytes_total"], 300_000.0);
    assert_eq!(
        m["hfmirror_served_bytes_total{source=\"upstream\"}"],
        300_000.0
    );
    assert_eq!(
        m["hfmirror_served_bytes_total{source=\"cache\"}"],
        300_100.0
    );
    assert_eq!(
        m["hfmirror_upstream_errors_total{kind=\"status_4xx\"}"],
        1.0
    );
    assert_eq!(m["hfmirror_upstream_errors_total{kind=\"connect\"}"], 0.0);
    // 4 metadata HEADs + 1 file GET, each timed once.
    let count = m["hfmirror_upstream_request_duration_seconds_count"];
    assert_eq!(count, 5.0);
    assert_eq!(
        m["hfmirror_upstream_request_duration_seconds_bucket{le=\"+Inf\"}"],
        count
    );
    assert!(m["hfmirror_upstream_request_duration_seconds_sum"] > 0.0);
    // Cache-size gauges are not rescanned on every scrape...
    assert_eq!(m["hfmirror_cache_blobs"], 0.0);

    // ...but a fresh process sharing the cache sees the blob on its first scrape.
    let other = mirror(&hub, dir.path(), |c| {
        c.xet = false;
        c.max_cache_size = Some(hf_mirror::projects::ByteSize(1 << 30));
    })
    .await;
    let m = scrape(format!("{other}/metrics")).await;
    assert_eq!(m["hfmirror_cache_blobs"], 1.0);
    assert_eq!(m["hfmirror_cache_blob_bytes"], 300_000.0);
    assert_eq!(m["hfmirror_max_cache_size_bytes"], (1u64 << 30) as f64);

    // The download task has let go of its in-flight slot.
    for _ in 0..100 {
        let m = scrape(format!("{base}/metrics")).await;
        if m["hfmirror_downloads_in_flight"] == 0.0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("download still counted in flight");
}

#[tokio::test]
async fn metrics_listen_moves_metrics_off_the_main_port() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        cache_dir: dir.path().to_path_buf(),
        upstream: format!("http://{}", hub.addr.lock().unwrap().unwrap()),
        metrics_listen: Some("127.0.0.1:0".parse().unwrap()),
        xet: false,
        ..Default::default()
    };
    let apps = hf_mirror::server::apps(config).unwrap();
    let main = format!("http://{}", spawn(apps.main).await);
    let metrics = format!("http://{}", spawn(apps.metrics.unwrap()).await);

    // Gone from the public port.
    let resp = client()
        .get(format!("{main}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    // Served on the metrics port, whatever the Host (Prometheus scrapes by IP:port), and
    // sharing state with the main app.
    client()
        .get(format!("{main}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let resp = client()
        .get(format!("{metrics}/metrics"))
        .header(header::HOST, "attacker.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let m = scrape(format!("{metrics}/metrics")).await;
    assert_eq!(m["hfmirror_cache_misses_total"], 1.0);
    let resp = client()
        .get(format!("{metrics}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // Nothing else is reachable there.
    let resp = client()
        .get(format!("{metrics}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    // The main port still checks Host.
    let resp = client()
        .get(format!("{main}/health"))
        .header(header::HOST, "attacker.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 421);
}

#[tokio::test]
async fn upstream_body_and_send_failures_are_counted_once() {
    let hub = fake_hub(1_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.admin_token = Some(ADMIN.into())).await;
    // 200 with a truncated JSON body: one `body` error, no status error.
    let (status, _) = admin_json(
        reqwest::Method::GET,
        format!("{base}/_mirror/search?q=x&type=dataset"),
        None,
    )
    .await;
    assert_eq!(status, 502);
    let m = scrape(format!("{base}/metrics")).await;
    assert_eq!(m["hfmirror_upstream_errors_total{kind=\"body\"}"], 1.0);
    assert_eq!(m["hfmirror_upstream_errors_total{kind=\"connect\"}"], 0.0);

    // Upstream unreachable: counted once, as `connect`, never as `body`.
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = closed.local_addr().unwrap();
    drop(closed);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.upstream = format!("http://{dead}");
    })
    .await;
    let (status, _) = admin_json(
        reqwest::Method::GET,
        format!("{base}/_mirror/search?q=x"),
        None,
    )
    .await;
    assert_eq!(status, 502);
    let m = scrape(format!("{base}/metrics")).await;
    assert_eq!(m["hfmirror_upstream_errors_total{kind=\"connect\"}"], 1.0);
    assert_eq!(m["hfmirror_upstream_errors_total{kind=\"body\"}"], 0.0);
}

async fn get_weights(base: &str) -> Vec<u8> {
    let resp = client()
        .get(format!("{base}/org/model/resolve/main/weights.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    resp.bytes().await.unwrap().to_vec()
}

async fn wait_for(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn project_stores_hold_exactly_the_pinned_files() {
    use std::os::unix::fs::MetadataExt;
    let hub = fake_hub(300_000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.project_storage = hf_mirror::config::ProjectStorage::Directories;
    })
    .await;
    let shared = dir.path().join("blobs").join(hub.sha());
    let store = |p: &str| dir.path().join("stores").join(p).join("blobs");

    // Cached by a client first: the sync then moves it out of the shared cache.
    assert_eq!(get_weights(&base).await, hub.weights);
    assert!(shared.is_file());
    for name in ["llms", "other"] {
        let (status, p) = admin_json(
            reqwest::Method::PUT,
            format!("{base}/_mirror/projects/{name}"),
            Some(serde_json::json!({ "repos": [{ "repo": "org/model" }] })),
        )
        .await;
        assert_eq!(status, 200, "{p}");
        assert_eq!(p["storage"]["mode"], "directories");
    }
    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/llms/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "llms").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    assert!(
        p["last_run"]["storage"]
            .as_str()
            .unwrap()
            .contains("2 files placed"),
        "{p}"
    );
    assert_eq!(p["storage"]["files"], 2, "{p}");
    assert_eq!(p["pinned_files"], 2, "{p}");
    assert!(store("llms").join(hub.sha()).is_file());
    assert!(!shared.exists(), "moved out of the shared cache");

    // Served from the store, without downloading again.
    let hits = hub.cdn_hits.load(Ordering::SeqCst);
    assert_eq!(get_weights(&base).await, hub.weights);
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), hits);
    assert!(!shared.exists());

    // A second project pinning the same file gets its own link to it.
    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/other/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "other").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    let (a, b) = (
        std::fs::metadata(store("llms").join(hub.sha())).unwrap(),
        std::fs::metadata(store("other").join(hub.sha())).unwrap(),
    );
    assert_eq!(a.ino(), b.ino(), "same filesystem: hard link, no copy");
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), hits);

    // Disk usage counts store files for their repo, not against the shared cache.
    let (_, usage) = admin_json(reqwest::Method::GET, format!("{base}/_mirror/usage"), None).await;
    assert_eq!(usage["project_storage"], "directories", "{usage}");
    assert_eq!(usage["cache"]["blob_bytes"], 0, "{usage}");
    assert_eq!(
        usage["repos"][0]["project_store_bytes"],
        (hub.weights.len() + CONFIG_JSON.len()) as u64,
        "{usage}"
    );
    // Metrics keep the shared cache (what max_cache_size covers) apart from the stores,
    // which count once per store.
    let m = scrape(format!("{base}/metrics")).await;
    assert_eq!(m["hfmirror_cache_blob_bytes"], 0.0);
    assert_eq!(m["hfmirror_project_store_blobs"], 4.0);
    assert_eq!(
        m["hfmirror_project_store_bytes"],
        (2 * (hub.weights.len() + CONFIG_JSON.len())) as f64
    );

    // Deleting a project empties and removes its store; the other one keeps its copy.
    admin_json(
        reqwest::Method::DELETE,
        format!("{base}/_mirror/projects/llms"),
        None,
    )
    .await;
    let gone = dir.path().join("stores/llms");
    wait_for("the deleted project's store to go", || !gone.exists()).await;
    assert!(store("other").join(hub.sha()).is_file());
    assert!(!shared.exists());

    // Unpinned by a new definition: back to the shared cache, where eviction applies.
    admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/other"),
        Some(serde_json::json!({ "repos": [{ "repo": "org/model", "include": ["*.json"] }] })),
    )
    .await;
    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/other/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "other").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    assert!(!store("other").join(hub.sha()).exists());
    assert!(shared.is_file(), "released to the shared cache");
    assert_eq!(get_weights(&base).await, hub.weights);
    assert_eq!(hub.cdn_hits.load(Ordering::SeqCst), hits);
}

#[tokio::test]
async fn dataset_stores_are_only_used_once_mounted() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| {
        c.admin_token = Some(ADMIN.into());
        c.project_storage = hf_mirror::config::ProjectStorage::Datasets;
    })
    .await;
    admin_json(
        reqwest::Method::PUT,
        format!("{base}/_mirror/projects/llms"),
        Some(serde_json::json!({ "repos": [{ "repo": "org/model" }] })),
    )
    .await;
    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/llms/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "llms").await;
    assert_eq!(p["last_run"]["status"], "done", "{p}");
    assert_eq!(p["storage"]["ready"], false, "{p}");
    assert!(
        p["last_run"]["storage"]
            .as_str()
            .unwrap()
            .contains("not a dataset of its own"),
        "{p}"
    );
    // Not created by the mirror (the host creates the dataset), files stay shared and pinned.
    assert!(!dir.path().join("stores/llms").exists());
    assert!(dir.path().join("blobs").join(hub.sha()).is_file());
    assert_eq!(p["pinned_files"], 2);

    // A plain directory where the dataset should be (not mounted) is not used either.
    std::fs::create_dir_all(dir.path().join("stores/llms")).unwrap();
    admin_json(
        reqwest::Method::POST,
        format!("{base}/_mirror/projects/llms/sync"),
        None,
    )
    .await;
    let p = wait_project(&base, "llms").await;
    assert_eq!(p["storage"]["ready"], false, "{p}");
    assert!(!dir.path().join("stores/llms/blobs").exists());
}

#[tokio::test]
async fn xet_hashes_are_stripped_from_every_listing_when_xet_is_off() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.xet = false).await;
    let paths_info = client()
        .post(format!("{base}/api/models/org/model/paths-info/main"))
        .body("paths=weights.bin")
        .send()
        .await
        .unwrap();
    let streamed = client()
        .get(format!("{base}/api/models/org/model/tree/main"))
        .send()
        .await
        .unwrap();
    for resp in [paths_info, streamed] {
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        assert!(body.contains("weights.bin"), "{body}");
        assert!(!body.contains("xetHash"), "{body}");
    }

    // HEAD reports the length of the GET: that of upstream, or that of the filtered
    // listing when `xetHash` was stripped, never that of its own empty body.
    for path in ["/api/models/org/model", "/api/models/org/model/tree/v1"] {
        let get = client()
            .get(format!("{base}{path}"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let head = client().head(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(head.status(), 200);
        assert_eq!(
            head.headers()["content-length"].to_str().unwrap(),
            get.len().to_string(),
            "{path}"
        );
    }
    // An answer of unknown length keeps an unknown length, not a length of 0.
    let head = client()
        .head(format!("{base}/api/models/org/model/tree/broken"))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 500);
    assert!(!head.headers().contains_key("content-length"));

    // With XET on, listings keep their hashes (the mirror serves XET itself).
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&hub, dir.path(), |c| c.xet = true).await;
    let body = client()
        .post(format!("{base}/api/models/org/model/paths-info/main"))
        .body("paths=weights.bin")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("xetHash"), "{body}");
}

#[tokio::test]
async fn stale_api_answers_cached_with_xet_on_lose_xet_hashes_when_it_is_off() {
    let hub = fake_hub(1000).await;
    let dir = tempfile::tempdir().unwrap();
    let url = "/api/models/org/model/tree/v1";
    let on = mirror(&hub, dir.path(), |c| c.xet = true).await;
    let body = client()
        .get(format!("{on}{url}"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("xetHash"), "{body}");

    let off = mirror(&hub, dir.path(), |c| {
        c.xet = false;
        c.offline = true;
    })
    .await;
    let resp = client().get(format!("{off}{url}")).send().await.unwrap();
    assert_eq!(resp.headers()["x-mirror-cache"], "stale");
    let body = resp.text().await.unwrap();
    assert!(body.contains("weights.bin"), "{body}");
    assert!(!body.contains("xetHash"), "{body}");
}
