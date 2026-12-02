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

#[derive(Default)]
struct Hub {
    addr: Mutex<Option<SocketAddr>>,
    weights: Vec<u8>,
    cdn_hits: AtomicUsize,
    cdn_ranges: Mutex<Vec<String>>,
    down: AtomicBool,
    corrupt: AtomicBool,
    corrupt_once: AtomicBool,
    slow: AtomicBool,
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
    let base = mirror(&hub, dir.path(), |_| {}).await;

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
