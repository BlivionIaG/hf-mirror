//! End-to-end tests of the XET chunk cache, against a fake Hub + XET CAS.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use sha2::Digest;

use hf_mirror::config::Config;
use hf_mirror::xet::{chunk_hash, file_hash, hash_hex};

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const XORB: &str = "ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12";
const UPSTREAM_TOKEN: &str = "upstream-secret-cas-token";

struct Upstream {
    addr: Mutex<Option<SocketAddr>>,
    content: Vec<u8>,
    /// The xorb range holding the file's 3 chunks, serialized.
    segment: Vec<u8>,
    file_hash: String,
    down: AtomicBool,
    corrupt: AtomicBool,
    /// Describe the file as two terms (chunks 0-1, then chunk 2) instead of one.
    split: AtomicBool,
    /// With `split`, declare term lengths that are wrong but add up to the right total.
    misstate_lengths: AtomicBool,
    recon_calls: AtomicUsize,
    xorb_fetches: AtomicUsize,
}

/// Sizes of the file's three chunks.
const CHUNK_SIZES: [usize; 3] = [1000, 5000, 700];

/// One serialized chunk: 8-byte header + data (stored uncompressed, or as an LZ4 frame).
fn serialize_chunk(data: &[u8], lz4: bool) -> Vec<u8> {
    let payload = if lz4 {
        let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
        std::io::Write::write_all(&mut enc, data).unwrap();
        enc.finish().unwrap()
    } else {
        data.to_vec()
    };
    let mut out = vec![0u8];
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes()[..3]);
    out.push(if lz4 { 1 } else { 0 });
    out.extend_from_slice(&(data.len() as u32).to_le_bytes()[..3]);
    out.extend_from_slice(&payload);
    out
}

impl Upstream {
    fn addr(&self) -> SocketAddr {
        self.addr.lock().unwrap().unwrap()
    }

    fn recon(&self) -> serde_json::Value {
        let end = self.segment.len() - 1;
        let terms = if self.split.load(Ordering::SeqCst) {
            let first = CHUNK_SIZES[0] + CHUNK_SIZES[1];
            let shift = if self.misstate_lengths.load(Ordering::SeqCst) {
                500
            } else {
                0
            };
            serde_json::json!([
                {"hash": XORB, "unpacked_length": first + shift, "range": {"start": 0, "end": 2}},
                {"hash": XORB, "unpacked_length": CHUNK_SIZES[2] - shift, "range": {"start": 2, "end": 3}},
            ])
        } else {
            serde_json::json!([{"hash": XORB, "unpacked_length": self.content.len(), "range": {"start": 0, "end": 3}}])
        };
        serde_json::json!({
            "offset_into_first_range": 0,
            "terms": terms,
            "fetch_info": {XORB: [{
                "range": {"start": 0, "end": 3},
                "url": format!("http://{}/xorbs/{XORB}?sig=presigned", self.addr()),
                "url_range": {"start": 0, "end": end},
            }]},
        })
    }
}

async fn upstream_handler(State(up): State<Arc<Upstream>>, req: Request) -> Response {
    if up.down.load(Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let path = req.uri().path().to_string();
    let sha = hex::encode(sha2::Sha256::digest(&up.content));
    if path == "/org/model/resolve/main/w.bin"
        || path == format!("/org/model/resolve/{COMMIT}/w.bin")
    {
        return Response::builder()
            .status(302)
            .header("x-repo-commit", COMMIT)
            .header("x-linked-etag", format!("\"{sha}\""))
            .header("x-linked-size", up.content.len())
            .header("x-xet-hash", &up.file_hash)
            .header(
                "x-xet-refresh-route",
                format!(
                    "http://{}/api/models/org/model/xet-read-token/{COMMIT}",
                    up.addr()
                ),
            )
            .header("location", format!("http://{}/cdn/w", up.addr()))
            .body(Body::empty())
            .unwrap();
    }
    if path == "/cdn/w" {
        return Body::from(up.content.clone()).into_response();
    }
    if path.starts_with("/api/models/org/") && path.contains("/xet-read-token/") {
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        let cas = format!("http://{}/cas", up.addr());
        return Response::builder()
            .header("x-xet-cas-url", &cas)
            .header("x-xet-access-token", UPSTREAM_TOKEN)
            .header("x-xet-token-expiration", exp)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"casUrl": cas, "accessToken": UPSTREAM_TOKEN, "exp": exp})
                    .to_string(),
            ))
            .unwrap();
    }
    if path.contains("/xet-write-token/") {
        return axum::Json(serde_json::json!({"accessToken": "upstream-write-token"}))
            .into_response();
    }
    if path == "/api/models/org/model/tree/main" {
        return axum::Json(serde_json::json!([
            {"type": "file", "path": "w.bin", "size": up.content.len(), "xetHash": up.file_hash,
             "lfs": {"oid": sha, "size": up.content.len()}},
        ]))
        .into_response();
    }
    if path == format!("/cas/v1/reconstructions/{}", up.file_hash) {
        let auth = req.headers().get(header::AUTHORIZATION);
        if auth.is_none_or(|v| v != format!("Bearer {UPSTREAM_TOKEN}").as_str()) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        up.recon_calls.fetch_add(1, Ordering::SeqCst);
        return axum::Json(up.recon()).into_response();
    }
    if path == format!("/xorbs/{XORB}") {
        up.xorb_fetches.fetch_add(1, Ordering::SeqCst);
        let range = req.headers()[header::RANGE].to_str().unwrap().to_string();
        let (a, b) = range.trim_start_matches("bytes=").split_once('-').unwrap();
        let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
        let mut data = up.segment[a..=b].to_vec();
        if up.corrupt.load(Ordering::SeqCst) {
            // Still well-formed chunks (the first one is stored uncompressed), wrong content.
            data[20] ^= 0xff;
        }
        return Response::builder()
            .status(206)
            .header("content-range", format!("bytes {a}-{b}/*"))
            .body(Body::from(data))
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

async fn upstream() -> Arc<Upstream> {
    let chunks: Vec<Vec<u8>> = vec![
        (0..1000).map(|i| (i * 7 % 251) as u8).collect(),
        vec![42u8; 5000],
        (0..700).map(|i| (i * 13 % 239) as u8).collect(),
    ];
    let leaves: Vec<_> = chunks
        .iter()
        .map(|c| (chunk_hash(c), c.len() as u64))
        .collect();
    let mut segment = serialize_chunk(&chunks[0], false);
    segment.extend(serialize_chunk(&chunks[1], true));
    segment.extend(serialize_chunk(&chunks[2], false));
    let up = Arc::new(Upstream {
        addr: Mutex::new(None),
        content: chunks.concat(),
        segment,
        file_hash: hash_hex(&file_hash(&leaves)),
        down: AtomicBool::new(false),
        corrupt: AtomicBool::new(false),
        split: AtomicBool::new(false),
        misstate_lengths: AtomicBool::new(false),
        recon_calls: AtomicUsize::new(0),
        xorb_fetches: AtomicUsize::new(0),
    });
    let addr = spawn(
        Router::new()
            .fallback(upstream_handler)
            .with_state(up.clone()),
    )
    .await;
    *up.addr.lock().unwrap() = Some(addr);
    up
}

async fn mirror(up: &Upstream, cache: &std::path::Path, tweak: impl FnOnce(&mut Config)) -> String {
    let mut config = Config {
        cache_dir: cache.to_path_buf(),
        upstream: format!("http://{}", up.addr()),
        revision_ttl_secs: 0,
        xet: true,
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

/// What `huggingface_hub` + `hf_xet` do: HEAD, token, reconstruction. Returns (token, recon).
async fn xet_start(base: &str) -> (String, serde_json::Value) {
    let head = client()
        .head(format!("{base}/org/model/resolve/main/w.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 200);
    let file = head.headers()["x-xet-hash"].to_str().unwrap().to_string();
    let route = head.headers()["x-xet-refresh-route"]
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(
        route,
        format!("{base}/api/models/org/model/xet-read-token/{COMMIT}")
    );
    let token = get_token(&route).await;
    let recon = reconstruction(base, &token, &file).await;
    (token, recon)
}

async fn get_token(route: &str) -> String {
    let resp = client().get(route).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let headers = format!("{:?}", resp.headers());
    let body: serde_json::Value = resp.json().await.unwrap();
    // The upstream token (made from the mirror's HF_TOKEN) never reaches clients.
    assert!(!headers.contains(UPSTREAM_TOKEN) && !body.to_string().contains(UPSTREAM_TOKEN));
    assert!(body["casUrl"].as_str().unwrap().ends_with("/_xet"));
    body["accessToken"].as_str().unwrap().to_string()
}

async fn reconstruction(base: &str, token: &str, file: &str) -> serde_json::Value {
    let resp = client()
        .get(format!("{base}/_xet/v1/reconstructions/{file}"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    resp.json().await.unwrap()
}

fn fetch_url(recon: &serde_json::Value) -> (String, String) {
    let info = &recon["fetch_info"][XORB][0];
    let range = format!(
        "bytes={}-{}",
        info["url_range"]["start"], info["url_range"]["end"]
    );
    (info["url"].as_str().unwrap().to_string(), range)
}

async fn fetch(url: &str, range: &str) -> (StatusCode, Vec<u8>) {
    let resp = client()
        .get(url)
        .header(header::RANGE, range)
        .send()
        .await
        .unwrap();
    (resp.status(), resp.bytes().await.unwrap().to_vec())
}

async fn wait_for(path: &std::path::Path, present: bool) {
    for _ in 0..100 {
        if path.exists() == present {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} never became {present}", path.display());
}

fn segment_path(cache: &std::path::Path) -> std::path::PathBuf {
    cache.join(format!("xet/xorbs/{}/{XORB}/0-3", &XORB[..2]))
}

#[tokio::test]
async fn xet_clients_fetch_chunks_through_the_mirror_once() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |_| {}).await;

    let (token, recon) = xet_start(&base).await;
    assert_eq!(recon["terms"][0]["hash"], XORB);
    let (url, range) = fetch_url(&recon);
    assert!(url.starts_with(&format!("{base}/_xet/fetch/{XORB}/0-3?c=")));
    assert!(!url.contains("presigned"), "upstream URL leaked: {url}");

    let (status, body) = fetch(&url, &range).await;
    assert_eq!(status, 206);
    assert_eq!(body, up.segment);
    // Chunks are verified against the file's XET hash once all are in.
    wait_for(
        &dir.path()
            .join(format!("xet/xorbs/{}/{XORB}/0-3.verified", &XORB[..2])),
        true,
    )
    .await;

    // Another client: served from the cache.
    let recon2 = reconstruction(&base, &token, &up.file_hash).await;
    let (url2, range2) = fetch_url(&recon2);
    assert_eq!(
        fetch(&url2, &range2).await,
        (StatusCode::PARTIAL_CONTENT, up.segment.clone())
    );
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 1);

    // The v2 API (which hf_xet tries first) describes the same ranges.
    let v2: serde_json::Value = client()
        .get(format!("{base}/_xet/v2/reconstructions/{}", up.file_hash))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v2["xorbs"][XORB][0]["ranges"][0]["chunks"]["end"], 3);
    assert!(v2["xorbs"][XORB][0]["url"]
        .as_str()
        .unwrap()
        .starts_with(&base));

    // Upstream down: the cached reconstruction and chunks are still served, and new tokens
    // still issued (without an upstream token inside).
    up.down.store(true, Ordering::SeqCst);
    let (_, recon3) = xet_start(&base).await;
    let (url3, range3) = fetch_url(&recon3);
    assert_eq!(fetch(&url3, &range3).await.1, up.segment);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 1);

    let metrics = client()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("hfmirror_xet_range_hits_total 2"),
        "{metrics}"
    );
    assert!(
        metrics.contains("hfmirror_xet_files_verified_total 1"),
        "{metrics}"
    );
    // Range bytes are counted both ways: fetched once upstream, served three times.
    let n = up.segment.len();
    assert!(
        metrics.contains(&format!("hfmirror_upstream_bytes_total {n}\n")),
        "{metrics}"
    );
    assert!(
        metrics.contains(&format!(
            "hfmirror_served_bytes_total{{source=\"upstream\"}} {n}\n"
        )),
        "{metrics}"
    );
    assert!(
        metrics.contains(&format!(
            "hfmirror_served_bytes_total{{source=\"cache\"}} {}\n",
            2 * n
        )),
        "{metrics}"
    );
}

#[tokio::test]
async fn xet_tokens_and_urls_are_checked() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |_| {}).await;
    let (token, recon) = xet_start(&base).await;
    let file = up.file_hash.clone();
    let recon_status = |base: String, token: Option<String>| {
        let file = file.clone();
        async move {
            let mut req = client().get(format!("{base}/_xet/v1/reconstructions/{file}"));
            if let Some(t) = token {
                req = req.bearer_auth(t);
            }
            req.send().await.unwrap().status()
        }
    };
    assert_eq!(recon_status(base.clone(), None).await, 401);
    assert_eq!(
        recon_status(base.clone(), Some("garbage".into())).await,
        401
    );
    let mut forged = token.clone();
    forged.pop();
    forged.push(if token.ends_with('A') { 'B' } else { 'A' });
    assert_eq!(recon_status(base.clone(), Some(forged)).await, 401);

    // Fetch URLs can't be pointed elsewhere: tampered or moved capabilities are refused with
    // 403 (what makes hf_xet ask for fresh URLs).
    let (url, range) = fetch_url(&recon);
    let tampered = format!("{}x", &url[..url.len() - 1]);
    assert_eq!(fetch(&tampered, &range).await.0, 403);
    let moved = url.replace("/0-3?", "/0-2?");
    assert_eq!(fetch(&moved, &range).await.0, 403);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 0);

    // Writes are never proxied (upstream would hand out a CAS write token for HF_TOKEN).
    let resp = client()
        .get(format!("{base}/api/models/org/model/xet-write-token/main"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 405);
    assert!(!resp.text().await.unwrap().contains("upstream-write-token"));

    // A second node sharing the cache accepts the same tokens, but its own deny rules apply
    // to the token route, reconstructions and fetches alike.
    let denying = mirror(&up, dir.path(), |c| {
        c.access.deny = vec!["org/model".into()]
    })
    .await;
    assert_eq!(
        recon_status(denying.clone(), Some(token.clone())).await,
        403
    );
    let denied_url = url.replace(&base, &denying);
    assert_eq!(fetch(&denied_url, &range).await.0, 403);
    let resp = client()
        .get(format!(
            "{denying}/api/models/org/model/xet-read-token/main"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    let other_node = mirror(&up, dir.path(), |_| {}).await;
    assert_eq!(recon_status(other_node, Some(token.clone())).await, 200);

    // Offline, a token for another repo can't read this file's cached reconstruction.
    let other_token = get_token(&format!("{base}/api/models/org/other/xet-read-token/main")).await;
    up.down.store(true, Ordering::SeqCst);
    assert_eq!(recon_status(base.clone(), Some(other_token)).await, 504);
    assert_eq!(recon_status(base.clone(), Some(token)).await, 200);
}

#[tokio::test]
async fn corrupt_xet_chunks_are_dropped() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |_| {}).await;
    up.corrupt.store(true, Ordering::SeqCst);
    let (_, recon) = xet_start(&base).await;
    let (url, range) = fetch_url(&recon);
    // Well-formed chunks pass through, but don't hash to the file hash: dropped. (The client
    // gets an error instead of the bytes if that happens before its last bytes are sent.)
    let _ = client()
        .get(&url)
        .header(header::RANGE, &range)
        .send()
        .await
        .unwrap()
        .bytes()
        .await;
    let segment = segment_path(dir.path());
    wait_for(&segment, false).await;
    assert!(!segment.with_extension("verified").exists());

    // The next request downloads a good copy.
    up.corrupt.store(false, Ordering::SeqCst);
    assert_eq!(fetch(&url, &range).await.1, up.segment);
    wait_for(
        &dir.path()
            .join(format!("xet/xorbs/{}/{XORB}/0-3.verified", &XORB[..2])),
        true,
    )
    .await;
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 2);
}

/// A plain HTTP GET (no `hf_xet`) of the XET file, optionally with a `Range`.
async fn plain_get(base: &str, range: Option<&str>) -> reqwest::Response {
    let mut req = client().get(format!("{base}/org/model/resolve/main/w.bin"));
    if let Some(r) = range {
        req = req.header(header::RANGE, r);
    }
    req.send().await.unwrap()
}

/// Whether anything (finished or partial) was written to `blobs/`.
fn blobs_used(cache: &std::path::Path) -> bool {
    std::fs::read_dir(cache.join("blobs"))
        .map(|mut d| d.next().is_some())
        .unwrap_or(false)
}

#[tokio::test]
async fn plain_http_downloads_are_rebuilt_from_the_chunk_cache() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    let content = up.content.clone();

    // Cold, a range cut inside chunks (chunk 0 is bytes 0-999, chunk 1 is 1000-5999).
    let resp = plain_get(&base, Some("bytes=500-1499")).await;
    assert_eq!(resp.status(), 206);
    assert_eq!(
        resp.headers()[header::CONTENT_RANGE],
        format!("bytes 500-1499/{}", content.len()).as_str()
    );
    assert_eq!(resp.bytes().await.unwrap(), content[500..1500]);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 1);
    wait_for(&segment_path(dir.path()).with_extension("verified"), true).await;

    // The whole file and a suffix range: from the cached chunks, nothing new upstream.
    let resp = plain_get(&base, None).await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()[header::CONTENT_LENGTH],
        content.len().to_string().as_str()
    );
    assert_eq!(resp.bytes().await.unwrap(), content);
    let resp = plain_get(&base, Some("bytes=-100")).await;
    assert_eq!(resp.status(), 206);
    assert_eq!(resp.bytes().await.unwrap(), content[content.len() - 100..]);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 1);

    // One copy for both kinds of clients: nothing in blobs/, and hf_xet reads the same ranges.
    assert!(!blobs_used(dir.path()), "a whole copy went to blobs/");
    let (_, recon) = xet_start(&base).await;
    let (url, range) = fetch_url(&recon);
    assert_eq!(fetch(&url, &range).await.1, up.segment);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 1);

    // Upstream down: still served, from the cached reconstruction and chunks.
    up.down.store(true, Ordering::SeqCst);
    assert_eq!(plain_get(&base, None).await.bytes().await.unwrap(), content);
    assert!(!blobs_used(dir.path()));
}

#[tokio::test]
async fn plain_http_from_chunks_never_completes_a_corrupt_file() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    up.corrupt.store(true, Ordering::SeqCst);
    // Well-formed chunks with the wrong content: they don't hash to the file, so the last
    // bytes are never sent and the ranges are dropped.
    let body = plain_get(&base, None).await.bytes().await;
    let complete = matches!(&body, Ok(b) if b.len() == up.content.len());
    assert!(!complete, "a corrupt file was sent in full");
    wait_for(&segment_path(dir.path()), false).await;
    let corrupt_fetches = up.xorb_fetches.load(Ordering::SeqCst);
    assert!(corrupt_fetches >= 1);

    // The next request downloads a good copy.
    up.corrupt.store(false, Ordering::SeqCst);
    assert_eq!(
        plain_get(&base, None).await.bytes().await.unwrap(),
        up.content
    );
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), corrupt_fetches + 1);
    assert!(!blobs_used(dir.path()));
}

#[tokio::test]
async fn plain_http_from_chunks_checks_the_bytes_it_sends_not_range_markers() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    assert_eq!(
        plain_get(&base, None).await.bytes().await.unwrap(),
        up.content
    );
    let segment = segment_path(dir.path());
    wait_for(&segment.with_extension("verified"), true).await;

    // The cached range goes bad on disk after it was verified (its `.hashes` and `.verified`
    // still vouch for it). Chunk 0 is stored uncompressed, so it still parses.
    let mut bytes = std::fs::read(&segment).unwrap();
    bytes[20] ^= 0xff;
    std::fs::write(&segment, bytes).unwrap();
    // A range that doesn't reach the end of the file isn't held back (as on the blob path).
    let resp = plain_get(&base, Some("bytes=2000-2999")).await;
    assert_eq!(resp.status(), 206);
    assert_eq!(resp.bytes().await.unwrap(), up.content[2000..3000]);
    let body = plain_get(&base, None).await.bytes().await;
    let complete = matches!(&body, Ok(b) if b.len() == up.content.len());
    assert!(!complete, "a corrupt file was sent in full");

    // The bad range is dropped, markers and all, so the next request gets a good copy.
    wait_for(&segment, false).await;
    assert!(!segment.with_extension("verified").exists());
    assert_eq!(
        plain_get(&base, None).await.bytes().await.unwrap(),
        up.content
    );
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn plain_http_from_chunks_slices_ranges_at_checked_term_offsets() {
    // Two terms, honest lengths: ranges spanning, inside and at the end of them are right,
    // including a suffix range whose first term is only needed for the hash.
    let up = upstream().await;
    up.split.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    let n = up.content.len();
    let resp = plain_get(&base, Some("bytes=-500")).await;
    assert_eq!(resp.status(), 206);
    assert_eq!(resp.bytes().await.unwrap(), up.content[n - 500..]);
    for (range, a, b) in [("bytes=5500-6499", 5500, 6500), ("bytes=0-99", 0, 100)] {
        let resp = plain_get(&base, Some(range)).await;
        assert_eq!(resp.bytes().await.unwrap(), up.content[a..b], "{range}");
    }
    assert_eq!(
        plain_get(&base, None).await.bytes().await.unwrap(),
        up.content
    );

    // Lengths that add up to the right total but put the term boundary 500 bytes late (the
    // last term "starts" at 6500 instead of 6000). Without a size check per term, `bytes=-200`
    // gets the right number of bytes from the wrong offset (chunk 2's first 200 bytes instead
    // of its last 200), and the chunks still hash to the file.
    let up = upstream().await;
    up.split.store(true, Ordering::SeqCst);
    up.misstate_lengths.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    let body = plain_get(&base, Some("bytes=-200")).await.bytes().await;
    assert!(
        !matches!(&body, Ok(b) if b.len() == 200),
        "bytes at unchecked offsets were sent in full: {:?}",
        body.map(|b| b == up.content[n - 200..])
    );
    let body = plain_get(&base, None).await.bytes().await;
    assert!(!matches!(&body, Ok(b) if b.len() == n));
    assert!(!blobs_used(dir.path()));
}

#[tokio::test]
async fn plain_http_from_chunks_falls_back_when_missing_chunks_cannot_be_fetched() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet_http_from_chunks = true).await;
    // The layout is cached and the repo bound to the file, but no chunk was fetched.
    let _ = xet_start(&base).await;
    assert!(!segment_path(dir.path()).exists());

    // Offline, that layout has no fetch URLs: the whole-file path answers (504) instead of a
    // 200 cut short.
    let offline = mirror(&up, dir.path(), |c| {
        c.xet_http_from_chunks = true;
        c.offline = true;
    })
    .await;
    assert_eq!(plain_get(&offline, None).await.status(), 504);
    assert_eq!(plain_get(&offline, Some("bytes=0-99")).await.status(), 504);
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn without_xet_http_from_chunks_plain_downloads_use_blobs() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |_| {}).await;
    assert_eq!(
        plain_get(&base, None).await.bytes().await.unwrap(),
        up.content
    );
    assert!(blobs_used(dir.path()));
    assert_eq!(up.xorb_fetches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn without_xet_files_are_served_whole_and_listings_hide_xet() {
    let up = upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let base = mirror(&up, dir.path(), |c| c.xet = false).await;
    let head = client()
        .head(format!("{base}/org/model/resolve/main/w.bin"))
        .send()
        .await
        .unwrap();
    assert!(head.headers().get("x-xet-hash").is_none());
    assert!(head.headers().get("x-xet-refresh-route").is_none());
    // Listings would make huggingface_hub skip the HEAD and go to XET directly.
    let tree: serde_json::Value = client()
        .get(format!("{base}/api/models/org/model/tree/main"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tree[0]["path"], "w.bin");
    assert!(tree[0].get("xetHash").is_none());
    let resp = client()
        .get(format!("{base}/api/models/org/model/xet-read-token/main"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    assert!(!resp.text().await.unwrap().contains(UPSTREAM_TOKEN));
    // Plain download still works.
    let body = client()
        .get(format!("{base}/org/model/resolve/main/w.bin"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.to_vec(), up.content);
}
