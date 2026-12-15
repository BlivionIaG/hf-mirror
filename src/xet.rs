//! Chunk-level XET cache: the mirror acts as a read-only XET CAS for `hf_xet` clients.
//!
//! The Hub stores large files as XET "xorbs": content-addressed blobs of compressed,
//! deduplicated chunks. `hf_xet` downloads a file by asking a CAS server for its
//! *reconstruction* (an ordered list of chunk ranges in xorbs, plus a URL for each range), then
//! fetching those byte ranges. With `xet = true` the mirror plays the CAS server:
//!
//! 1. `HEAD /{repo}/resolve/...` keeps upstream's `X-Xet-Hash` and points `X-Xet-Refresh-Route`
//!    at the mirror's `/api/{type}s/{repo}/xet-read-token/{rev}`.
//! 2. That route (allow/deny checked) gets an upstream CAS token and hands the client the
//!    mirror's own token instead: upstream's token sealed (encrypted + authenticated) with a key
//!    only the mirror nodes know, so clients never see a credential derived from `HF_TOKEN`.
//!    `casUrl` is the mirror's `/_xet`.
//! 3. `GET /_xet/v{1,2}/reconstructions/{file}` asks upstream (or the cache, when upstream is
//!    down or the mirror offline) and rewrites every fetch URL to the mirror's
//!    `/_xet/fetch/{xorb}/{start}-{end}?c=...`, where `c` seals the upstream URL, so the mirror
//!    only ever fetches what upstream told it to.
//! 4. `GET /_xet/fetch/...` serves the chunk range from the cache (any cached range of the same
//!    xorb that contains it will do), or downloads it once, whichever node or client asks.
//!
//! ```text
//! cache_dir/xet/
//!   secret                                   key sealing tokens (shared by all nodes)
//!   xorbs/<xx>/<xorb>/<start>-<end>          serialized chunks [start, end) of a xorb
//!   xorbs/<xx>/<xorb>/<start>-<end>.hashes   per chunk: hash, size, serialized size
//!   xorbs/<xx>/<xorb>/<start>-<end>.verified the chunks were part of a file whose XET hash matched
//!   recon/<xx>/<file>.json                   reconstruction of a file (without URLs)
//!   bind/<type>--<org>--<name>/<scope>/<file> this repo (for this token scope) contains that file
//! ```
//!
//! Integrity: a range is only published after every chunk decompressed to its declared size;
//! its chunk hashes are computed then. Chunk hashes can only be checked as a whole, against the
//! hash of a file made of them, so once all ranges of a file are present the mirror recomputes
//! the file's XET hash and marks the ranges `.verified` (or deletes them on mismatch).
//! Unverified ranges are only served for `UNVERIFIED_TTL` (the window for other clients
//! downloading the same file at the same time), then fetched again.
//!
//! Eviction-wise a range (`<start>-<end>` with its `.hashes` / `.verified` siblings) is the unit:
//! deleting one only makes the next request for it fetch it again.

#![allow(clippy::result_large_err)] // Err(Response) is the natural shape for handlers

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use axum::body::Body;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use base64::Engine;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::hub::RepoType;
use crate::metrics::{InFlight, Metrics, Source};
use crate::server::{error, hv, SharedState};
use crate::store::{sibling, Check, Download, FileMeta};

/// Unverified ranges are served to others for this long, then fetched again.
const UNVERIFIED_TTL: Duration = Duration::from_secs(6 * 3600);
/// A file found fully verified is not checked again for this long (unless one of its ranges is
/// downloaded meanwhile). Eviction keeps ranges used within its grace period, which is longer.
const RECHECK_VERIFIED: Duration = Duration::from_secs(5 * 60);
const _: () = assert!(RECHECK_VERIFIED.as_secs() <= crate::evict::GRACE.as_secs());
const MAX_VERIFIED_ENTRIES: usize = 10_000;
/// Upstream fetch URLs are presigned; don't rely on one older than this.
const UPSTREAM_URL_TTL: Duration = Duration::from_secs(30 * 60);
/// How long an upstream reconstruction (with its URLs) is reused before asking again.
const RECON_TTL: Duration = Duration::from_secs(10 * 60);
const MAX_RECON_ENTRIES: usize = 10_000;
/// Mirror tokens issued without an upstream token (offline / upstream down) expire quickly,
/// so clients come back for a real one once upstream is reachable.
const OFFLINE_TOKEN_TTL: Duration = Duration::from_secs(15 * 60);
const HASHES_ENTRY: usize = 40;

const DATA_KEY: [u8; 32] = [
    102, 151, 245, 119, 91, 149, 80, 222, 49, 53, 203, 172, 165, 151, 24, 28, 157, 228, 33, 16,
    155, 235, 43, 88, 180, 208, 176, 75, 147, 173, 242, 41,
];
const INTERNAL_NODE_KEY: [u8; 32] = [
    1, 126, 197, 199, 165, 71, 41, 150, 253, 148, 102, 102, 180, 138, 2, 230, 93, 221, 83, 111, 55,
    199, 109, 210, 248, 99, 82, 230, 74, 83, 113, 63,
];

pub fn routes() -> Router<SharedState> {
    Router::new()
        .route("/_xet/v1/reconstructions/{file}", get(reconstruction_v1))
        .route("/_xet/v2/reconstructions/{file}", get(reconstruction_v2))
        .route("/_xet/fetch/{xorb}/{range}", get(fetch))
}

// ---- wire types (same JSON as the XET CAS API) ---------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkRange {
    pub start: u32,
    pub end: u32,
}

/// Byte range with an *inclusive* end, like an HTTP `Range`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Term {
    pub hash: String,
    pub unpacked_length: u32,
    pub range: ChunkRange,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FetchInfo {
    pub range: ChunkRange,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    pub url_range: ByteRange,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recon {
    pub offset_into_first_range: u64,
    pub terms: Vec<Term>,
    pub fetch_info: BTreeMap<String, Vec<FetchInfo>>,
}

impl Recon {
    /// Every hash a valid id and every range sane, so they can be used in paths and math.
    fn is_valid(&self) -> bool {
        let range_ok = |r: &ChunkRange| r.start < r.end;
        self.terms
            .iter()
            .all(|t| is_hash(&t.hash) && range_ok(&t.range))
            && self.fetch_info.iter().all(|(x, infos)| {
                is_hash(x)
                    && infos
                        .iter()
                        .all(|i| range_ok(&i.range) && i.url_range.start <= i.url_range.end)
            })
    }

    fn without_urls(&self) -> Recon {
        let mut r = self.clone();
        for info in r.fetch_info.values_mut().flatten() {
            info.url.clear();
        }
        r
    }

    /// The fetch entry of `xorb` covering `range`.
    fn fetch_for(&self, xorb: &str, range: ChunkRange) -> Option<&FetchInfo> {
        self.fetch_info
            .get(xorb)?
            .iter()
            .find(|i| i.range.start <= range.start && range.end <= i.range.end)
    }
}

// ---- sealed tokens ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
#[serde(tag = "k")]
enum Claims {
    /// Given to clients as their CAS access token.
    #[serde(rename = "a")]
    Access {
        t: RepoType,
        r: String,
        /// Token scope (see `AppState::auth_scope`).
        s: Option<String>,
        exp: u64,
        /// Upstream CAS URL and token; absent for tokens issued while upstream is unreachable.
        cas: Option<String>,
        tok: Option<String>,
    },
    /// Capability to fetch one xorb range (embedded in fetch URLs).
    #[serde(rename = "f")]
    Fetch {
        t: RepoType,
        r: String,
        exp: u64,
        /// File whose reconstruction handed out this URL (verified once its ranges are in).
        f: String,
        x: String,
        c: ChunkRange,
        b: ByteRange,
        u: Option<String>,
    },
}

pub struct Xet {
    cipher: XChaCha20Poly1305,
    root: PathBuf,
    /// (file, repo + scope) -> upstream reconstruction with URLs, and when it was fetched.
    recons: Mutex<HashMap<(String, String), (Recon, Instant)>>,
    /// Files being verified on this node -> whether another verification was asked for
    /// meanwhile (a range landed during the pass), so it runs once more instead of in parallel.
    verifying: Mutex<HashMap<String, bool>>,
    /// File -> index of the first term found missing last time: checked first, so the passes
    /// triggered while a file is still downloading stop after one lookup.
    first_missing: Mutex<HashMap<String, usize>>,
    /// Files whose chunks were all found verified, and when. A reconstruction asked for again
    /// within `RECHECK_VERIFIED` skips the verification pass, which reads every range's
    /// `.hashes`. A range download for the file forgets it.
    verified_at: Mutex<HashMap<String, Instant>>,
}

impl Xet {
    pub fn new(cache_dir: &Path) -> anyhow::Result<Self> {
        let root = cache_dir.join("xet");
        std::fs::create_dir_all(&root)?;
        let key = load_or_create_key(&root.join("secret"))?;
        Ok(Self {
            cipher: XChaCha20Poly1305::new(&key.into()),
            root,
            recons: Mutex::new(HashMap::new()),
            verifying: Mutex::new(HashMap::new()),
            first_missing: Mutex::new(HashMap::new()),
            verified_at: Mutex::new(HashMap::new()),
        })
    }

    fn seal(&self, claims: &Claims) -> String {
        let mut nonce = [0u8; 24];
        getrandom::fill(&mut nonce).expect("no OS randomness");
        let plain = serde_json::to_vec(claims).expect("claims serialize");
        let sealed = self
            .cipher
            .encrypt(&XNonce::from(nonce), plain.as_slice())
            .expect("encryption cannot fail");
        let mut out = nonce.to_vec();
        out.extend_from_slice(&sealed);
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(out)
    }

    fn open(&self, token: &str) -> Option<Claims> {
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token)
            .ok()?;
        if raw.len() < 24 {
            return None;
        }
        let (nonce, sealed) = raw.split_at(24);
        let nonce = XNonce::try_from(nonce).ok()?;
        let plain = self.cipher.decrypt(&nonce, sealed).ok()?;
        serde_json::from_slice(&plain).ok()
    }

    // ---- paths ------------------------------------------------------------------------------

    fn verified_recently(&self, file: &str) -> bool {
        let verified = self.verified_at.lock().unwrap();
        verified
            .get(file)
            .is_some_and(|at| at.elapsed() < RECHECK_VERIFIED)
    }

    fn mark_verified(&self, file: &str) {
        let mut verified = self.verified_at.lock().unwrap();
        if verified.len() >= MAX_VERIFIED_ENTRIES {
            verified.retain(|_, at| at.elapsed() < RECHECK_VERIFIED);
            if verified.len() >= MAX_VERIFIED_ENTRIES {
                verified.clear();
            }
        }
        verified.insert(file.to_string(), Instant::now());
    }

    fn xorb_dir(&self, xorb: &str) -> PathBuf {
        self.root.join("xorbs").join(&xorb[..2]).join(xorb)
    }

    fn segment_path(&self, xorb: &str, r: ChunkRange) -> PathBuf {
        self.xorb_dir(xorb).join(format!("{}-{}", r.start, r.end))
    }

    fn recon_path(&self, file: &str) -> PathBuf {
        self.root
            .join("recon")
            .join(&file[..2])
            .join(format!("{file}.json"))
    }

    fn bind_path(&self, t: RepoType, repo: &str, scope: Option<&str>, file: &str) -> PathBuf {
        self.root
            .join("bind")
            .join(format!("{}--{}", t.plural(), repo.replace('/', "--")))
            .join(scope.unwrap_or("shared"))
            .join(file)
    }

    /// Remember that `repo` (as seen with `scope`) contains `file`: lets the cached
    /// reconstruction be served to that repo's readers without asking upstream.
    pub async fn bind(&self, t: RepoType, repo: &str, scope: Option<&str>, file: &str) {
        if !is_hash(file) || scope.is_some_and(|s| !is_hash(s)) {
            return;
        }
        let path = self.bind_path(t, repo, scope, file);
        if tokio::fs::try_exists(&path).await.unwrap_or(false) {
            return;
        }
        if let Err(e) = crate::store::write_file_atomic(&path, b"").await {
            warn!("cannot record xet file {file} for {repo}: {e}");
        }
    }

    async fn is_bound(&self, t: RepoType, repo: &str, scope: Option<&str>, file: &str) -> bool {
        let exists = |p: PathBuf| async move { tokio::fs::try_exists(p).await.unwrap_or(false) };
        exists(self.bind_path(t, repo, None, file)).await
            || (scope.is_some() && exists(self.bind_path(t, repo, scope, file)).await)
    }

    async fn read_recon(&self, file: &str) -> Option<Recon> {
        let data = tokio::fs::read(self.recon_path(file)).await.ok()?;
        serde_json::from_slice::<Recon>(&data)
            .ok()
            .filter(Recon::is_valid)
    }

    async fn write_recon(&self, file: &str, recon: &Recon) {
        let path = self.recon_path(file);
        if tokio::fs::try_exists(&path).await.unwrap_or(false) {
            return; // a file's reconstruction never changes
        }
        if let Ok(json) = serde_json::to_vec(&recon.without_urls()) {
            if let Err(e) = crate::store::write_file_atomic(&path, &json).await {
                warn!("cannot store xet reconstruction {file}: {e}");
            }
        }
    }

    /// Cached ranges of `xorb` that together hold chunks `want`, in order, or `None` if some
    /// chunk isn't cached (or only in a range unverified for too long). Prefers verified ranges,
    /// then the widest, so few pieces are needed.
    async fn cover(&self, xorb: &str, want: ChunkRange) -> Option<Vec<Piece>> {
        let usable = self.usable_ranges(xorb, Some(want)).await?;
        pieces(&usable, want, &mut HashMap::new()).await
    }

    /// The servable ranges cached for `xorb` (overlapping `want`, if given):
    /// (path, chunks, verified).
    async fn usable_ranges(&self, xorb: &str, want: Option<ChunkRange>) -> Option<Vec<Usable>> {
        let dir = self.xorb_dir(xorb);
        let mut entries = tokio::fs::read_dir(&dir).await.ok()?;
        let mut usable = Vec::new();
        while let Ok(Some(e)) = entries.next_entry().await {
            let name = e.file_name().to_string_lossy().to_string();
            let Some(r) = parse_range_name(&name) else {
                continue;
            };
            if want.is_some_and(|w| r.end <= w.start || r.start >= w.end) {
                continue;
            }
            let path = dir.join(&name);
            match segment_state(&path).await {
                Some(SegmentState::Verified) => usable.push((path, r, true)),
                Some(SegmentState::Unverified) => usable.push((path, r, false)),
                _ => {}
            }
        }
        Some(usable)
    }
}

/// A cached range that may be served: (path, chunks, verified).
type Usable = (PathBuf, ChunkRange, bool);

/// Pick ranges among `usable` covering chunks `want`; `indexes` caches `.hashes` files read.
async fn pieces(
    usable: &[Usable],
    want: ChunkRange,
    indexes: &mut HashMap<PathBuf, std::sync::Arc<Vec<u8>>>,
) -> Option<Vec<Piece>> {
    let mut pieces = Vec::new();
    let mut pos = want.start;
    while pos < want.end {
        let (path, r, verified) = usable
            .iter()
            .filter(|(_, r, _)| r.start <= pos && pos < r.end)
            .max_by_key(|(_, r, v)| (*v, r.end))?
            .clone();
        let index = match indexes.get(&path) {
            Some(index) => index.clone(),
            None => {
                let index = std::sync::Arc::new(tokio::fs::read(hashes_path(&path)).await.ok()?);
                indexes.insert(path.clone(), index.clone());
                index
            }
        };
        if index.len() != (r.end - r.start) as usize * HASHES_ENTRY {
            return None;
        }
        let to = r.end.min(want.end);
        pieces.push(Piece {
            path,
            first: r.start,
            index,
            from: pos,
            to,
            verified,
        });
        pos = to;
    }
    Some(pieces)
}

/// Chunks `[from, to)` of a cached range starting at chunk `first`.
struct Piece {
    path: PathBuf,
    first: u32,
    index: std::sync::Arc<Vec<u8>>,
    from: u32,
    to: u32,
    verified: bool,
}

impl Piece {
    fn entries(&self) -> impl Iterator<Item = IndexEntry> + '_ {
        (self.from..self.to).map(|c| index_entry(&self.index, (c - self.first) as usize))
    }

    /// Byte offset and length of these chunks inside the range file.
    fn bytes(&self) -> (u64, u64) {
        let skip = (self.first..self.from)
            .map(|c| index_entry(&self.index, (c - self.first) as usize).serialized as u64)
            .sum();
        (skip, self.entries().map(|e| e.serialized as u64).sum())
    }
}

fn load_or_create_key(path: &Path) -> anyhow::Result<[u8; 32]> {
    let parse = |s: &str| -> Option<[u8; 32]> { hex::decode(s.trim()).ok()?.try_into().ok() };
    if let Ok(s) = std::fs::read_to_string(path) {
        return parse(&s).ok_or_else(|| anyhow::anyhow!("{} is corrupt", path.display()));
    }
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).map_err(|e| anyhow::anyhow!("no OS randomness: {e}"))?;
    // Written in full to a temp file, then linked into place: `link` fails if the name exists,
    // so concurrent first starts agree on one key, and nobody can read a half-written one.
    // Unique per process: nodes sharing the cache often all run as PID 1.
    let tmp = crate::store::temp_path(path);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let written = opts.open(&tmp).and_then(|mut f| {
        std::io::Write::write_all(&mut f, hex::encode(key).as_bytes())?;
        f.sync_all()
    });
    let linked = written.and_then(|()| std::fs::hard_link(&tmp, path));
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(key),
        // Another node created it first: use theirs.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let s = std::fs::read_to_string(path)?;
            parse(&s).ok_or_else(|| anyhow::anyhow!("{} is corrupt", path.display()))
        }
        Err(e) => Err(anyhow::anyhow!("cannot create {}: {e}", path.display())),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SegmentState {
    Verified,
    Unverified,
    /// Unverified for longer than `UNVERIFIED_TTL`: fetch again.
    Expired,
}

async fn segment_state(path: &Path) -> Option<SegmentState> {
    let meta = tokio::fs::metadata(path).await.ok()?;
    if tokio::fs::try_exists(verified_path(path))
        .await
        .unwrap_or(false)
    {
        return Some(SegmentState::Verified);
    }
    let age = meta
        .modified()
        .ok()
        .and_then(|m| SystemTime::now().duration_since(m).ok())
        .unwrap_or_default();
    Some(if age > UNVERIFIED_TTL {
        SegmentState::Expired
    } else {
        SegmentState::Unverified
    })
}

pub fn hashes_path(segment: &Path) -> PathBuf {
    sibling(segment, ".hashes")
}

fn verified_path(segment: &Path) -> PathBuf {
    sibling(segment, ".verified")
}

async fn remove_segment(path: &Path) {
    for p in [path.to_path_buf(), hashes_path(path), verified_path(path)] {
        let _ = tokio::fs::remove_file(p).await;
    }
}

/// Remove a cached range under its `.lock` lease, the one its download and eviction take, so
/// a copy another request or node publishes meanwhile isn't deleted by path. With
/// `only_expired`, only if it is still unverified past `UNVERIFIED_TTL` once the lease is held.
/// Does nothing while the lease is busy (a download of it is running).
async fn remove_range_locked(state: &SharedState, path: &Path, only_expired: bool) {
    let Ok(Some(_lease)) = state.store.try_lease(&sibling(path, ".lock")).await else {
        return;
    };
    if !only_expired || segment_state(path).await == Some(SegmentState::Expired) {
        remove_segment(path).await;
    }
}

/// Whether `name` is a cached range file (`<start>-<end>`).
pub(crate) fn is_range_name(name: &str) -> bool {
    parse_range_name(name).is_some()
}

/// Delete a cached range for eviction: the chunks first (so it can't be found any more),
/// then its `.hashes` and `.verified`.
pub(crate) async fn remove_range(path: &Path) -> std::io::Result<()> {
    tokio::fs::remove_file(path).await?;
    remove_segment(path).await;
    Ok(())
}

fn parse_range_name(name: &str) -> Option<ChunkRange> {
    let (a, b) = name.split_once('-')?;
    let all_digits =
        |s: &str| !s.is_empty() && s.len() <= 10 && s.bytes().all(|c| c.is_ascii_digit());
    if !all_digits(a) || !all_digits(b) {
        return None;
    }
    let r = ChunkRange {
        start: a.parse().ok()?,
        end: b.parse().ok()?,
    };
    (r.start < r.end).then_some(r)
}

pub fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

use crate::localtime::unix_now as now_secs;

// ---- hashing / chunk format ------------------------------------------------------------------

/// XET hashes print as four little-endian u64s.
pub fn hash_hex(h: &[u8; 32]) -> String {
    h.as_chunks::<8>()
        .0
        .iter()
        .map(|c| format!("{:016x}", u64::from_le_bytes(*c)))
        .collect()
}

fn hash_from_hex(s: &str) -> Option<[u8; 32]> {
    if !is_hash(s) {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..4 {
        let v = u64::from_str_radix(&s[i * 16..(i + 1) * 16], 16).ok()?;
        out[i * 8..(i + 1) * 8].copy_from_slice(&v.to_le_bytes());
    }
    Some(out)
}

/// Hash of one (uncompressed) chunk.
pub fn chunk_hash(data: &[u8]) -> [u8; 32] {
    *blake3::keyed_hash(&DATA_KEY, data).as_bytes()
}

/// Merkle root of `(chunk hash, size)` leaves, as XET computes it (variable fan-out).
fn aggregated_hash(leaves: &[([u8; 32], u64)]) -> [u8; 32] {
    if leaves.is_empty() {
        return [0; 32];
    }
    let mut level = leaves.to_vec();
    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len() / 2 + 1);
        let mut i = 0;
        while i < level.len() {
            let rest = &level[i..];
            let cut = if rest.len() <= 2 {
                rest.len()
            } else {
                let end = 9.min(rest.len());
                (2..end)
                    .find(|&j| u64::from_le_bytes(rest[j].0[24..32].try_into().unwrap()) % 4 == 0)
                    .map_or(end, |j| j + 1)
            };
            let mut buf = String::new();
            let mut total = 0u64;
            for (h, size) in &rest[..cut] {
                buf.push_str(&format!("{} : {size}\n", hash_hex(h)));
                total += size;
            }
            next.push((
                *blake3::keyed_hash(&INTERNAL_NODE_KEY, buf.as_bytes()).as_bytes(),
                total,
            ));
            i += cut;
        }
        level = next;
    }
    level[0].0
}

/// The XET hash of a file made of these chunks.
pub fn file_hash(leaves: &[([u8; 32], u64)]) -> [u8; 32] {
    if leaves.is_empty() {
        return [0; 32];
    }
    *blake3::keyed_hash(&[0u8; 32], &aggregated_hash(leaves)).as_bytes()
}

/// Parse a downloaded xorb range: exactly `chunks` serialized chunks, each decompressing to its
/// declared size. Returns its index (`HASHES_ENTRY` bytes per chunk: hash, size, serialized size).
pub fn index_segment_file(path: &Path, chunks: u32) -> Result<Vec<u8>, String> {
    let file = std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let total = file.metadata().map_err(|e| e.to_string())?.len();
    index_segment(std::io::BufReader::new(file), total, chunks)
}

fn index_segment(mut r: impl Read, total: u64, chunks: u32) -> Result<Vec<u8>, String> {
    let mut index = Vec::with_capacity(chunks as usize * HASHES_ENTRY);
    let mut consumed = 0u64;
    let mut compressed = Vec::new();
    for i in 0..chunks {
        let (data, clen, ulen) = read_chunk(&mut r, &mut compressed, i)?;
        index.extend_from_slice(&chunk_hash(&data));
        index.extend_from_slice(&ulen.to_le_bytes());
        index.extend_from_slice(&(clen + 8).to_le_bytes());
        consumed += 8 + clen as u64;
    }
    if consumed != total {
        return Err(format!(
            "{} trailing bytes after {chunks} chunks",
            total.saturating_sub(consumed)
        ));
    }
    Ok(index)
}

/// Read serialized chunk number `i`: its data (decompressed to exactly its declared size),
/// compressed length and size. `compressed` is a scratch buffer.
fn read_chunk(
    r: &mut impl Read,
    compressed: &mut Vec<u8>,
    i: u32,
) -> Result<(Vec<u8>, u32, u32), String> {
    let mut header = [0u8; 8];
    r.read_exact(&mut header)
        .map_err(|e| format!("chunk {i}: truncated header: {e}"))?;
    let version = header[0];
    let clen = u32::from_le_bytes([header[1], header[2], header[3], 0]);
    let scheme = header[4];
    let ulen = u32::from_le_bytes([header[5], header[6], header[7], 0]);
    if version != 0 {
        return Err(format!("chunk {i}: unknown chunk version {version}"));
    }
    compressed.clear();
    compressed.resize(clen as usize, 0);
    r.read_exact(compressed)
        .map_err(|e| format!("chunk {i}: truncated data: {e}"))?;
    let data = decompress(scheme, compressed, ulen).map_err(|e| format!("chunk {i}: {e}"))?;
    if data.len() != ulen as usize {
        return Err(format!(
            "chunk {i}: decompressed to {} bytes, header says {ulen}",
            data.len()
        ));
    }
    Ok((data, clen, ulen))
}

/// The data of serialized chunks whose sizes (from their `.hashes`) are `sizes`, concatenated,
/// and with `hash`, the hash of each chunk computed from that data.
fn decode_chunks(
    mut serialized: &[u8],
    sizes: &[u32],
    hash: bool,
) -> Result<(bytes::Bytes, Vec<[u8; 32]>), String> {
    let mut out = Vec::with_capacity(sizes.iter().map(|&s| s as usize).sum());
    let mut hashes = Vec::new();
    let mut compressed = Vec::new();
    for (i, &size) in sizes.iter().enumerate() {
        let (data, _, ulen) = read_chunk(&mut serialized, &mut compressed, i as u32)?;
        if ulen != size {
            return Err(format!("chunk {i}: {ulen} bytes, its index says {size}"));
        }
        if hash {
            hashes.push(chunk_hash(&data));
        }
        out.extend_from_slice(&data);
    }
    if !serialized.is_empty() {
        return Err(format!("{} trailing bytes after chunks", serialized.len()));
    }
    Ok((out.into(), hashes))
}

fn decompress(scheme: u8, data: &[u8], ulen: u32) -> Result<Vec<u8>, String> {
    let lz4 = |data: &[u8]| -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(ulen as usize);
        lz4_flex::frame::FrameDecoder::new(data)
            .take(ulen as u64 + 1)
            .read_to_end(&mut out)
            .map_err(|e| format!("lz4: {e}"))?;
        Ok(out)
    };
    match scheme {
        0 => Ok(data.to_vec()),
        1 => lz4(data),
        2 => Ok(bg4_regroup(&lz4(data)?)),
        other => Err(format!("unknown compression scheme {other}")),
    }
}

/// Undo XET's 4-way byte grouping (byte `i` of the data went to group `i % 4`).
fn bg4_regroup(g: &[u8]) -> Vec<u8> {
    let n = g.len();
    let (split, rem) = (n / 4, n % 4);
    let sizes = [
        split + 1.min(rem),
        split + 1.min(rem.saturating_sub(1)),
        split + 1.min(rem.saturating_sub(2)),
        split,
    ];
    let mut out = vec![0u8; n];
    let mut offset = 0;
    for (k, size) in sizes.into_iter().enumerate() {
        for (i, b) in g[offset..offset + size].iter().enumerate() {
            out[4 * i + k] = *b;
        }
        offset += size;
    }
    out
}

struct IndexEntry {
    hash: [u8; 32],
    size: u32,
    serialized: u32,
}

fn index_entry(index: &[u8], i: usize) -> IndexEntry {
    let e = &index[i * HASHES_ENTRY..(i + 1) * HASHES_ENTRY];
    IndexEntry {
        hash: e[..32].try_into().unwrap(),
        size: u32::from_le_bytes(e[32..36].try_into().unwrap()),
        serialized: u32::from_le_bytes(e[36..40].try_into().unwrap()),
    }
}

// ---- token route -----------------------------------------------------------------------------

fn base_url(state: &SharedState, headers: &HeaderMap) -> String {
    if let Some(url) = &state.config.public_url {
        return url.trim_end_matches('/').to_string();
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    format!("http://{host}")
}

/// `X-Xet-Refresh-Route` for a file: the mirror's own token route.
pub fn refresh_route(
    state: &SharedState,
    headers: &HeaderMap,
    t: RepoType,
    repo: &str,
    rev: &str,
) -> String {
    format!(
        "{}/api/{}/{repo}/xet-read-token/{rev}",
        base_url(state, headers),
        t.plural()
    )
}

/// `GET /api/{type}s/{repo}/xet-read-token/{rev}`.
pub async fn token(
    state: SharedState,
    headers: HeaderMap,
    t: RepoType,
    repo: String,
    rev: String,
) -> Response {
    if let Err(resp) = state.check_access(t, &repo) {
        return resp;
    }
    let Some(xet) = &state.xet else {
        return error(
            StatusCode::NOT_FOUND,
            "XetDisabled",
            "This mirror serves files over plain HTTP only",
        );
    };
    let scope = state.auth_scope(&headers);
    let upstream = match upstream_token(&state, &headers, t, &repo, &rev).await {
        Ok(upstream) => upstream,
        Err(resp) => return resp,
    };
    let (cas, tok, exp) = match upstream {
        Some((cas, tok, exp)) => (Some(cas), Some(tok), exp),
        None => (None, None, now_secs() + OFFLINE_TOKEN_TTL.as_secs()),
    };
    let token = xet.seal(&Claims::Access {
        t,
        r: repo,
        s: scope,
        exp,
        cas,
        tok,
    });
    let cas_url = format!("{}/_xet", base_url(&state, &headers));
    let mut resp = axum::Json(serde_json::json!({
        "casUrl": cas_url,
        "accessToken": token,
        "exp": exp,
    }))
    .into_response();
    let h = resp.headers_mut();
    h.insert("x-xet-cas-url", hv(&cas_url));
    h.insert("x-xet-access-token", hv(&token));
    h.insert("x-xet-token-expiration", hv(&exp.to_string()));
    resp
}

/// Upstream's XET read token for `repo` at `rev`, asked with the client's or the mirror's
/// credentials: `(cas_url, token, exp)`. `Ok(None)` when offline or upstream can't be reached
/// (or answers oddly); `Err` with upstream's answer to relay when it refuses (4xx).
async fn upstream_token(
    state: &SharedState,
    headers: &HeaderMap,
    t: RepoType,
    repo: &str,
    rev: &str,
) -> Result<Option<(String, String, u64)>, Response> {
    if state.config.offline {
        return Ok(None);
    }
    let url = format!(
        "{}/api/{}/{repo}/xet-read-token/{rev}",
        state.config.upstream,
        t.plural()
    );
    let mut req = state.api_client.get(&url);
    if let Some(auth) = state.upstream_auth(headers, true) {
        req = req.header(header::AUTHORIZATION, auth);
    }
    match state.metrics.upstream(req).await {
        Ok(resp) if resp.status().is_success() => {
            let h = resp.headers().clone();
            let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
            let body: serde_json::Value = match resp.json().await {
                Ok(v) => v,
                Err(e) => {
                    state.metrics.body_error(&e);
                    serde_json::Value::default()
                }
            };
            let cas = body["casUrl"]
                .as_str()
                .map(str::to_string)
                .or_else(|| get("x-xet-cas-url"));
            let tok = body["accessToken"]
                .as_str()
                .map(str::to_string)
                .or_else(|| get("x-xet-access-token"));
            let exp = body["exp"]
                .as_u64()
                .or_else(|| get("x-xet-token-expiration")?.parse().ok());
            match (cas, tok, exp) {
                (Some(cas), Some(tok), Some(exp)) => {
                    Ok(Some((cas.trim_end_matches('/').to_string(), tok, exp)))
                }
                _ => {
                    warn!("upstream xet token response for {repo} is missing fields");
                    Ok(None)
                }
            }
        }
        Ok(resp) if resp.status().is_client_error() => {
            debug!(
                "relaying upstream {} for xet token of {repo}",
                resp.status()
            );
            Err(relay_error(resp))
        }
        Ok(resp) => {
            warn!(
                "upstream returned {} for xet token of {repo}",
                resp.status()
            );
            Ok(None)
        }
        Err(e) => {
            warn!("upstream unreachable for xet token of {repo}: {e}");
            Ok(None)
        }
    }
}

fn relay_error(resp: reqwest::Response) -> Response {
    let mut builder = Response::builder().status(resp.status().as_u16());
    for (k, v) in resp.headers() {
        let k = k.as_str();
        if k.starts_with("x-error") || k == "www-authenticate" || k == "content-type" {
            builder = builder.header(k, v.as_bytes());
        }
    }
    builder.body(Body::empty()).unwrap_or_else(|_| {
        error(
            StatusCode::BAD_GATEWAY,
            "UpstreamError",
            "bad upstream answer",
        )
    })
}

// ---- reconstructions -------------------------------------------------------------------------

struct Caller {
    t: RepoType,
    repo: String,
    scope: Option<String>,
    exp: u64,
    upstream: Option<(String, String)>,
}

fn caller(state: &SharedState, headers: &HeaderMap) -> Result<Caller, Response> {
    let unauthorized = || {
        error(
            StatusCode::UNAUTHORIZED,
            "InvalidXetToken",
            "Missing, invalid or expired xet token",
        )
    };
    let xet = state.xet.as_ref().ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "XetDisabled",
            "XET is disabled on this mirror",
        )
    })?;
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(unauthorized)?;
    let Some(Claims::Access {
        t,
        r,
        s,
        exp,
        cas,
        tok,
    }) = xet.open(token.trim())
    else {
        return Err(unauthorized());
    };
    if exp <= now_secs() {
        return Err(unauthorized());
    }
    state.check_access(t, &r)?;
    Ok(Caller {
        t,
        repo: r,
        scope: s,
        exp,
        upstream: cas.zip(tok),
    })
}

async fn reconstruction_v1(
    State(state): State<SharedState>,
    UrlPath(file): UrlPath<String>,
    headers: HeaderMap,
) -> Response {
    match reconstruction(&state, &file, &headers).await {
        Ok(recon) => axum::Json(recon).into_response(),
        Err(resp) => resp,
    }
}

/// V2 has one entry per URL with a list of ranges; we hand out one URL per range.
async fn reconstruction_v2(
    State(state): State<SharedState>,
    UrlPath(file): UrlPath<String>,
    headers: HeaderMap,
) -> Response {
    let recon = match reconstruction(&state, &file, &headers).await {
        Ok(recon) => recon,
        Err(resp) => return resp,
    };
    let xorbs: BTreeMap<String, Vec<serde_json::Value>> = recon
        .fetch_info
        .into_iter()
        .map(|(x, infos)| {
            let fetches = infos
                .into_iter()
                .map(|i| {
                    serde_json::json!({
                        "url": i.url,
                        "ranges": [{"chunks": i.range, "bytes": i.url_range}],
                    })
                })
                .collect();
            (x, fetches)
        })
        .collect();
    axum::Json(serde_json::json!({
        "offset_into_first_range": recon.offset_into_first_range,
        "terms": recon.terms,
        "xorbs": xorbs,
    }))
    .into_response()
}

/// The (possibly partial, with `Range`) reconstruction of `file`, with mirror fetch URLs.
async fn reconstruction(
    state: &SharedState,
    file: &str,
    headers: &HeaderMap,
) -> Result<Recon, Response> {
    let c = caller(state, headers)?;
    let xet = state.xet.as_ref().expect("checked by caller()");
    if !is_hash(file) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "InvalidHash",
            "Invalid file hash",
        ));
    }
    let range = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        None => None,
        Some(v) => Some(parse_range(v).ok_or_else(|| {
            error(
                StatusCode::RANGE_NOT_SATISFIABLE,
                "InvalidRange",
                "Invalid range",
            )
        })?),
    };
    Metrics::inc(&state.metrics.xet_reconstructions);
    let cred_key = format!("{} {} {:?}", c.t.plural(), c.repo, c.scope);

    let mut answer: Option<(Recon, Option<Instant>)> = None;
    if let (Some((cas, tok)), false) = (&c.upstream, state.config.offline) {
        let result = match range {
            // Upstream cuts ranges itself: its chunk boundaries are authoritative.
            Some(r) => upstream_recon(state, cas, tok, file, Some(r))
                .await
                .map(|recon| (recon, Instant::now(), false)),
            None => match cached_recon(xet, file, &cred_key, RECON_TTL) {
                Some((recon, at)) => Ok((recon, at, false)),
                None => upstream_recon(state, cas, tok, file, None)
                    .await
                    .map(|recon| (recon, Instant::now(), true)),
            },
        };
        match result {
            Ok((recon, at, fresh_full)) => {
                xet.bind(c.t, &c.repo, c.scope.as_deref(), file).await;
                if fresh_full {
                    xet.write_recon(file, &recon).await;
                    remember(xet, file, &cred_key, &recon);
                } else if range.is_some() && xet.read_recon(file).await.is_none() {
                    // Verification and offline use need the whole layout once.
                    let (st, f, cas, tok) =
                        (state.clone(), file.to_string(), cas.clone(), tok.clone());
                    tokio::spawn(async move {
                        if let (Ok(full), Some(xet)) =
                            (upstream_recon(&st, &cas, &tok, &f, None).await, &st.xet)
                        {
                            xet.write_recon(&f, &full).await;
                        }
                    });
                }
                answer = Some((recon, Some(at)));
            }
            Err(UpstreamErr::Status(resp)) => return Err(resp),
            Err(UpstreamErr::Unreachable) => {}
        }
    }
    let (mut recon, fetched) = match answer {
        Some(a) => a,
        None => {
            // Offline, or upstream unreachable: the cache, if this repo is known to hold the file.
            if !xet.is_bound(c.t, &c.repo, c.scope.as_deref(), file).await {
                return Err(offline_miss());
            }
            let cached = cached_recon(xet, file, &cred_key, UPSTREAM_URL_TTL);
            let Some((full, fetched)) = (match cached {
                Some((r, at)) => Some((r, Some(at))),
                None => xet.read_recon(file).await.map(|r| (r, None)),
            }) else {
                return Err(offline_miss());
            };
            Metrics::inc(&state.metrics.offline_fallbacks);
            match range {
                None => (full, fetched),
                Some(r) => (slice(xet, &full, r).await?, fetched),
            }
        }
    };

    // Point every range at the mirror.
    let base = base_url(state, headers);
    let url_exp = fetched
        .map(|f| now_secs() + UPSTREAM_URL_TTL.saturating_sub(f.elapsed()).as_secs())
        .unwrap_or(c.exp);
    let exp = c.exp.min(url_exp).max(now_secs() + 60);
    for (xorb, infos) in recon.fetch_info.iter_mut() {
        for info in infos {
            let cap = xet.seal(&Claims::Fetch {
                t: c.t,
                r: c.repo.clone(),
                exp,
                f: file.to_string(),
                x: xorb.clone(),
                c: info.range,
                b: info.url_range,
                u: (!info.url.is_empty()).then(|| std::mem::take(&mut info.url)),
            });
            info.url = format!(
                "{base}/_xet/fetch/{xorb}/{}-{}?c={cap}",
                info.range.start, info.range.end
            );
        }
    }
    // Maybe everything is already here (e.g. a file sharing all its chunks with others).
    if !xet.verified_recently(file) {
        let (st, f) = (state.clone(), file.to_string());
        tokio::spawn(async move { verify_file(&st, &f).await });
    }
    Ok(recon)
}

fn offline_miss() -> Response {
    error(
        StatusCode::GATEWAY_TIMEOUT,
        "OfflineCacheMiss",
        "Upstream unreachable and xet reconstruction not cached",
    )
}

fn remember(xet: &Xet, file: &str, cred_key: &str, recon: &Recon) {
    let mut recons = xet.recons.lock().unwrap();
    if recons.len() >= MAX_RECON_ENTRIES {
        recons.retain(|_, (_, at)| at.elapsed() < RECON_TTL);
        if recons.len() >= MAX_RECON_ENTRIES {
            recons.clear();
        }
    }
    recons.insert(
        (file.to_string(), cred_key.to_string()),
        (recon.clone(), Instant::now()),
    );
}

/// The upstream reconstruction (with URLs) fetched less than `max_age` ago, if any.
fn cached_recon(
    xet: &Xet,
    file: &str,
    cred_key: &str,
    max_age: Duration,
) -> Option<(Recon, Instant)> {
    let recons = xet.recons.lock().unwrap();
    let (r, at) = recons.get(&(file.to_string(), cred_key.to_string()))?;
    (at.elapsed() < max_age).then(|| (r.clone(), *at))
}

enum UpstreamErr {
    /// Upstream answered with an error to relay (unknown file, bad token, bad range...).
    Status(Response),
    Unreachable,
}

async fn upstream_recon(
    state: &SharedState,
    cas: &str,
    tok: &str,
    file: &str,
    range: Option<(u64, u64)>,
) -> Result<Recon, UpstreamErr> {
    let url = format!("{cas}/v1/reconstructions/{file}");
    let mut req = state
        .api_client
        .get(&url)
        .header(header::AUTHORIZATION, format!("Bearer {tok}"));
    if let Some((a, b)) = range {
        req = req.header(header::RANGE, format!("bytes={a}-{}", b - 1));
    }
    let resp = match state.metrics.upstream(req).await {
        Ok(resp) => resp,
        Err(e) => {
            warn!("xet CAS unreachable for {file}: {e}");
            return Err(UpstreamErr::Unreachable);
        }
    };
    let status = resp.status();
    if status.is_client_error() {
        debug!("relaying xet CAS {status} for {file}");
        return Err(UpstreamErr::Status(relay_error(resp)));
    }
    if !status.is_success() {
        warn!("xet CAS returned {status} for {file}");
        return Err(UpstreamErr::Unreachable);
    }
    match resp.json::<Recon>().await {
        Ok(r) if r.is_valid() => Ok(r),
        Ok(_) => {
            warn!("xet CAS sent a malformed reconstruction for {file}");
            Err(UpstreamErr::Unreachable)
        }
        Err(e) => {
            state.metrics.body_error(&e);
            warn!("xet CAS sent an unreadable reconstruction for {file}: {e}");
            Err(UpstreamErr::Unreachable)
        }
    }
}

/// `bytes=a-b` -> half-open `[a, b+1)`; `bytes=a-` -> `[a, MAX)`.
fn parse_range(v: &str) -> Option<(u64, u64)> {
    let spec = v.trim().strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    let a: u64 = a.trim().parse().ok()?;
    let end = match b.trim() {
        "" => u64::MAX,
        b => b.parse::<u64>().ok()?.checked_add(1)?,
    };
    (a < end).then_some((a, end))
}

/// The part of a full reconstruction covering bytes `[a, b)`, cut at chunk boundaries the way
/// the CAS does it. Needs the chunk sizes, i.e. the ranges in the cache (offline anyway).
async fn slice(xet: &Xet, full: &Recon, (a, b): (u64, u64)) -> Result<Recon, Response> {
    let total: u64 = full.terms.iter().map(|t| t.unpacked_length as u64).sum();
    if a >= total {
        return Err(error(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "InvalidRange",
            "Range past end of file",
        ));
    }
    let b = b.min(total);
    let mut out = Recon {
        offset_into_first_range: 0,
        terms: Vec::new(),
        fetch_info: BTreeMap::new(),
    };
    let mut pos = 0u64;
    for term in &full.terms {
        let len = term.unpacked_length as u64;
        if pos + len <= a {
            pos += len;
            continue;
        }
        if pos >= b {
            break;
        }
        let mut t = term.clone();
        if pos < a || pos + len > b {
            let Some(pieces) = xet.cover(&t.hash, t.range).await else {
                return Err(offline_miss());
            };
            let sizes: Vec<u64> = pieces
                .iter()
                .flat_map(|p| p.entries())
                .map(|e| e.size as u64)
                .collect();
            let first = t.range.start;
            let size = |c: u32| sizes[(c - first) as usize];
            while pos < a && pos + size(t.range.start) <= a {
                pos += size(t.range.start);
                t.unpacked_length -= size(t.range.start) as u32;
                t.range.start += 1;
            }
            while t.range.end - t.range.start > 1
                && pos + t.unpacked_length as u64 - size(t.range.end - 1) >= b
            {
                t.unpacked_length -= size(t.range.end - 1) as u32;
                t.range.end -= 1;
            }
        }
        if out.terms.is_empty() {
            out.offset_into_first_range = a.saturating_sub(pos);
        }
        let Some(info) = full.fetch_for(&t.hash, t.range) else {
            return Err(offline_miss());
        };
        let infos = out.fetch_info.entry(t.hash.clone()).or_default();
        if !infos.iter().any(|i| i.range == info.range) {
            infos.push(info.clone());
        }
        pos += t.unpacked_length as u64;
        out.terms.push(t);
    }
    Ok(out)
}

// ---- fetching ranges -------------------------------------------------------------------------

#[derive(Deserialize)]
struct FetchQuery {
    c: String,
}

async fn fetch(
    State(state): State<SharedState>,
    UrlPath((xorb, range)): UrlPath<(String, String)>,
    Query(q): Query<FetchQuery>,
) -> Response {
    let Some(xet) = &state.xet else {
        return error(
            StatusCode::NOT_FOUND,
            "XetDisabled",
            "XET is disabled on this mirror",
        );
    };
    let forbidden = || {
        error(
            StatusCode::FORBIDDEN,
            "InvalidXetUrl",
            "Invalid or expired fetch URL; ask for the reconstruction again",
        )
    };
    let Some(Claims::Fetch {
        t,
        r: repo,
        exp,
        f: file,
        x,
        c: chunks,
        b: bytes,
        u: url,
    }) = xet.open(&q.c)
    else {
        return forbidden();
    };
    // 403 is what makes `hf_xet` ask for fresh URLs.
    if x != xorb || parse_range_name(&range) != Some(chunks) || exp <= now_secs() {
        return forbidden();
    }
    if let Err(resp) = state.check_access(t, &repo) {
        return resp;
    }
    let len = bytes.end - bytes.start + 1;

    // Cached ranges of this xorb holding these chunks, possibly several pieces.
    if let Some(pieces) = xet.cover(&xorb, chunks).await {
        let total: u64 = pieces.iter().map(|p| p.bytes().1).sum();
        if total == len {
            let mut streams = Vec::new();
            for p in &pieces {
                let (skip, take) = p.bytes();
                let Some(reader) = state.store.open_complete(&p.path).await else {
                    break;
                };
                match reader.stream(skip, Some(skip + take)).await {
                    Ok(s) => streams.push(s),
                    Err(_) => break,
                }
            }
            if streams.len() == pieces.len() {
                Metrics::inc(&state.metrics.xet_range_hits);
                let body = futures_util::stream::iter(streams).flatten();
                return range_response(&state, Source::Cache, Ok(body), &bytes);
            }
        } else {
            warn!("cached ranges of xorb {xorb} disagree with upstream sizes for chunks {range}");
        }
    }

    let Some(url) = url.filter(|_| !state.config.offline) else {
        return error(
            StatusCode::GATEWAY_TIMEOUT,
            "OfflineCacheMiss",
            "Xorb range not cached and upstream unreachable",
        );
    };
    let path = xet.segment_path(&xorb, chunks);
    if segment_state(&path).await == Some(SegmentState::Expired) {
        remove_range_locked(&state, &path, true).await;
    }
    let meta = FileMeta {
        commit: String::new(),
        etag: xorb.clone(),
        size: Some(len),
        file: format!("xorb {xorb} chunks {range}"),
        scope: None,
        xet_hash: None,
    };
    let dl_state = state.clone();
    let reader = match state
        .store
        .open_object(
            path,
            &meta,
            Check::XetChunks {
                chunks: chunks.end - chunks.start,
            },
            move |dl| download_range(dl_state, url, bytes, file, dl),
        )
        .await
    {
        Ok(reader) => reader,
        Err(e) => {
            warn!("cannot open xorb range {xorb} {range}: {e}");
            return error(StatusCode::BAD_GATEWAY, "CacheError", &e.to_string());
        }
    };
    let source = if reader.is_complete() {
        Metrics::inc(&state.metrics.xet_range_hits);
        Source::Cache
    } else {
        Metrics::inc(&state.metrics.xet_range_misses);
        Source::Upstream
    };
    range_response(&state, source, reader.stream(0, Some(len)).await, &bytes)
}

fn range_response(
    state: &SharedState,
    source: Source,
    stream: std::io::Result<
        impl futures_util::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static,
    >,
    bytes: &ByteRange,
) -> Response {
    match stream {
        Ok(stream) => Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, bytes.end - bytes.start + 1)
            .header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/*", bytes.start, bytes.end),
            )
            .body(Body::from_stream(crate::metrics::count_served(
                state, source, stream,
            )))
            .unwrap_or_else(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    &e.to_string(),
                )
            }),
        Err(e) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "CacheError",
            &e.to_string(),
        ),
    }
}

/// Background download of one xorb range into the cache, resuming on transient errors.
async fn download_range(
    state: SharedState,
    url: String,
    bytes: ByteRange,
    file: String,
    mut dl: Download,
) {
    let Ok(_slot) = state.download_slots.acquire().await else {
        return;
    };
    let _in_flight = InFlight::new(&state.metrics.xet_range_fetches_in_flight);
    let what = dl.meta.file.clone();
    // Always a `Range` request: the object is a slice of the xorb. URLs signed for one range
    // may ignore it and answer 200 with exactly that range.
    let stored = crate::server::fetch_with_retries(&state, &mut dl, &what, &None, |offset| {
        state.download_client.get(&url).header(
            header::RANGE,
            format!("bytes={}-{}", bytes.start + offset, bytes.end),
        )
    })
    .await;
    if stored {
        drop(dl);
        if let Some(xet) = &state.xet {
            xet.verified_at.lock().unwrap().remove(&file);
        }
        verify_file(&state, &file).await;
    } else {
        dl.abandon();
    }
}

// ---- whole files for plain HTTP clients (`xet_http_from_chunks`) ----------------------------

/// Xorb ranges fetched ahead of the one being streamed, per response.
const FILE_LOOKAHEAD: usize = 4;
/// Serialized chunk bytes decompressed per batch (on a blocking thread).
const DECODE_BATCH: u64 = 2 << 20;
/// Decoded bytes per batch: what a batch holds in memory, queued or held back.
const DECODED_BATCH: u64 = 4 << 20;
/// Decompressed batches buffered between the decoder and a slow client.
const FILE_CHANNEL: usize = 4;
/// Error string for a client that went away (not worth a warning).
const CLIENT_GONE: &str = "client went away";

type FileTx = tokio::sync::mpsc::Sender<std::io::Result<bytes::Bytes>>;

/// Why a reconstruction couldn't be had from upstream.
enum SourceErr {
    /// Upstream answered, but no (e.g. a token or reconstruction request refused).
    Refused,
    Unreachable,
}

/// Where a whole-file response gets the file's reconstruction, and fresh fetch URLs for the
/// ranges it has to download, from. Asks upstream with the client's own token if it sent one
/// (else the mirror's), like `hf_xet` going through the token route would.
struct FileSource {
    state: SharedState,
    headers: HeaderMap,
    t: RepoType,
    repo: String,
    rev: String,
    scope: Option<String>,
    file: String,
    cred_key: String,
    /// Upstream CAS URL, token and expiry, once asked for.
    token: tokio::sync::Mutex<Option<(String, String, u64)>>,
    /// Reconstruction with upstream URLs, and when it was fetched.
    recon: tokio::sync::Mutex<Option<(Recon, Instant)>>,
}

impl FileSource {
    fn xet(&self) -> &Xet {
        self.state.xet.as_ref().expect("checked by file_stream")
    }

    /// Make `held` a reconstruction with URLs fetched less than `RECON_TTL` ago.
    async fn refresh(&self, held: &mut Option<(Recon, Instant)>) -> Result<(), SourceErr> {
        if held
            .as_ref()
            .is_some_and(|(_, at)| at.elapsed() < RECON_TTL)
        {
            return Ok(());
        }
        let xet = self.xet();
        if let Some(found) = cached_recon(xet, &self.file, &self.cred_key, RECON_TTL) {
            *held = Some(found);
            return Ok(());
        }
        let (cas, tok) = {
            let mut token = self.token.lock().await;
            if token
                .as_ref()
                .is_none_or(|(_, _, exp)| *exp <= now_secs() + 60)
            {
                *token =
                    match upstream_token(&self.state, &self.headers, self.t, &self.repo, &self.rev)
                        .await
                    {
                        Ok(Some(t)) => Some(t),
                        Ok(None) => return Err(SourceErr::Unreachable),
                        Err(_) => return Err(SourceErr::Refused),
                    };
            }
            let (cas, tok, _) = token.as_ref().expect("just set");
            (cas.clone(), tok.clone())
        };
        let recon = match upstream_recon(&self.state, &cas, &tok, &self.file, None).await {
            Ok(recon) => recon,
            Err(UpstreamErr::Status(_)) => return Err(SourceErr::Refused),
            Err(UpstreamErr::Unreachable) => return Err(SourceErr::Unreachable),
        };
        xet.bind(self.t, &self.repo, self.scope.as_deref(), &self.file)
            .await;
        xet.write_recon(&self.file, &recon).await;
        remember(xet, &self.file, &self.cred_key, &recon);
        *held = Some((recon, Instant::now()));
        Ok(())
    }

    /// The file's reconstruction, and whether it came from upstream (with fetch URLs, so
    /// missing ranges can be downloaded): from upstream when it can be reached, else (offline,
    /// or upstream down) the cached layout, which has no URLs, if this repo is known to hold
    /// the file. `None` if there is none to be had.
    async fn initial_recon(&self) -> Option<(Recon, bool)> {
        if !self.state.config.offline {
            let mut held = self.recon.lock().await;
            match self.refresh(&mut held).await {
                Ok(()) => return held.as_ref().map(|(r, _)| (r.clone(), true)),
                Err(SourceErr::Refused) => return None,
                Err(SourceErr::Unreachable) => {}
            }
        }
        let xet = self.xet();
        if !xet
            .is_bound(self.t, &self.repo, self.scope.as_deref(), &self.file)
            .await
        {
            return None;
        }
        xet.read_recon(&self.file).await.map(|r| (r, false))
    }

    /// Upstream's fetch entry (with a fresh URL) for the range of `xorb` holding chunks `range`.
    async fn fetch_info(&self, xorb: &str, range: ChunkRange) -> Result<FetchInfo, String> {
        if self.state.config.offline {
            return Err(format!(
                "xorb {xorb} chunks {}-{} not cached and mirror is offline",
                range.start, range.end
            ));
        }
        let mut held = self.recon.lock().await;
        if self.refresh(&mut held).await.is_err() {
            return Err(format!(
                "xorb {xorb} not cached and no reconstruction from upstream"
            ));
        }
        held.as_ref()
            .and_then(|(recon, _)| recon.fetch_for(xorb, range))
            .filter(|info| !info.url.is_empty())
            .cloned()
            .ok_or_else(|| format!("upstream gave no URL for xorb {xorb}"))
    }

    /// Cached ranges holding `term`'s chunks, downloading the range upstream serves them in if
    /// needed (or joining the download of it already running, here or on another node). Their
    /// indexed sizes must add up to the term's length: offsets into the file are computed from
    /// those lengths, and the file hash alone doesn't vouch for them.
    async fn ensure_term(&self, term: &Term, tx: &FileTx) -> Result<Vec<Piece>, String> {
        let pieces = self.term_pieces(term, tx).await?;
        let size: u64 = pieces
            .iter()
            .flat_map(|p| p.entries())
            .map(|e| e.size as u64)
            .sum();
        if size != term.unpacked_length as u64 {
            return Err(format!(
                "xorb {} chunks {}-{} hold {size} bytes, the reconstruction says {}",
                term.hash, term.range.start, term.range.end, term.unpacked_length
            ));
        }
        Ok(pieces)
    }

    /// A download is only started while the client (`tx`) is still there; one already running
    /// is joined either way.
    async fn term_pieces(&self, term: &Term, tx: &FileTx) -> Result<Vec<Piece>, String> {
        let xet = self.xet();
        if let Some(pieces) = xet.cover(&term.hash, term.range).await {
            return Ok(pieces);
        }
        let info = self.fetch_info(&term.hash, term.range).await?;
        let path = xet.segment_path(&term.hash, info.range);
        if segment_state(&path).await == Some(SegmentState::Expired) {
            remove_range_locked(&self.state, &path, true).await;
        }
        let bytes = info.url_range;
        let meta = FileMeta {
            commit: String::new(),
            etag: term.hash.clone(),
            size: Some(bytes.end - bytes.start + 1),
            file: format!(
                "xorb {} chunks {}-{}",
                term.hash, info.range.start, info.range.end
            ),
            scope: None,
            xet_hash: None,
        };
        // The last await points before the decision are behind us (`cover`, `fetch_info`): a
        // client that left meanwhile doesn't get a download started for it.
        if tx.is_closed() {
            return Err(CLIENT_GONE.into());
        }
        let (state, url, file) = (self.state.clone(), info.url, self.file.clone());
        let reader = self
            .state
            .store
            .open_object(
                path,
                &meta,
                Check::XetChunks {
                    chunks: info.range.end - info.range.start,
                },
                move |dl| download_range(state, url, bytes, file, dl),
            )
            .await
            .map_err(|e| format!("cannot open xorb range {}: {e}", meta.file))?;
        reader
            .wait_complete()
            .await
            .map_err(|e| format!("{}: {e}", meta.file))?;
        xet.cover(&term.hash, term.range)
            .await
            .ok_or_else(|| format!("{} is gone right after its download", meta.file))
    }

    /// The stored `(chunk hash, size)` of every chunk of `terms`, in order: the part of the
    /// file a range response didn't send, needed to check its hash. Fetches missing ranges, but
    /// starts no new fetch once the client is gone (`tx` closed).
    async fn stored_leaves(
        &self,
        terms: &[Term],
        tx: &FileTx,
    ) -> Result<Vec<([u8; 32], u64)>, String> {
        // Owned terms: a future borrowing the stream's item isn't `Send` in a spawned task.
        let mut pieces = futures_util::stream::iter(terms.iter().cloned())
            .take_while(|_| std::future::ready(!tx.is_closed()))
            .map(|term| async move { self.ensure_term(&term, tx).await })
            .buffered(FILE_LOOKAHEAD);
        let mut leaves = Vec::new();
        while let Some(term_pieces) = pieces.next().await {
            for p in term_pieces? {
                leaves.extend(p.entries().map(|e| (e.hash, e.size as u64)));
            }
        }
        if tx.is_closed() {
            return Err(CLIENT_GONE.into());
        }
        Ok(leaves)
    }
}

/// Bytes `[start, end)` of the XET file described by `meta`, rebuilt from the chunk cache for
/// a plain HTTP client, with missing xorb ranges downloaded (once, shared with `hf_xet`
/// clients and other nodes) as the stream gets to them. `None` when the file can't be served
/// this way (no reconstruction to be had): the caller then uses the whole-file path. The
/// source is `Cache` when every chunk of the file was already here.
///
/// Integrity is the blob path's: every chunk decompresses to its indexed size, and a response
/// reaching the end of the file gets its last bytes only once the file's XET hash matches the
/// chunks this response actually sent (hashed as they are decoded), completed by the stored
/// hashes of those it didn't send. So neither range markers, nor a range replaced in the
/// cache mid-response, nor a wrong layout can complete a corrupt file. An interrupted response
/// starts no new range fetch and leaves the ranges it fetched cached.
pub async fn file_stream(
    state: &SharedState,
    headers: &HeaderMap,
    t: RepoType,
    repo: &str,
    meta: &FileMeta,
    (start, end): (u64, u64),
) -> Option<(
    Source,
    impl futures_util::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static,
)> {
    let xet = state.xet.as_ref()?;
    let file = meta.xet_hash.clone().filter(|f| is_hash(f))?;
    let size = meta.size?;
    let scope = state.auth_scope(headers);
    let src = std::sync::Arc::new(FileSource {
        state: state.clone(),
        headers: headers.clone(),
        t,
        repo: repo.to_string(),
        rev: meta.commit.clone(),
        cred_key: format!("{} {repo} {scope:?}", t.plural()),
        scope,
        file: file.clone(),
        token: Default::default(),
        recon: Default::default(),
    });
    let (recon, has_urls) = src.initial_recon().await?;
    let total: u64 = recon.terms.iter().map(|t| t.unpacked_length as u64).sum();
    if recon.offset_into_first_range != 0 || total != size {
        warn!("xet file {file}: its reconstruction does not describe a {size}-byte file");
        return None;
    }

    // The terms holding [start, end), with the offset each starts at in the file.
    let mut wanted = Vec::new();
    let mut pos = 0u64;
    for (i, term) in recon.terms.iter().enumerate() {
        let len = term.unpacked_length as u64;
        if pos < end && pos + len > start {
            wanted.push((i, pos));
        }
        pos += len;
    }
    // A response reaching the end of the file needs every term (to check the file's hash).
    let eof = end == size;
    let needed: Vec<usize> = if eof {
        (0..recon.terms.len()).collect()
    } else {
        wanted.iter().map(|&(i, _)| i).collect()
    };
    let mut cached = true;
    for i in needed {
        let term = &recon.terms[i];
        if xet.cover(&term.hash, term.range).await.is_none() {
            cached = false;
            break;
        }
    }
    if !has_urls {
        // A cached layout (offline, upstream down) can't fetch what's missing: rather than a
        // response cut short, let the whole-file path answer (504 offline, or its download).
        if !cached {
            return None;
        }
        Metrics::inc(&state.metrics.offline_fallbacks);
    }
    let source = if cached {
        Source::Cache
    } else {
        Source::Upstream
    };

    let (tx, rx) = tokio::sync::mpsc::channel(FILE_CHANNEL);
    let state = state.clone();
    tokio::spawn(async move {
        let recon = std::sync::Arc::new(recon);
        let first = wanted.first().map(|&(i, _)| i).unwrap_or(0);
        let last = wanted.last().map(|&(i, _)| i);
        let mut terms = futures_util::stream::iter(wanted)
            .take_while(|_| std::future::ready(!tx.is_closed()))
            .map(|(i, at)| {
                let (src, recon, tx) = (src.clone(), recon.clone(), tx.clone());
                async move { (i, at, src.ensure_term(&recon.terms[i], &tx).await) }
            })
            .buffered(FILE_LOOKAHEAD);
        // With `eof`: (hash, size) of every chunk from the first one sent on, in order.
        let mut leaves = Vec::new();
        while let Some((i, at, pieces)) = terms.next().await {
            let hold = eof && Some(i) == last;
            let sent: Result<(), String> = async {
                let pieces = pieces?;
                let held = send_term(
                    &state,
                    &pieces,
                    at,
                    (start, end),
                    &tx,
                    eof.then_some(&mut leaves),
                    hold,
                )
                .await?;
                if !hold {
                    return Ok(());
                }
                // The last bytes of the file: only if what was sent is the file.
                let mut all = src.stored_leaves(&recon.terms[..first], &tx).await?;
                all.append(&mut leaves);
                let expected = hash_from_hex(&src.file).unwrap_or_default();
                let matched = tokio::task::spawn_blocking(move || file_hash(&all) == expected)
                    .await
                    .map_err(|e| e.to_string())?;
                if !matched {
                    Metrics::inc(&state.metrics.xet_verify_failures);
                    // Drop the unverified ranges involved, so the next request refetches them.
                    verify_file(&state, &src.file).await;
                    return Err("the chunks sent do not hash to the file".into());
                }
                if let Some(b) = held {
                    if tx.send(Ok(b)).await.is_err() {
                        return Err(CLIENT_GONE.into());
                    }
                }
                Ok(())
            }
            .await;
            if let Err(e) = sent {
                if e != CLIENT_GONE && !tx.is_closed() {
                    warn!("xet file {}: {e}", src.file);
                    let _ = tx.send(Err(std::io::Error::other(e))).await;
                }
                return;
            }
        }
    });
    let body = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Some((source, body))
}

/// End (exclusive) of the batch of chunks decoded together, starting at `entries[i]` and
/// before `last`: at most `DECODE_BATCH` bytes serialized and `DECODED_BATCH` decoded
/// (compressible chunks are much smaller serialized), or one chunk, so it always progresses.
fn batch_end(entries: &[IndexEntry], i: usize, last: usize) -> usize {
    let (mut j, mut serialized, mut decoded) = (i, 0u64, 0u64);
    while j < last {
        let (s, d) = (entries[j].serialized as u64, entries[j].size as u64);
        if j > i && (serialized + s > DECODE_BATCH || decoded + d > DECODED_BATCH) {
            break;
        }
        serialized += s;
        decoded += d;
        j += 1;
    }
    j
}

/// Decompress `pieces`, the chunks of one term starting at byte `at` of the file, and send
/// the part of them inside `[start, end)`. Chunks after it are neither read nor decoded, nor
/// those before it, except that with `leaves`, the `(hash, size)` of every chunk of the term
/// up to `end` is appended there: computed from the data for chunks sent, from the index for
/// chunks before `start`. With `hold`, the last batch is returned instead of sent.
async fn send_term(
    state: &SharedState,
    pieces: &[Piece],
    mut pos: u64,
    (start, end): (u64, u64),
    tx: &FileTx,
    mut leaves: Option<&mut Vec<([u8; 32], u64)>>,
    hold: bool,
) -> Result<Option<bytes::Bytes>, String> {
    let mut held = None;
    for p in pieces {
        let entries: Vec<IndexEntry> = p.entries().collect();
        let (mut skip, _) = p.bytes();
        let mut first = 0;
        while first < entries.len() && pos + entries[first].size as u64 <= start {
            if let Some(leaves) = leaves.as_deref_mut() {
                leaves.push((entries[first].hash, entries[first].size as u64));
            }
            pos += entries[first].size as u64;
            skip += entries[first].serialized as u64;
            first += 1;
        }
        if first == entries.len() {
            continue;
        }
        if pos >= end {
            break;
        }
        let mut last = first;
        let mut reach = pos;
        while last < entries.len() && reach < end {
            reach += entries[last].size as u64;
            last += 1;
        }
        let take: u64 = entries[first..last]
            .iter()
            .map(|e| e.serialized as u64)
            .sum();
        let reader = state
            .store
            .open_complete(&p.path)
            .await
            .ok_or_else(|| format!("cached range {} is gone", p.path.display()))?;
        let mut stream = Box::pin(
            reader
                .stream(skip, Some(skip + take))
                .await
                .map_err(|e| e.to_string())?,
        );
        let mut buf = bytes::BytesMut::new();
        let mut i = first;
        while i < last {
            let j = batch_end(&entries, i, last);
            let need: u64 = entries[i..j].iter().map(|e| e.serialized as u64).sum();
            while (buf.len() as u64) < need {
                match stream.next().await {
                    Some(Ok(b)) => buf.extend_from_slice(&b),
                    Some(Err(e)) => return Err(format!("reading {}: {e}", p.path.display())),
                    None => return Err(format!("{} is shorter than its index", p.path.display())),
                }
            }
            let batch = buf.split_to(need as usize).freeze();
            let sizes: Vec<u32> = entries[i..j].iter().map(|e| e.size).collect();
            let hash = leaves.is_some();
            let (data, hashes) =
                tokio::task::spawn_blocking(move || decode_chunks(&batch, &sizes, hash))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| format!("{}: {e}", p.path.display()))?;
            if let Some(leaves) = leaves.as_deref_mut() {
                // Data that doesn't match its own index went bad after it was cached: drop the
                // range (markers and all) so the next request fetches a good copy.
                if let Some(k) = hashes
                    .iter()
                    .zip(&entries[i..j])
                    .position(|(h, e)| *h != e.hash)
                {
                    Metrics::inc(&state.metrics.xet_verify_failures);
                    remove_range_locked(state, &p.path, false).await;
                    return Err(format!(
                        "chunk {} of {} does not match its index; range dropped",
                        p.from as usize + i + k,
                        p.path.display()
                    ));
                }
                let sizes = entries[i..j].iter().map(|e| e.size as u64);
                leaves.extend(hashes.into_iter().zip(sizes));
            }
            let len = data.len() as u64;
            let a = start.saturating_sub(pos).min(len) as usize;
            let b = end.saturating_sub(pos).min(len) as usize;
            pos += len;
            if a < b {
                // Whatever came before is sent now that there is more.
                if let Some(prev) = held.take() {
                    if tx.send(Ok(prev)).await.is_err() {
                        return Err(CLIENT_GONE.into());
                    }
                }
                let part = data.slice(a..b);
                if hold {
                    held = Some(part);
                } else if tx.send(Ok(part)).await.is_err() {
                    return Err(CLIENT_GONE.into());
                }
            }
            i = j;
        }
        if last < entries.len() {
            break; // reached `end` inside this piece
        }
    }
    Ok(held)
}

// ---- verification ----------------------------------------------------------------------------

/// If every chunk of `file` is in the cache, recompute its XET hash: on a match, mark the ranges
/// used as verified; on a mismatch, delete the unverified ones (never served again).
/// Runs after every range download and reconstruction request, so it is coalesced per file.
pub async fn verify_file(state: &SharedState, file: &str) {
    let Some(xet) = &state.xet else { return };
    {
        let mut verifying = xet.verifying.lock().unwrap();
        if let Some(again) = verifying.get_mut(file) {
            *again = true;
            return;
        }
        verifying.insert(file.to_string(), false);
    }
    loop {
        verify_once(state, xet, file).await;
        let mut verifying = xet.verifying.lock().unwrap();
        if verifying.get(file) == Some(&true) {
            verifying.insert(file.to_string(), false);
            continue;
        }
        verifying.remove(file);
        return;
    }
}

const MAX_MISSING_HINTS: usize = 10_000;

async fn verify_once(state: &SharedState, xet: &Xet, file: &str) {
    let Some(recon) = xet.read_recon(file).await else {
        return;
    };
    // Still waiting for the chunks that were missing last time? Then nothing to do yet.
    let hint = xet.first_missing.lock().unwrap().get(file).copied();
    if let Some(term) = hint.and_then(|i| recon.terms.get(i)) {
        if xet.cover(&term.hash, term.range).await.is_none() {
            return;
        }
    }
    let mut ranges: HashMap<&str, Vec<Usable>> = HashMap::new();
    let mut indexes = HashMap::new();
    let mut leaves = Vec::new();
    let mut used: Vec<(PathBuf, bool)> = Vec::new();
    for (i, term) in recon.terms.iter().enumerate() {
        if !ranges.contains_key(term.hash.as_str()) {
            let usable = xet
                .usable_ranges(&term.hash, None)
                .await
                .unwrap_or_default();
            ranges.insert(&term.hash, usable);
        }
        let Some(pieces) = pieces(&ranges[term.hash.as_str()], term.range, &mut indexes).await
        else {
            // Not everything is here yet: remember where to look next time.
            let mut hints = xet.first_missing.lock().unwrap();
            if hints.len() >= MAX_MISSING_HINTS {
                hints.clear();
            }
            hints.insert(file.to_string(), i);
            return;
        };
        let mut size = 0u64;
        for p in pieces {
            for e in p.entries() {
                leaves.push((e.hash, e.size as u64));
                size += e.size as u64;
            }
            if !used.iter().any(|(path, _)| path == &p.path) {
                used.push((p.path, p.verified));
            }
        }
        if size != term.unpacked_length as u64 {
            warn!("xet file {file}: cached chunk sizes disagree with its reconstruction");
        }
    }
    xet.first_missing.lock().unwrap().remove(file);
    if used.iter().all(|(_, v)| *v) {
        xet.mark_verified(file);
        return;
    }
    let expected = hash_from_hex(file).unwrap_or_default();
    // Hashing every chunk hash of a big file is CPU work: keep it off the async workers.
    let chunks = leaves.len();
    let actual = tokio::task::spawn_blocking(move || file_hash(&leaves)).await;
    let Ok(actual) = actual else { return };
    if actual == expected {
        for (path, _) in used.iter().filter(|(_, v)| !*v) {
            if let Err(e) = crate::store::write_file_atomic(&verified_path(path), b"").await {
                warn!("cannot mark {} verified: {e}", path.display());
            }
        }
        xet.mark_verified(file);
        Metrics::inc(&state.metrics.xet_files_verified);
        info!("xet file {file} verified ({chunks} chunks)");
    } else {
        Metrics::inc(&state.metrics.xet_verify_failures);
        warn!("xet file {file}: chunks do not hash to the file hash, dropping unverified ranges");
        for (path, _) in used.iter().filter(|(_, v)| !*v) {
            remove_segment(path).await;
        }
    }
}

/// Size of the XET chunk cache: (ranges, bytes including their `.hashes`/`.verified`, bytes of
/// ranges still downloading).
pub async fn stats(cache_dir: &Path) -> (u64, u64, u64) {
    let root = cache_dir.join("xet/xorbs");
    tokio::task::spawn_blocking(move || {
        let (mut count, mut bytes, mut partial) = (0, 0, 0);
        let dirs = |p: &Path| {
            std::fs::read_dir(p)
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
                .collect::<Vec<_>>()
        };
        for prefix in dirs(&root) {
            for xorb in dirs(&prefix) {
                for f in dirs(&xorb) {
                    let name = f
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    if name
                        .strip_suffix(".part")
                        .is_some_and(|base| parse_range_name(base).is_some())
                    {
                        partial += f.metadata().map(|m| m.len()).unwrap_or(0);
                    } else if parse_range_name(&name).is_some() {
                        count += 1;
                        // With its `.hashes`/`.verified`: what evicting it would free.
                        for p in [f.clone(), hashes_path(&f), verified_path(&f)] {
                            bytes += p.metadata().map(|m| m.len()).unwrap_or(0);
                        }
                    }
                }
            }
        }
        (count, bytes, partial)
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaves(v: &[(&str, u64)]) -> Vec<([u8; 32], u64)> {
        v.iter()
            .map(|(h, s)| (hash_from_hex(h).unwrap(), *s))
            .collect()
    }

    // Reference vectors from xet-core's `merklehash::aggregated_hashes::test_correctness`:
    // (leaves, xorb hash, file hash with the zero salt).
    type Vector = (&'static [(&'static str, u64)], &'static str, &'static str);
    #[rustfmt::skip]
    const VECTORS: &[Vector] = &[
        (&[("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300)], "71ec1275fca074724e2dd666921b3277c7cee603e4d025bcab2d4050015be2bc", "54e55dccc6653c612bdb5576c5d3cb34bb31bc4e100248abccf4c908b3ef7715"),
        (&[("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700)], "f62abe77e3fb9c954fe52b0028027ddc90c064c45951a4fd2211d87e5c0011db", "d1b068be5bbdb38992269e8efe61f601881e39f7a7585fd76883cc6ea5c23b44"),
        (&[("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700),("0000000000000000000000000000000000000000000000000000000000000000",0),("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",100),("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72",200),("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37",300),("adf8773496a9b7319b2e50dc98093f344053b17d8ad37100b9c07d9805988784",400),("4ac202caf347fc1e9c874b1ef6a1c5e619141eb775a6f43f0f0124ccd0060d9e",500),("b3b28636f65c149ea52eb1f94669466f70f033b54cea792824c696ba6ef3c389",600),("0e2c1a002aae913d2c0fc8ddfa4e9e14b7b311b3b0d458726d5d9f6a6318013c",700)], "6554007c9b5d0a5e7918f79596a1b68815c1407535585435f5735db761f21b88", "a8640ab81d48854e00078e12b1ea8be5d90be0ffb5f73a15b7009981d093ddd8"),
    ];

    #[test]
    fn merkle_hashes_match_xet_core() {
        for (v, xorb, file) in VECTORS {
            let l = leaves(v);
            assert_eq!(hash_hex(&aggregated_hash(&l)), *xorb);
            assert_eq!(hash_hex(&file_hash(&l)), *file);
        }
    }

    #[test]
    fn hash_hex_round_trips() {
        let h = "d6834b04843aaf16f29903e2428a99be635099f9ea5056cc4e95e7ec8a41509f";
        assert_eq!(hash_hex(&hash_from_hex(h).unwrap()), h);
        assert!(
            hash_from_hex("D6834B04843AAF16F29903E2428A99BE635099F9EA5056CC4E95E7EC8A41509F")
                .is_none()
        );
    }

    fn serialize(data: &[u8], scheme: u8) -> Vec<u8> {
        let payload = match scheme {
            0 => data.to_vec(),
            1 => {
                let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
                std::io::Write::write_all(&mut enc, data).unwrap();
                enc.finish().unwrap()
            }
            _ => unreachable!(),
        };
        let mut out = vec![0u8];
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes()[..3]);
        out.push(scheme);
        out.extend_from_slice(&(data.len() as u32).to_le_bytes()[..3]);
        out.extend_from_slice(&payload);
        out
    }

    #[test]
    fn indexes_segments_and_rejects_corruption() {
        let (a, b) = (vec![7u8; 1000], b"hello world".to_vec());
        let mut seg = serialize(&a, 1);
        seg.extend(serialize(&b, 0));
        let index = index_segment(&seg[..], seg.len() as u64, 2).unwrap();
        assert_eq!(index.len(), 2 * HASHES_ENTRY);
        let e = index_entry(&index, 1);
        assert_eq!((e.hash, e.size), (chunk_hash(&b), b.len() as u32));
        assert_eq!(
            index_entry(&index, 0).serialized as usize + e.serialized as usize,
            seg.len()
        );
        // Wrong chunk count, truncation, trailing garbage, bad header.
        assert!(index_segment(&seg[..], seg.len() as u64, 3).is_err());
        assert!(index_segment(&seg[..seg.len() - 1], seg.len() as u64 - 1, 2).is_err());
        let mut long = seg.clone();
        long.push(0);
        assert!(index_segment(&long[..], long.len() as u64, 2).is_err());
        let mut bad = seg.clone();
        bad[5] ^= 1; // uncompressed length of the first chunk
        assert!(index_segment(&bad[..], bad.len() as u64, 2).is_err());
    }

    #[test]
    fn decode_batches_are_bounded_by_decoded_size_too() {
        let entry = |size: u32, serialized: u32| IndexEntry {
            hash: [0; 32],
            size,
            serialized,
        };
        // Highly compressible: 64 KiB chunks serialized to 256 bytes. The serialized budget
        // alone would take all 1024 (64 MiB decoded); the decoded one stops at 4 MiB.
        let compressible: Vec<_> = (0..1024).map(|_| entry(64 << 10, 256)).collect();
        assert_eq!(batch_end(&compressible, 0, 1024), 64);
        assert_eq!(batch_end(&compressible, 1000, 1024), 1024);
        // Incompressible: the serialized budget applies (2 MiB).
        let raw: Vec<_> = (0..100).map(|_| entry(64 << 10, (64 << 10) + 8)).collect();
        assert_eq!(batch_end(&raw, 0, 100), 31);
        // One oversized chunk still makes a batch on its own.
        let big = vec![entry(8 << 20, 8 << 20), entry(1, 9)];
        assert_eq!(batch_end(&big, 0, 2), 1);
        assert_eq!(batch_end(&big, 1, 2), 2);
    }

    #[test]
    fn bg4_regroup_inverts_the_split() {
        for n in [0usize, 1, 2, 3, 4, 5, 6, 7, 1001] {
            let data: Vec<u8> = (0..n).map(|i| (i * 7 + 3) as u8).collect();
            let mut groups: Vec<u8> = Vec::new();
            for k in 0..4 {
                groups.extend(data.iter().skip(k).step_by(4));
            }
            assert_eq!(bg4_regroup(&groups), data, "n={n}");
        }
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range("bytes=0-9"), Some((0, 10)));
        assert_eq!(parse_range("bytes=5-"), Some((5, u64::MAX)));
        assert_eq!(parse_range("bytes=9-5"), None);
        assert_eq!(
            parse_range_name("3-7"),
            Some(ChunkRange { start: 3, end: 7 })
        );
        for bad in ["7-3", "3-3", "a-b", "-1", "3-7.hashes", "03-7x"] {
            assert_eq!(parse_range_name(bad), None, "{bad}");
        }
    }

    #[test]
    fn sealed_tokens_cannot_be_forged_or_altered() {
        let dir = tempfile::tempdir().unwrap();
        let xet = Xet::new(dir.path()).unwrap();
        let claims = Claims::Access {
            t: RepoType::Model,
            r: "org/name".into(),
            s: None,
            exp: 1,
            cas: None,
            tok: Some("upstream-secret".into()),
        };
        let token = xet.seal(&claims);
        assert!(!token.contains("upstream-secret"));
        assert!(matches!(xet.open(&token), Some(Claims::Access { r, .. }) if r == "org/name"));
        let mut raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&token)
            .unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 1;
        let tampered = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
        assert!(xet.open(&tampered).is_none());
        // Another mirror (another key) can't read it; the same cache dir (another node) can.
        assert!(Xet::new(tempfile::tempdir().unwrap().path())
            .unwrap()
            .open(&token)
            .is_none());
        assert!(Xet::new(dir.path()).unwrap().open(&token).is_some());
    }
}
