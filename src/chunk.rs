//! Fixed-size content chunking and manifests for the P2P swarm.
//!
//! A file is split into fixed-size shards. Each shard is hashed with BLAKE3
//! (fast, content-addressed), and the manifest carries a `root` hash over the
//! concatenation of the shard hashes. Peers exchange shards by index and verify
//! each one against the manifest, so a byte-corrupt or malicious peer cannot
//! poison the assembled file.

use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

/// A stable identifier for a logical file in the swarm.
///
/// Format: `"{repo_type}:{repo}@{revision}/{file}"`, e.g.
/// `"model:hf-internal-testing/tiny-random-gpt2@main/config.json"`.
pub fn content_key(repo_type: &str, repo: &str, revision: &str, file: &str) -> String {
    format!("{repo_type}:{repo}@{revision}/{file}")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkInfo {
    pub index: u32,
    pub offset: u64,
    pub size: u32,
    pub hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub key: String,
    pub repo: String,
    pub repo_type: String,
    pub revision: String,
    pub file: String,
    pub size: u64,
    pub chunk_size: u32,
    pub chunks: Vec<ChunkInfo>,
    /// BLAKE3 over the concatenation of all chunk hash bytes; identifies the
    /// exact content independent of the (mutable) logical key.
    pub root: String,
}

fn hash_hex(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

/// Build a manifest by reading `path` in `chunk_size` shards.
#[allow(clippy::too_many_arguments)]
pub async fn build_manifest(
    path: &Path,
    key: String,
    repo: String,
    repo_type: String,
    revision: String,
    file: String,
    chunk_size: u32,
) -> std::io::Result<Manifest> {
    assert!(chunk_size > 0, "chunk_size must be positive");

    let mut f = tokio::fs::File::open(path).await?;
    let size = f.metadata().await?.len();

    let mut chunks = Vec::new();
    let mut root_hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; chunk_size as usize];
    let mut offset: u64 = 0;
    let mut index: u32 = 0;

    loop {
        let n = read_full(&mut f, &mut buf).await?;
        if n == 0 {
            break;
        }
        let data = &buf[..n];
        let hash = blake3::hash(data);
        root_hasher.update(hash.as_bytes());

        chunks.push(ChunkInfo {
            index,
            offset,
            size: n as u32,
            hash: hash.to_hex().to_string(),
        });

        offset += n as u64;
        index += 1;

        if n < buf.len() {
            break;
        }
    }

    Ok(Manifest {
        key,
        repo,
        repo_type,
        revision,
        file,
        size,
        chunk_size,
        chunks,
        root: root_hasher.finalize().to_hex().to_string(),
    })
}

/// Read a single chunk's bytes from `path` using `info.offset`/`info.size`.
pub async fn read_chunk(path: &Path, info: &ChunkInfo) -> std::io::Result<Vec<u8>> {
    let mut f = tokio::fs::File::open(path).await?;
    f.seek(std::io::SeekFrom::Start(info.offset)).await?;
    let mut buf = vec![0u8; info.size as usize];
    let n = read_full(&mut f, &mut buf).await?;
    buf.truncate(n);
    Ok(buf)
}

/// Verify `data` against an expected BLAKE3 hex digest.
pub fn verify_chunk(data: &[u8], expected_hash: &str) -> bool {
    hash_hex(data) == expected_hash
}

/// Read up to `buf.len()` bytes, tolerating short reads until EOF.
async fn read_full<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = reader.read(&mut buf[filled..]).await?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    async fn write_temp(data: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.bin");
        let mut f = tokio::fs::File::create(&path).await.unwrap();
        f.write_all(data).await.unwrap();
        f.flush().await.unwrap();
        (dir, path)
    }

    fn patterned(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 251) as u8).collect()
    }

    #[tokio::test]
    async fn manifest_splits_into_expected_chunks() {
        let data = patterned(1000);
        let (_dir, path) = write_temp(&data).await;

        let manifest = build_manifest(
            &path,
            "k".into(),
            "org/name".into(),
            "model".into(),
            "main".into(),
            "f.bin".into(),
            256,
        )
        .await
        .unwrap();

        assert_eq!(manifest.size, 1000);
        assert_eq!(manifest.chunks.len(), 4); // 256*3 + 232
        assert_eq!(manifest.chunks[0].size, 256);
        assert_eq!(manifest.chunks[3].size, 232);
        assert_eq!(manifest.chunks[3].offset, 768);
    }

    #[tokio::test]
    async fn chunks_roundtrip_and_verify() {
        let data = patterned(1000);
        let (_dir, path) = write_temp(&data).await;
        let manifest = build_manifest(
            &path,
            "k".into(),
            "org/name".into(),
            "model".into(),
            "main".into(),
            "f.bin".into(),
            256,
        )
        .await
        .unwrap();

        let mut reassembled = Vec::new();
        for info in &manifest.chunks {
            let bytes = read_chunk(&path, info).await.unwrap();
            assert!(verify_chunk(&bytes, &info.hash));
            reassembled.extend_from_slice(&bytes);
        }
        assert_eq!(reassembled, data);
    }

    #[tokio::test]
    async fn verify_rejects_tampered_data() {
        let data = patterned(300);
        let (_dir, path) = write_temp(&data).await;
        let manifest = build_manifest(
            &path,
            "k".into(),
            "org/name".into(),
            "model".into(),
            "main".into(),
            "f.bin".into(),
            256,
        )
        .await
        .unwrap();

        let mut bytes = read_chunk(&path, &manifest.chunks[0]).await.unwrap();
        bytes[0] ^= 0xFF;
        assert!(!verify_chunk(&bytes, &manifest.chunks[0].hash));
    }

    #[tokio::test]
    async fn identical_content_has_identical_root() {
        let data = patterned(777);
        let (_d1, p1) = write_temp(&data).await;
        let (_d2, p2) = write_temp(&data).await;
        let m1 = build_manifest(
            &p1,
            "a".into(),
            "r".into(),
            "model".into(),
            "main".into(),
            "f".into(),
            128,
        )
        .await
        .unwrap();
        let m2 = build_manifest(
            &p2,
            "b".into(),
            "r".into(),
            "model".into(),
            "main".into(),
            "f".into(),
            128,
        )
        .await
        .unwrap();
        // Different keys, same bytes => same root.
        assert_eq!(m1.root, m2.root);
    }

    #[test]
    fn content_key_format() {
        assert_eq!(
            content_key("model", "org/name", "main", "sub/f.bin"),
            "model:org/name@main/sub/f.bin"
        );
    }
}
