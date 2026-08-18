use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub listen: SocketAddr,
    pub cache_dir: PathBuf,
    pub upstream: String,
    pub access: AccessConfig,
    #[serde(default)]
    pub passthrough: bool,
    #[serde(default)]
    pub swarm: SwarmConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AccessConfig {
    #[serde(default)]
    pub whitelist: Vec<String>,
    #[serde(default)]
    pub blacklist: Vec<String>,
}

/// Configuration for the P2P swarm layer. When `enabled`, the mirror exposes
/// tracker + seed endpoints under `/_swarm/*` so client nodes can fetch a file
/// as chunks from each other (and from the master as a fallback seed).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SwarmConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Fixed shard size in bytes. Must be identical across a cluster.
    #[serde(default = "default_chunk_size")]
    pub chunk_size: u32,
    /// When a manifest is requested for a file the master does not yet have,
    /// download it from upstream first (the "regen from outside" mode).
    #[serde(default = "default_true")]
    pub regen_from_upstream: bool,
}

fn default_chunk_size() -> u32 {
    4 * 1024 * 1024
}

fn default_true() -> bool {
    true
}

impl Default for SwarmConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            chunk_size: default_chunk_size(),
            regen_from_upstream: true,
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "0.0.0.0:8080".parse().unwrap(),
            cache_dir: PathBuf::from("/var/lib/hf-mirror"),
            upstream: "https://huggingface.co".to_string(),
            access: AccessConfig {
                whitelist: vec![],
                blacklist: vec![],
            },
            passthrough: false,
            swarm: SwarmConfig::default(),
        }
    }
}

impl Config {
    pub fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        if path.exists() {
            let content = std::fs::read_to_string(path)?;
            let config: Config = toml::from_str(&content)?;
            Ok(config)
        } else {
            Ok(Config::default())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = Config::default();

        assert_eq!(config.listen.to_string(), "0.0.0.0:8080");
        assert_eq!(config.cache_dir.to_str().unwrap(), "/var/lib/hf-mirror");
        assert_eq!(config.upstream, "https://huggingface.co");
        assert!(config.access.whitelist.is_empty());
        assert!(config.access.blacklist.is_empty());
        assert!(!config.passthrough);
    }

    #[test]
    fn test_config_loading() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_path = temp_dir.path().join("config.toml");

        std::fs::write(
            &config_path,
            r#"
listen = "0.0.0.0:9090"
cache_dir = "/custom/cache"
upstream = "https://hf.example.com"
passthrough = true

[access]
whitelist = ["org1/*", "org2/model-*"]
blacklist = ["banned/*"]
"#,
        )
        .unwrap();

        let config = Config::load(&config_path).unwrap();

        assert_eq!(config.listen.to_string(), "0.0.0.0:9090");
        assert_eq!(config.cache_dir.to_str().unwrap(), "/custom/cache");
        assert_eq!(config.upstream, "https://hf.example.com");
        assert!(config.passthrough);
        assert_eq!(config.access.whitelist.len(), 2);
        assert_eq!(config.access.blacklist.len(), 1);
    }

    #[test]
    fn test_missing_config_uses_defaults() {
        let temp_dir = tempfile::tempdir().unwrap();
        let nonexistent_path = temp_dir.path().join("nonexistent.toml");

        let config = Config::load(&nonexistent_path).unwrap();

        assert_eq!(config.listen.to_string(), "0.0.0.0:8080");
        assert!(config.access.whitelist.is_empty());
    }

    #[test]
    fn test_passthrough_default_false() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config_path = temp_dir.path().join("config.toml");

        std::fs::write(
            &config_path,
            r#"
listen = "0.0.0.0:9090"
cache_dir = "/tmp/cache"
upstream = "https://huggingface.co"

[access]
"#,
        )
        .unwrap();

        let config = Config::load(&config_path).unwrap();
        assert!(!config.passthrough);
    }
}
