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
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AccessConfig {
    #[serde(default)]
    pub whitelist: Vec<String>,
    #[serde(default)]
    pub blacklist: Vec<String>,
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
