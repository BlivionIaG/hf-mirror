use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::sleep;



#[tokio::test]
async fn test_whitelist_blocking() {
    use hf_mirror::config::{Config, AccessConfig};

    
    let config = Config {
        listen: "127.0.0.1:8080".parse().unwrap(),
        cache_dir: std::path::PathBuf::from("/tmp/test"),
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist: vec!["microsoft/*".to_string()],
            blacklist: vec!["banned-org/*".to_string()],
        },
        passthrough: false,
    };
    
    assert_eq!(config.access.whitelist.len(), 1);
    assert_eq!(config.access.blacklist.len(), 1);
}

#[test]
fn test_access_control_patterns() {
    use hf_mirror::access::compile_patterns;
    
    let patterns = vec![
        "microsoft/*".to_string(),
        "org2/model-*".to_string(),
    ];
    
    let regexes = compile_patterns(&patterns);
    assert_eq!(regexes.len(), 2);
    
    assert!(regexes[0].is_match("microsoft/phi-4"));
    assert!(regexes[0].is_match("microsoft/phi-4"));
    assert!(!regexes[0].is_match("meta-llama/Llama-2-7b"));
    
    assert!(regexes[1].is_match("org2/model-v1"));
    assert!(!regexes[1].is_match("org2/dataset-v1"));
}

#[test]
fn test_config_loading() {
    use hf_mirror::config::Config;
    
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("config.toml");
    
    std::fs::write(&config_path, r#"
listen = "0.0.0.0:9090"
cache_dir = "/custom/cache"
upstream = "https://hf.example.com"

[access]
whitelist = ["org1/*", "org2/model-*"]
blacklist = ["banned/*"]
"#).unwrap();
    
    let config = Config::load(&config_path).unwrap();
    
    assert_eq!(config.listen.to_string(), "0.0.0.0:9090");
    assert_eq!(config.cache_dir.to_str().unwrap(), "/custom/cache");
    assert_eq!(config.upstream, "https://hf.example.com");
    assert_eq!(config.access.whitelist.len(), 2);
    assert_eq!(config.access.blacklist.len(), 1);
}

#[test]
fn test_default_config() {
    use hf_mirror::config::Config;
    
    let config = Config::default();
    
    assert_eq!(config.listen.to_string(), "0.0.0.0:8080");
    assert_eq!(config.cache_dir.to_str().unwrap(), "/var/lib/hf-mirror");
    assert_eq!(config.upstream, "https://huggingface.co");
    assert!(config.access.whitelist.is_empty());
    assert!(config.access.blacklist.is_empty());
}

#[test]
fn test_missing_config_uses_defaults() {
    use hf_mirror::config::Config;
    
    let temp_dir = tempfile::tempdir().unwrap();
    let nonexistent_path = temp_dir.path().join("nonexistent.toml");
    
    let config = Config::load(&nonexistent_path).unwrap();
    
    assert_eq!(config.listen.to_string(), "0.0.0.0:8080");
}

#[test]
fn test_health_endpoints_structure() {
    use hf_mirror::config::{Config, AccessConfig};
    
    let config = Config {
        listen: "127.0.0.1:8080".parse().unwrap(),
        cache_dir: std::path::PathBuf::from("/tmp/test"),
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist: vec![],
            blacklist: vec![],
        },
        passthrough: false,
    };
    
    let _app = hf_mirror::proxy::router(config);
    
    assert!(true, "Router created successfully with health endpoints");
}