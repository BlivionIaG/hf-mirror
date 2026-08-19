use hf_mirror::access::{compile_patterns, AccessControl};
use hf_mirror::config::{AccessConfig, Config};

#[test]
fn test_access_control_patterns() {
    let patterns = vec!["microsoft/*".to_string(), "org2/model-*".to_string()];

    let regexes = compile_patterns(&patterns).unwrap();
    assert_eq!(regexes.len(), 2);

    assert!(regexes[0].is_match("microsoft/phi-4"));
    assert!(!regexes[0].is_match("meta-llama/Llama-2-7b"));

    assert!(regexes[1].is_match("org2/model-v1"));
    assert!(!regexes[1].is_match("org2/dataset-v1"));
}

/// Exercises the actual allow/deny decision through the public `AccessControl`
/// API (previously this test only asserted the configured list lengths).
#[test]
fn test_whitelist_and_blacklist_decisions() {
    let access = AccessConfig {
        whitelist: vec!["microsoft/*".to_string()],
        blacklist: vec!["microsoft/secret-*".to_string()],
    };

    let control = AccessControl {
        whitelist: compile_patterns(&access.whitelist).unwrap(),
        blacklist: compile_patterns(&access.blacklist).unwrap(),
    };

    assert!(control.is_allowed("microsoft/phi-4"));
    assert!(!control.is_allowed("meta-llama/Llama-2-7b"));
    // Blacklist takes precedence even when the repo also matches the whitelist.
    assert!(!control.is_allowed("microsoft/secret-model"));
}

#[test]
fn test_router_builds_successfully() {
    let config = Config {
        listen: "127.0.0.1:8080".parse().unwrap(),
        cache_dir: std::path::PathBuf::from("/tmp/test"),
        upstream: "https://huggingface.co".to_string(),
        access: AccessConfig {
            whitelist: vec!["microsoft/*".to_string()],
            blacklist: vec!["banned-org/*".to_string()],
        },
        passthrough: false,
        swarm: hf_mirror::config::SwarmConfig::default(),
    };

    assert!(
        hf_mirror::proxy::router(config).is_ok(),
        "router should build with valid access patterns"
    );
}
