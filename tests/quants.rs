mod common;

use hf_mirror::client::find_quants;

#[tokio::test]
async fn find_quants_parses_gguf_tree() {
    let tree = serde_json::json!([
        {"type": "file", "path": "README.md", "size": 10},
        {"type": "file", "path": "model.Q4_K_M.gguf", "size": 4000},
        {"type": "file", "path": "model.Q8_0.gguf", "size": 8000},
        {"type": "directory", "path": "sub"},
        {"type": "file", "path": "model.IQ4_XS.gguf", "size": 3800},
        {"type": "file", "path": "config.json", "size": 5}
    ]);
    let addr = common::spawn_mock_hf_api(tree).await;

    let quants = find_quants(
        &format!("http://{}", addr),
        "org/Model-GGUF",
        "model",
        "main",
    )
    .await
    .unwrap();

    let labels: Vec<_> = quants.iter().map(|q| q.label.clone().unwrap()).collect();
    assert_eq!(labels, vec!["IQ4_XS", "Q4_K_M", "Q8_0"]);
    assert!(quants.iter().all(|q| q.format == "gguf"));
    // Non-model files are excluded.
    assert_eq!(quants.len(), 3);
    assert_eq!(quants[1].size, Some(4000));
}

#[tokio::test]
async fn find_quants_detects_awq_weights() {
    let tree = serde_json::json!([
        {"type": "file", "path": "config.json", "size": 1},
        {"type": "file", "path": "model.safetensors", "size": 4_000_000},
        {"type": "file", "path": "tokenizer.json", "size": 2}
    ]);
    let addr = common::spawn_mock_hf_api(tree).await;

    let quants = find_quants(
        &format!("http://{}", addr),
        "org/Model-AWQ",
        "model",
        "main",
    )
    .await
    .unwrap();

    assert_eq!(quants.len(), 1);
    assert_eq!(quants[0].format, "awq");
    assert_eq!(quants[0].file, "model.safetensors");
}
