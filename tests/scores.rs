mod common;

use hf_mirror::client::search_with_scores;
use hf_mirror::scores::{fetch_scores, match_model};

fn sample() -> serde_json::Value {
    serde_json::json!({
        "status": 200,
        "data": [
            {
                "id": "id-o3", "name": "o3-mini", "slug": "o3-mini",
                "model_creator": {"name": "OpenAI"},
                "evaluations": {
                    "artificial_analysis_intelligence_index": 62.9,
                    "artificial_analysis_agentic_index": 40.1,
                    "artificial_analysis_coding_index": 55.8
                }
            },
            {
                "id": "id-llama", "name": "Llama 3.1 8B Instruct", "slug": "llama-3-1-8b-instruct",
                "model_creator": {"name": "Meta"},
                "evaluations": {
                    "artificial_analysis_intelligence_index": 30.5,
                    "artificial_analysis_agentic_index": 12.0
                }
            }
        ]
    })
}

#[tokio::test]
async fn fetch_and_match_intelligence_and_agentic() {
    let addr = common::spawn_mock_scores(sample()).await;
    let base = format!("http://{}", addr);

    let models = fetch_scores(&base, "test-key").await.unwrap();
    assert_eq!(models.len(), 2);

    // Match a HF-style model name to its scores.
    let m = match_model("Llama 3.1 8B Instruct", &models).unwrap();
    assert_eq!(m.intelligence, Some(30.5));
    assert_eq!(m.agentic, Some(12.0));

    let o3 = match_model("o3-mini", &models).unwrap();
    assert_eq!(o3.intelligence, Some(62.9));
    assert_eq!(o3.agentic, Some(40.1));
    assert_eq!(o3.coding, Some(55.8));
}

#[tokio::test]
async fn search_results_annotated_with_scores() {
    // Master with a seeded catalog (offline / local-only search).
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    common::setup_cached_file(
        &cache,
        "meta-llama/Llama-3.1-8B-Instruct",
        "config.json",
        b"x",
    );
    common::setup_cached_file(&cache, "org/other-model", "config.json", b"y");
    let master = common::spawn_master_with_swarm(cache, 256).await;
    let master_url = format!("http://{}", master);

    let scores_addr = common::spawn_mock_scores(sample()).await;
    let scores_base = format!("http://{}", scores_addr);

    let results = search_with_scores(&master_url, "llama", 10, true, &scores_base, "key")
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].repo, "meta-llama/Llama-3.1-8B-Instruct");
    assert_eq!(results[0].intelligence, Some(30.5));
    assert_eq!(results[0].agentic, Some(12.0));
}
