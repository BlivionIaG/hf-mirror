mod common;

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
