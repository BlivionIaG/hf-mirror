//! Model intelligence/agentic scores from the Artificial Analysis ranking site.
//!
//! Data source: Artificial Analysis (https://artificialanalysis.ai), free API.
//! Endpoint: `GET /api/v2/data/llms/models` with an `x-api-key` header. We surface
//! the Intelligence and Agentic indices (and Coding as a bonus). Attribution to
//! artificialanalysis.ai is required when displaying this data.
//!
//! Parsing/matching here is pure and unit-tested; the network fetch is a thin
//! wrapper so it can be pointed at a mock server in tests.

use anyhow::{anyhow, Result};
use serde::Serialize;

pub const DEFAULT_BASE_URL: &str = "https://artificialanalysis.ai";
pub const API_KEY_ENV: &str = "ARTIFICIAL_ANALYSIS_API_KEY";
pub const ATTRIBUTION: &str = "Scores: Artificial Analysis (https://artificialanalysis.ai)";

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ModelScore {
    pub id: String,
    pub name: String,
    pub slug: String,
    pub creator: Option<String>,
    /// Artificial Analysis Intelligence Index (0-100).
    pub intelligence: Option<f64>,
    /// Artificial Analysis Agentic Index (0-100).
    pub agentic: Option<f64>,
    /// Artificial Analysis Coding Index (0-100).
    pub coding: Option<f64>,
}

/// Parse the `data[]` array of the Artificial Analysis LLMs response.
pub fn parse_models(v: &serde_json::Value) -> Vec<ModelScore> {
    v.get("data")
        .and_then(|d| d.as_array())
        .map(|arr| arr.iter().filter_map(parse_one).collect())
        .unwrap_or_default()
}

fn parse_one(m: &serde_json::Value) -> Option<ModelScore> {
    let evals = m.get("evaluations");
    let get_f = |key: &str| evals.and_then(|e| e.get(key)).and_then(|x| x.as_f64());
    Some(ModelScore {
        id: m.get("id").and_then(|x| x.as_str())?.to_string(),
        name: m
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string(),
        slug: m
            .get("slug")
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string(),
        creator: m
            .get("model_creator")
            .and_then(|c| c.get("name"))
            .and_then(|x| x.as_str())
            .map(str::to_string),
        intelligence: get_f("artificial_analysis_intelligence_index"),
        agentic: get_f("artificial_analysis_agentic_index"),
        coding: get_f("artificial_analysis_coding_index"),
    })
}

/// Normalize a string for fuzzy matching: keep ASCII alphanumerics, lowercase.
pub fn normalize(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Derive a lookup query from a Hugging Face repo id: take the name part and
/// drop common quantization/format suffixes.
pub fn query_from_repo(repo: &str) -> String {
    let mut name = repo.rsplit('/').next().unwrap_or(repo).to_string();
    for suffix in ["-GGUF", "-AWQ", "-GPTQ", "-EXL2"] {
        let lower = name.to_ascii_lowercase();
        if let Some(pos) = lower.rfind(&suffix.to_ascii_lowercase()) {
            if pos + suffix.len() == name.len() {
                name.truncate(pos);
            }
        }
    }
    name
}

/// Best-effort match of a query (usually a model name) to a scored model:
/// exact normalized slug/name first, then a normalized substring match.
pub fn match_model<'a>(query: &str, models: &'a [ModelScore]) -> Option<&'a ModelScore> {
    let q = normalize(query);
    if q.is_empty() {
        return None;
    }
    models
        .iter()
        .find(|m| normalize(&m.slug) == q || normalize(&m.name) == q)
        .or_else(|| {
            models
                .iter()
                .find(|m| normalize(&m.name).contains(&q) || normalize(&m.slug).contains(&q))
        })
}

/// Filter models whose name/slug contains `query`, ranked by intelligence desc.
pub fn search_ranked(query: &str, models: &[ModelScore], limit: usize) -> Vec<ModelScore> {
    let q = normalize(query);
    let mut hits: Vec<ModelScore> = models
        .iter()
        .filter(|m| {
            q.is_empty() || normalize(&m.name).contains(&q) || normalize(&m.slug).contains(&q)
        })
        .cloned()
        .collect();
    hits.sort_by(|a, b| {
        b.intelligence
            .unwrap_or(f64::MIN)
            .partial_cmp(&a.intelligence.unwrap_or(f64::MIN))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.name.cmp(&b.name))
    });
    hits.truncate(limit);
    hits
}

/// Fetch model scores from Artificial Analysis. `base_url` is overridable for
/// tests; the real host is [`DEFAULT_BASE_URL`].
pub async fn fetch_scores(base_url: &str, api_key: &str) -> Result<Vec<ModelScore>> {
    let client = reqwest::Client::new();
    let url = format!("{}/api/v2/data/llms/models", base_url.trim_end_matches('/'));
    let resp = client.get(&url).header("x-api-key", api_key).send().await?;
    if !resp.status().is_success() {
        return Err(anyhow!("scores request failed: HTTP {}", resp.status()));
    }
    let body = resp.json::<serde_json::Value>().await?;
    Ok(parse_models(&body))
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn parses_intelligence_and_agentic() {
        let models = parse_models(&sample());
        assert_eq!(models.len(), 2);
        let o3 = &models[0];
        assert_eq!(o3.intelligence, Some(62.9));
        assert_eq!(o3.agentic, Some(40.1));
        assert_eq!(o3.coding, Some(55.8));
        assert_eq!(o3.creator.as_deref(), Some("OpenAI"));
        // Missing coding index parses as None.
        assert_eq!(models[1].coding, None);
    }

    #[test]
    fn query_from_repo_strips_quant_suffixes() {
        assert_eq!(
            query_from_repo("Qwen/Qwen2-0.5B-Instruct-GGUF"),
            "Qwen2-0.5B-Instruct"
        );
        assert_eq!(
            query_from_repo("meta-llama/Llama-3.1-8B-AWQ"),
            "Llama-3.1-8B"
        );
        assert_eq!(query_from_repo("openai/o3-mini"), "o3-mini");
    }

    #[test]
    fn matches_by_normalized_name() {
        let models = parse_models(&sample());
        let m = match_model("Llama 3.1 8B Instruct", &models).unwrap();
        assert_eq!(m.id, "id-llama");
        // Substring / normalized (ignores punctuation and case).
        let m2 = match_model("o3 mini", &models).unwrap();
        assert_eq!(m2.id, "id-o3");
        assert!(match_model("does-not-exist", &models).is_none());
    }

    #[test]
    fn search_ranks_by_intelligence() {
        let models = parse_models(&sample());
        // Empty query returns all, ranked by intelligence desc.
        let ranked = search_ranked("", &models, 10);
        assert_eq!(ranked[0].id, "id-o3");
        assert_eq!(ranked[1].id, "id-llama");
        assert_eq!(search_ranked("llama", &models, 10).len(), 1);
    }
}
