//! Quantization discovery: classify a repo's files into quant "options" a user
//! can pick from (GGUF quant levels like `Q4_K_M`, or AWQ/GPTQ/EXL2 weights).
//!
//! The parsing/classification here is pure and unit-tested; the network fetch of
//! a repo's file tree lives in `client.rs`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuantFile {
    pub repo: String,
    pub file: String,
    /// One of: gguf, awq, gptq, exl2.
    pub format: String,
    /// Quant level when detectable (e.g. `Q4_K_M`, `IQ4_XS`, `F16`). GGUF only.
    pub label: Option<String>,
    pub size: Option<u64>,
}

/// Detect the quantization format for a `(repo, file)` pair, if any.
pub fn detect_format(repo: &str, file: &str) -> Option<&'static str> {
    let f = file.to_ascii_lowercase();
    let r = repo.to_ascii_lowercase();

    if f.ends_with(".gguf") {
        return Some("gguf");
    }
    // AWQ / GPTQ / EXL2 ship weights as .safetensors (or .bin); the format is
    // indicated by the repo or file name.
    let is_weight = f.ends_with(".safetensors") || f.ends_with(".bin") || f.ends_with(".pt");
    let tagged = |needle: &str| r.contains(needle) || f.contains(needle);
    if tagged("exl2") {
        return Some("exl2");
    }
    if tagged("awq") && is_weight {
        return Some("awq");
    }
    if tagged("gptq") && is_weight {
        return Some("gptq");
    }
    None
}

/// Parse a GGUF quant level from a filename, e.g. `foo.Q4_K_M.gguf` -> `Q4_K_M`,
/// `bar.IQ4_XS-00001-of-00003.gguf` -> `IQ4_XS`. Returns an uppercased label.
pub fn parse_gguf_label(file: &str) -> Option<String> {
    // Work on the basename without the .gguf extension.
    let base = file.rsplit('/').next().unwrap_or(file);
    let stem = base
        .strip_suffix(".gguf")
        .or_else(|| base.strip_suffix(".GGUF"))?;

    // Tokens are separated by '.', '-', or '_' groups; quant labels themselves
    // use '_' internally (Q4_K_M), so scan for the known shapes directly.
    let re =
        regex::Regex::new(r"(?i)\b(IQ\d+[A-Z0-9_]*|Q\d+(_[A-Z0-9]+)*|BF16|FP16|F16|F32)\b").ok()?;

    // Prefer the last match (closest to the extension) since model names may
    // contain digits that look quant-ish.
    let m = re.find_iter(stem).last()?;
    Some(m.as_str().to_ascii_uppercase())
}

/// Classify a single repo file into a `QuantFile`, or `None` if it is not a
/// selectable quant artifact (configs, tokenizers, base weights, etc.).
pub fn classify(repo: &str, file: &str, size: Option<u64>) -> Option<QuantFile> {
    let format = detect_format(repo, file)?;
    let label = if format == "gguf" {
        parse_gguf_label(file)
    } else {
        None
    };
    Some(QuantFile {
        repo: repo.to_string(),
        file: file.to_string(),
        format: format.to_string(),
        label,
        size,
    })
}

/// Turn a repo file listing into the quant options it contains, sorted by
/// format then quant label then filename.
pub fn quant_files(repo: &str, files: &[(String, Option<u64>)]) -> Vec<QuantFile> {
    let mut out: Vec<QuantFile> = files
        .iter()
        .filter_map(|(name, size)| classify(repo, name, *size))
        .collect();
    out.sort_by(|a, b| {
        a.format
            .cmp(&b.format)
            .then_with(|| a.label.cmp(&b.label))
            .then_with(|| a.file.cmp(&b.file))
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_gguf() {
        assert_eq!(
            detect_format("org/Model-GGUF", "m.Q4_K_M.gguf"),
            Some("gguf")
        );
        assert_eq!(detect_format("org/x", "sub/dir/m.Q8_0.GGUF"), Some("gguf"));
    }

    #[test]
    fn detects_awq_gptq_exl2_from_repo_or_file() {
        assert_eq!(
            detect_format("org/Model-AWQ", "model.safetensors"),
            Some("awq")
        );
        assert_eq!(
            detect_format("org/Model-GPTQ", "model.safetensors"),
            Some("gptq")
        );
        assert_eq!(
            detect_format("org/Model-exl2", "output.safetensors"),
            Some("exl2")
        );
        // Plain safetensors with no quant marker is not a quant.
        assert_eq!(detect_format("org/Model", "model.safetensors"), None);
        assert_eq!(detect_format("org/Model", "config.json"), None);
    }

    #[test]
    fn parses_gguf_labels() {
        assert_eq!(
            parse_gguf_label("llama-2-7b.Q4_K_M.gguf").as_deref(),
            Some("Q4_K_M")
        );
        assert_eq!(
            parse_gguf_label("Meta-Llama-3-8B.Q8_0.gguf").as_deref(),
            Some("Q8_0")
        );
        assert_eq!(
            parse_gguf_label("model.IQ4_XS.gguf").as_deref(),
            Some("IQ4_XS")
        );
        assert_eq!(parse_gguf_label("model.Q2_K.gguf").as_deref(), Some("Q2_K"));
        assert_eq!(parse_gguf_label("m.f16.gguf").as_deref(), Some("F16"));
        // Split files keep the quant label.
        assert_eq!(
            parse_gguf_label("big.Q5_K_M-00001-of-00009.gguf").as_deref(),
            Some("Q5_K_M")
        );
        // Non-gguf returns None.
        assert_eq!(parse_gguf_label("model.safetensors"), None);
    }

    #[test]
    fn quant_files_filters_and_sorts() {
        let files = vec![
            ("README.md".to_string(), Some(10)),
            ("config.json".to_string(), Some(20)),
            ("model.Q8_0.gguf".to_string(), Some(8000)),
            ("model.Q4_K_M.gguf".to_string(), Some(4000)),
            ("model.IQ4_XS.gguf".to_string(), Some(3800)),
        ];
        let quants = quant_files("org/Model-GGUF", &files);
        let labels: Vec<_> = quants.iter().map(|q| q.label.clone().unwrap()).collect();
        // All gguf, sorted by label (IQ4_XS < Q4_K_M < Q8_0 lexicographically).
        assert_eq!(labels, vec!["IQ4_XS", "Q4_K_M", "Q8_0"]);
        assert!(quants.iter().all(|q| q.format == "gguf"));
        assert_eq!(quants.len(), 3);
    }

    #[test]
    fn awq_repo_lists_weight_files_only() {
        let files = vec![
            ("config.json".to_string(), Some(1)),
            ("model.safetensors".to_string(), Some(4_000_000)),
            ("tokenizer.json".to_string(), Some(2)),
        ];
        let quants = quant_files("org/Model-AWQ", &files);
        assert_eq!(quants.len(), 1);
        assert_eq!(quants[0].format, "awq");
        assert_eq!(quants[0].file, "model.safetensors");
        assert_eq!(quants[0].label, None);
    }
}
