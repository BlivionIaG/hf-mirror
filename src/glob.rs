//! Anchored glob patterns: `*` matches any run of characters (`/` included), `?` (when
//! enabled) exactly one, everything else is literal. Used for access rules and include filters.

#[derive(Clone, Debug)]
pub struct Glob {
    pattern: Vec<char>,
    question_mark: bool,
    ignore_case: bool,
}

impl Glob {
    /// `*` only; `?` is literal. Case-insensitive (ASCII): for repo ids, which the Hub treats
    /// case-insensitively.
    pub fn repo_pattern(pattern: &str) -> Self {
        Self::new(pattern, false, true)
    }

    /// fnmatch-style `*` and `?`, case-sensitive: for file paths (`allow_patterns` in
    /// `huggingface_hub`).
    pub fn path_pattern(pattern: &str) -> Self {
        Self::new(pattern, true, false)
    }

    fn new(pattern: &str, question_mark: bool, ignore_case: bool) -> Self {
        let lower = |c: char| {
            if ignore_case {
                c.to_ascii_lowercase()
            } else {
                c
            }
        };
        Self {
            pattern: pattern.chars().map(lower).collect(),
            question_mark,
            ignore_case,
        }
    }

    pub fn is_match(&self, text: &str) -> bool {
        let p = &self.pattern;
        let t: Vec<char> = text
            .chars()
            .map(|c| {
                if self.ignore_case {
                    c.to_ascii_lowercase()
                } else {
                    c
                }
            })
            .collect();
        // Greedy match, backtracking only to the last `*` (linear in practice, no recursion).
        let (mut pi, mut ti) = (0, 0);
        let mut star: Option<(usize, usize)> = None;
        while ti < t.len() {
            if pi < p.len() && p[pi] == '*' {
                star = Some((pi, ti));
                pi += 1;
            } else if pi < p.len() && (p[pi] == t[ti] || (self.question_mark && p[pi] == '?')) {
                pi += 1;
                ti += 1;
            } else if let Some((s, mark)) = star {
                pi = s + 1;
                ti = mark + 1;
                star = Some((s, mark + 1));
            } else {
                return false;
            }
        }
        p[pi..].iter().all(|c| *c == '*')
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_patterns() {
        let g = Glob::repo_pattern("Meta-Llama/*");
        assert!(g.is_match("meta-llama/Llama-3.1-8B"));
        assert!(!g.is_match("not-meta-llama/x"));
        assert!(!g.is_match("meta-llama"));
        assert!(Glob::repo_pattern("*/private-*").is_match("org/private-x"));
        assert!(!Glob::repo_pattern("org/model.v1").is_match("org/modelXv1"));
        assert!(!Glob::repo_pattern("org/m?").is_match("org/mx"));
        assert!(Glob::repo_pattern("*").is_match(""));
        assert!(Glob::repo_pattern("a*b*c").is_match("aXXbYYbc"));
        assert!(!Glob::repo_pattern("a*b*c").is_match("aXXbYYb"));
    }

    #[test]
    fn path_patterns() {
        let g = Glob::path_pattern("*.safetensors");
        assert!(g.is_match("model-00001-of-00002.safetensors"));
        assert!(g.is_match("sub/dir/x.safetensors"));
        assert!(!g.is_match("x.safetensors.index.json"));
        assert!(!g.is_match("X.SAFETENSORS"));
        assert!(Glob::path_pattern("config.???n").is_match("config.json"));
        assert!(!Glob::path_pattern("a?c").is_match("ac"));
        assert!(Glob::path_pattern("tokenizer*").is_match("tokenizer.json"));
    }
}
