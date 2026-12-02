//! Allow/deny lists on repositories.
//!
//! Patterns are globs (`*` = any characters, everything else literal), anchored, and
//! case-insensitive (the Hub treats `Meta-Llama/x` and `meta-llama/x` as the same repo, so a
//! case-sensitive deny rule would be trivially bypassed). A pattern can optionally be prefixed
//! with a repo type: `models/`, `datasets/` or `spaces/`. Without a prefix it applies to all
//! three types.
//!
//! ```toml
//! [access]
//! allow = ["meta-llama/*", "Qwen/*", "datasets/HuggingFaceFW/*"]
//! deny  = ["*/private-*", "spaces/*"]
//! ```
//!
//! Deny is checked first; an empty allow list allows everything not denied.

use regex::{Regex, RegexBuilder};

use crate::config::AccessConfig;
use crate::hub::RepoType;

#[derive(Clone, Default)]
pub struct AccessControl {
    allow: Vec<Rule>,
    deny: Vec<Rule>,
}

#[derive(Clone)]
struct Rule {
    pattern: String,
    repo_type: Option<RepoType>,
    regex: Regex,
}

/// Outcome of an access check, with the rule responsible (for logs).
#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Allowed,
    Denied(String),
    NotAllowed,
}

impl AccessControl {
    pub fn new(config: &AccessConfig) -> anyhow::Result<Self> {
        Ok(Self {
            allow: compile(&config.allow)?,
            deny: compile(&config.deny)?,
        })
    }

    /// Whether any rule is configured at all.
    pub fn is_enabled(&self) -> bool {
        !self.allow.is_empty() || !self.deny.is_empty()
    }

    pub fn check(&self, repo_type: RepoType, repo: &str) -> Decision {
        if let Some(rule) = self.deny.iter().find(|r| r.matches(repo_type, repo)) {
            return Decision::Denied(rule.pattern.clone());
        }
        if self.allow.is_empty() || self.allow.iter().any(|r| r.matches(repo_type, repo)) {
            Decision::Allowed
        } else {
            Decision::NotAllowed
        }
    }

    pub fn is_allowed(&self, repo_type: RepoType, repo: &str) -> bool {
        self.check(repo_type, repo) == Decision::Allowed
    }
}

impl Rule {
    fn matches(&self, repo_type: RepoType, repo: &str) -> bool {
        self.repo_type.is_none_or(|t| t == repo_type) && self.regex.is_match(repo)
    }
}

fn compile(patterns: &[String]) -> anyhow::Result<Vec<Rule>> {
    patterns
        .iter()
        .map(|p| {
            let trimmed = p.trim();
            if trimmed.is_empty() {
                anyhow::bail!("empty access pattern");
            }
            let (repo_type, glob) = match trimmed.split_once('/') {
                Some(("models", rest)) => (Some(RepoType::Model), rest),
                Some(("datasets", rest)) => (Some(RepoType::Dataset), rest),
                Some(("spaces", rest)) => (Some(RepoType::Space), rest),
                _ => (None, trimmed),
            };
            let body = glob
                .split('*')
                .map(regex::escape)
                .collect::<Vec<_>>()
                .join(".*");
            let regex = RegexBuilder::new(&format!("^{body}$"))
                .case_insensitive(true)
                .build()
                .map_err(|e| anyhow::anyhow!("invalid access pattern '{p}': {e}"))?;
            Ok(Rule {
                pattern: trimmed.to_string(),
                repo_type,
                regex,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use RepoType::*;

    fn acl(allow: &[&str], deny: &[&str]) -> AccessControl {
        AccessControl::new(&AccessConfig {
            allow: allow.iter().map(|s| s.to_string()).collect(),
            deny: deny.iter().map(|s| s.to_string()).collect(),
        })
        .unwrap()
    }

    #[test]
    fn empty_allows_all() {
        let a = acl(&[], &[]);
        assert!(!a.is_enabled());
        assert!(a.is_allowed(Model, "any/thing"));
    }

    #[test]
    fn patterns_are_anchored_and_escaped() {
        let a = acl(&["microsoft/*", "org/model.v1"], &[]);
        assert!(a.is_allowed(Model, "microsoft/phi-4"));
        assert!(!a.is_allowed(Model, "not-microsoft/phi-4"));
        assert!(!a.is_allowed(Model, "microsoft"));
        assert!(a.is_allowed(Model, "org/model.v1"));
        assert!(!a.is_allowed(Model, "org/modelXv1"));
    }

    #[test]
    fn deny_wins_and_reports_rule() {
        let a = acl(&["org/*"], &["*/private-*"]);
        assert!(a.is_allowed(Model, "org/public"));
        assert_eq!(
            a.check(Model, "org/private-x"),
            Decision::Denied("*/private-*".into())
        );
        assert_eq!(a.check(Model, "other/x"), Decision::NotAllowed);
    }

    #[test]
    fn case_insensitive() {
        let a = acl(&[], &["meta-llama/*"]);
        assert!(!a.is_allowed(Model, "Meta-Llama/Llama-3.1-8B"));
        assert!(!a.is_allowed(Model, "META-LLAMA/x"));
    }

    #[test]
    fn typed_patterns() {
        let a = acl(&["Qwen/*", "datasets/HuggingFaceFW/*"], &["spaces/*"]);
        assert!(a.is_allowed(Model, "Qwen/Qwen3-0.6B"));
        assert!(a.is_allowed(Dataset, "Qwen/some-data")); // untyped rule: all types
        assert!(a.is_allowed(Dataset, "HuggingFaceFW/fineweb"));
        assert!(!a.is_allowed(Model, "HuggingFaceFW/fineweb"));
        assert!(!a.is_allowed(Space, "Qwen/demo"));
    }

    #[test]
    fn rejects_empty_pattern() {
        assert!(AccessControl::new(&AccessConfig {
            allow: vec![" ".into()],
            deny: vec![]
        })
        .is_err());
    }
}
