use regex::Regex;

use crate::config::AccessConfig;

/// Allow/deny list on repo ids (`org/name`). Deny wins; an empty allow list allows everything.
#[derive(Clone, Default)]
pub struct AccessControl {
    allow: Vec<Regex>,
    deny: Vec<Regex>,
}

impl AccessControl {
    pub fn new(config: &AccessConfig) -> anyhow::Result<Self> {
        Ok(Self {
            allow: compile(&config.allow)?,
            deny: compile(&config.deny)?,
        })
    }

    pub fn is_allowed(&self, repo: &str) -> bool {
        if self.deny.iter().any(|re| re.is_match(repo)) {
            return false;
        }
        self.allow.is_empty() || self.allow.iter().any(|re| re.is_match(repo))
    }
}

fn compile(patterns: &[String]) -> anyhow::Result<Vec<Regex>> {
    patterns
        .iter()
        .map(|p| {
            // Glob: `*` matches anything, everything else is literal; anchored on both ends.
            let body = p
                .split('*')
                .map(regex::escape)
                .collect::<Vec<_>>()
                .join(".*");
            Regex::new(&format!("^{body}$"))
                .map_err(|e| anyhow::anyhow!("invalid access pattern '{p}': {e}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acl(allow: &[&str], deny: &[&str]) -> AccessControl {
        AccessControl::new(&AccessConfig {
            allow: allow.iter().map(|s| s.to_string()).collect(),
            deny: deny.iter().map(|s| s.to_string()).collect(),
        })
        .unwrap()
    }

    #[test]
    fn empty_allows_all() {
        assert!(acl(&[], &[]).is_allowed("any/thing"));
    }

    #[test]
    fn patterns_are_anchored_and_escaped() {
        let a = acl(&["microsoft/*", "org/model.v1"], &[]);
        assert!(a.is_allowed("microsoft/phi-4"));
        assert!(!a.is_allowed("not-microsoft/phi-4"));
        assert!(a.is_allowed("org/model.v1"));
        assert!(!a.is_allowed("org/modelXv1"));
    }

    #[test]
    fn deny_wins() {
        let a = acl(&["org/*"], &["*/private-*"]);
        assert!(a.is_allowed("org/public"));
        assert!(!a.is_allowed("org/private-x"));
        assert!(!a.is_allowed("other/x"));
    }
}
