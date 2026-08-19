use regex::Regex;
use tracing::warn;

pub fn compile_patterns(patterns: &[String]) -> Result<Vec<Regex>, String> {
    let mut regexes = Vec::new();
    for p in patterns {
        let regex_str = glob_pattern_to_regex(p);
        match Regex::new(&regex_str) {
            Ok(re) => regexes.push(re),
            Err(e) => return Err(format!("Invalid access pattern '{}': {}", p, e)),
        }
    }
    Ok(regexes)
}

fn glob_pattern_to_regex(pattern: &str) -> String {
    let mut regex = String::from("^");
    for part in pattern.split('*') {
        if !part.is_empty() {
            regex.push_str(&regex::escape(part));
        }
        regex.push_str(".*");
    }
    if !pattern.ends_with('*') {
        regex.truncate(regex.len() - 2);
    }
    regex.push('$');
    regex
}

#[derive(Clone)]
pub struct AccessControl {
    pub whitelist: Vec<Regex>,
    pub blacklist: Vec<Regex>,
}

impl AccessControl {
    pub fn is_allowed(&self, repo: &str) -> bool {
        if !self.blacklist.is_empty() {
            for pattern in &self.blacklist {
                if pattern.is_match(repo) {
                    warn!(
                        "Repo {} matches blacklist pattern {}",
                        repo,
                        pattern.as_str()
                    );
                    return false;
                }
            }
        }

        if !self.whitelist.is_empty() {
            for pattern in &self.whitelist {
                if pattern.is_match(repo) {
                    return true;
                }
            }
            warn!("Repo {} does not match any whitelist pattern", repo);
            return false;
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_patterns_are_anchored_and_escaped() {
        let regexes =
            compile_patterns(&["org/model.v1".to_string(), "microsoft/*".to_string()]).unwrap();

        assert!(regexes[0].is_match("org/model.v1"));
        assert!(!regexes[0].is_match("org/modelXv1"));
        assert!(!regexes[0].is_match("prefix/org/model.v1"));

        assert!(regexes[1].is_match("microsoft/phi-4"));
        assert!(!regexes[1].is_match("not-microsoft/phi-4"));
    }

    fn access(whitelist: &[&str], blacklist: &[&str]) -> AccessControl {
        let to_vec = |patterns: &[&str]| patterns.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        AccessControl {
            whitelist: compile_patterns(&to_vec(whitelist)).unwrap(),
            blacklist: compile_patterns(&to_vec(blacklist)).unwrap(),
        }
    }

    #[test]
    fn empty_lists_allow_everything() {
        let ac = access(&[], &[]);
        assert!(ac.is_allowed("any-org/any-model"));
        assert!(ac.is_allowed("gpt2"));
    }

    #[test]
    fn whitelist_blocks_non_matching_repos() {
        let ac = access(&["microsoft/*", "gpt2"], &[]);
        assert!(ac.is_allowed("microsoft/phi-4"));
        assert!(ac.is_allowed("gpt2"));
        assert!(!ac.is_allowed("meta-llama/Llama-2-7b"));
        assert!(!ac.is_allowed("not-microsoft/phi-4"));
    }

    #[test]
    fn blacklist_blocks_matching_repos() {
        let ac = access(&[], &["banned-org/*", "*/private-*"]);
        assert!(!ac.is_allowed("banned-org/anything"));
        assert!(!ac.is_allowed("some-org/private-model"));
        assert!(ac.is_allowed("good-org/public-model"));
    }

    #[test]
    fn blacklist_takes_precedence_over_whitelist() {
        // A repo matching both lists must be denied (fail-closed).
        let ac = access(&["microsoft/*"], &["microsoft/secret-*"]);
        assert!(ac.is_allowed("microsoft/phi-4"));
        assert!(!ac.is_allowed("microsoft/secret-model"));
    }
}
