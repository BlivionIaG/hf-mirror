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
}
