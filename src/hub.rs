//! Hugging Face Hub URL shapes understood by the mirror.

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, CONTROLS};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RepoType {
    Model,
    Dataset,
    Space,
}

impl RepoType {
    /// Prefix used in `resolve` URLs (`/datasets/org/name/resolve/...`).
    pub fn url_prefix(self) -> &'static str {
        match self {
            RepoType::Model => "",
            RepoType::Dataset => "datasets/",
            RepoType::Space => "spaces/",
        }
    }

    /// Plural name, used in `/api/{models,datasets,spaces}/` and on-disk layout.
    pub fn plural(self) -> &'static str {
        match self {
            RepoType::Model => "models",
            RepoType::Dataset => "datasets",
            RepoType::Space => "spaces",
        }
    }
}

/// `/{prefix}{repo}/resolve/{revision}/{file}`
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ResolvePath {
    pub repo_type: RepoType,
    pub repo: String,
    pub revision: String,
    pub file: String,
}

impl ResolvePath {
    /// Upstream URL for this file at `revision` (normally a resolved commit).
    pub fn upstream_url(&self, upstream: &str, revision: &str) -> String {
        let file = self
            .file
            .split('/')
            .map(|s| utf8_percent_encode(s, SEGMENT).to_string())
            .collect::<Vec<_>>()
            .join("/");
        format!(
            "{upstream}/{}{}/resolve/{}/{file}",
            self.repo_type.url_prefix(),
            self.repo,
            utf8_percent_encode(revision, SEGMENT)
        )
    }
}

/// Characters escaped inside a single URL path segment.
pub const SEGMENT: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'\\')
    .add(b'`')
    .add(b'{')
    .add(b'}');

pub fn parse_resolve(path: &str) -> Option<ResolvePath> {
    let path = path.trim_start_matches('/');
    let (repo_type, rest) = split_repo_type(path);
    let segments: Vec<&str> = rest.split('/').collect();
    // Repo ids have one (legacy) or two segments.
    let idx = segments.iter().position(|s| *s == "resolve")?;
    if !(1..=2).contains(&idx) || segments.len() < idx + 3 {
        return None;
    }
    let repo_segments = &segments[..idx];
    if !repo_segments.iter().all(|s| is_valid_repo_segment(s)) {
        return None;
    }
    let revision = decode(segments[idx + 1])?;
    let file_segments = segments[idx + 2..]
        .iter()
        .map(|s| decode(s))
        .collect::<Option<Vec<_>>>()?;
    if revision.is_empty()
        || revision.contains(['\\', '\0'])
        || revision.chars().any(char::is_control)
        || revision
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
    {
        return None;
    }
    if file_segments
        .iter()
        .any(|s| s.is_empty() || s == "." || s == ".." || s.contains(['/', '\\', '\0']))
    {
        return None;
    }
    Some(ResolvePath {
        repo_type,
        repo: repo_segments.join("/"),
        revision,
        file: file_segments.join("/"),
    })
}

/// What an `/api/...` path refers to, for access control.
#[derive(Debug, PartialEq, Eq)]
pub enum ApiTarget {
    /// Not tied to one repo (`/api/models?search=`, `/api/whoami-v2`, ...).
    Global,
    /// `/api/{models,datasets,spaces}/{org}/{name}[/...]`
    Repo(RepoType, String),
    /// Looks repo-scoped but the repo id is malformed (encoded slashes, `..`, ...). Rejected,
    /// so an odd spelling can never slip past a deny rule.
    Invalid,
}

/// Second path segments that mean "action on a single-segment repo", not "org/name".
const REPO_ACTIONS: &[&str] = &[
    "revision",
    "tree",
    "treesize",
    "paths-info",
    "refs",
    "commits",
    "commit",
    "compare",
    "resolve",
    "preupload",
    "xet-read-token",
    "xet-write-token",
    "lfs-files",
    "discussions",
    "settings",
    "branch",
    "tag",
    "parquet",
    "notebook",
    "scan",
    "jwt",
    "user-access-request",
    "super-squash",
    "duplicate",
];

pub fn api_target(path: &str) -> ApiTarget {
    let Some(rest) = path.strip_prefix("/api/") else {
        return ApiTarget::Global;
    };
    // Any dot segment or backslash (raw or percent-encoded) would let the upstream URL
    // normalize to a different path than the one checked here.
    let unsafe_segment = |seg: &str| match decode(seg) {
        Some(d) => d == "." || d == ".." || d.contains(['\\', '\0']),
        None => true,
    };
    if rest.split('/').any(unsafe_segment) {
        return ApiTarget::Invalid;
    }
    let (repo_type, rest) = if let Some(r) = rest.strip_prefix("models/") {
        (RepoType::Model, r)
    } else if let Some(r) = rest.strip_prefix("datasets/") {
        (RepoType::Dataset, r)
    } else if let Some(r) = rest.strip_prefix("spaces/") {
        (RepoType::Space, r)
    } else {
        return ApiTarget::Global;
    };
    let segs: Vec<&str> = rest.split('/').collect();
    let take = match segs.as_slice() {
        [] | [""] => return ApiTarget::Global,
        [_] => 1,
        // A legacy single-name repo followed by an action looks like `gpt2/revision/main`.
        [_, action, ..] if REPO_ACTIONS.contains(action) => 1,
        _ => 2,
    };
    let repo = &segs[..take];
    if !repo.iter().all(|s| is_valid_repo_segment(s)) {
        return ApiTarget::Invalid;
    }
    ApiTarget::Repo(repo_type, repo.join("/"))
}

fn split_repo_type(path: &str) -> (RepoType, &str) {
    if let Some(rest) = path.strip_prefix("datasets/") {
        (RepoType::Dataset, rest)
    } else if let Some(rest) = path.strip_prefix("spaces/") {
        (RepoType::Space, rest)
    } else {
        (RepoType::Model, path)
    }
}

fn decode(s: &str) -> Option<String> {
    percent_decode_str(s)
        .decode_utf8()
        .ok()
        .map(|c| c.into_owned())
}

/// Same rules as the Hub's own repo id validation; notably `--` and `..` are forbidden,
/// which keeps the `org--name` on-disk encoding unambiguous.
fn is_valid_repo_segment(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && !s.contains("--")
        && !s.contains("..")
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// A repo id as accepted in URLs: `name` or `org/name`, Hub naming rules.
pub fn is_valid_repo_id(repo: &str) -> bool {
    let segs: Vec<&str> = repo.split('/').collect();
    (1..=2).contains(&segs.len()) && segs.iter().all(|s| is_valid_repo_segment(s))
}

/// A 40-char lowercase hex string, i.e. a full git commit id.
pub fn is_commit(rev: &str) -> bool {
    rev.len() == 40 && rev.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_models_datasets_spaces() {
        let p = parse_resolve("/org/name/resolve/main/sub/file.bin").unwrap();
        assert_eq!(p.repo_type, RepoType::Model);
        assert_eq!(
            (p.repo.as_str(), p.revision.as_str(), p.file.as_str()),
            ("org/name", "main", "sub/file.bin")
        );

        let p = parse_resolve("/datasets/org/name/resolve/v1/data.parquet").unwrap();
        assert_eq!(p.repo_type, RepoType::Dataset);
        let p = parse_resolve("/spaces/org/name/resolve/main/app.py").unwrap();
        assert_eq!(p.repo_type, RepoType::Space);
        let p = parse_resolve("/gpt2/resolve/main/config.json").unwrap();
        assert_eq!(p.repo, "gpt2");
    }

    #[test]
    fn decodes_revision_and_file() {
        let p = parse_resolve("/org/name/resolve/refs%2Fpr%2F1/a%20b.bin").unwrap();
        assert_eq!(p.revision, "refs/pr/1");
        assert_eq!(p.file, "a b.bin");
        assert_eq!(
            p.upstream_url("https://hf.co", &p.revision),
            "https://hf.co/org/name/resolve/refs%2Fpr%2F1/a%20b.bin"
        );
    }

    #[test]
    fn rejects_bad_paths() {
        for bad in [
            "/resolve/main/f",
            "/org/name/file.bin",
            "/org/name/resolve/main",
            "/org/name/resolve/main/../x",
            "/org/name/resolve/main/a%2F..%2Fb",
            "/org/../resolve/main/f",
            "/a/b/c/resolve/main/f",
            "/org/name/resolve/..%2F..%2Fx/f",
            "/foo--bar/resolve/main/f",
            "/org/name/resolve/..%5C..%5Cevil/f",
            "/org/name/resolve/main%5C/f",
            "/org/name/resolve/%2E/f",
            "/org/a--b/resolve/main/f",
        ] {
            assert!(parse_resolve(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn api_targets() {
        use ApiTarget::*;
        assert_eq!(
            api_target("/api/models/org/name/revision/main"),
            Repo(RepoType::Model, "org/name".into())
        );
        assert_eq!(
            api_target("/api/datasets/org/name"),
            Repo(RepoType::Dataset, "org/name".into())
        );
        assert_eq!(
            api_target("/api/models/gpt2"),
            Repo(RepoType::Model, "gpt2".into())
        );
        assert_eq!(api_target("/api/models"), Global);
        assert_eq!(api_target("/api/models/"), Global);
        assert_eq!(api_target("/api/whoami-v2"), Global);
        assert_eq!(
            api_target("/api/models/evil%2Fmodel/revision/main"),
            Invalid
        );
        assert_eq!(api_target("/api/models//evil/model"), Invalid);
        assert_eq!(api_target("/api/models/org/../x"), Invalid);
        assert_eq!(
            api_target("/api/models/gpt2/revision/main"),
            Repo(RepoType::Model, "gpt2".into())
        );
        assert_eq!(api_target("/api/models/ok/repo/../../evil/model"), Invalid);
        assert_eq!(
            api_target("/api/models/ok/repo/%2e%2e/%2E%2E/evil/model"),
            Invalid
        );
        assert_eq!(api_target("/api/whoami-v2/../models/evil/model"), Invalid);
        assert_eq!(api_target("/api/models/ok/repo/a%5Cb"), Invalid);
    }

    #[test]
    fn commit_detection() {
        assert!(is_commit("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_commit("main"));
    }
}
