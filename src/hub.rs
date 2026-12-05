//! Hugging Face Hub URL shapes understood by the mirror.

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, CONTROLS};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum RepoType {
    Model,
    Dataset,
    Space,
    /// Compiled kernels for the `kernels` library (`get_kernel("org/name")`).
    Kernel,
}

impl RepoType {
    /// Prefix used in `resolve` URLs (`/datasets/org/name/resolve/...`).
    pub fn url_prefix(self) -> &'static str {
        match self {
            RepoType::Model => "",
            RepoType::Dataset => "datasets/",
            RepoType::Space => "spaces/",
            RepoType::Kernel => "kernels/",
        }
    }

    /// Plural name, used in `/api/{models,datasets,spaces,kernels}/` and on-disk layout.
    pub fn plural(self) -> &'static str {
        match self {
            RepoType::Model => "models",
            RepoType::Dataset => "datasets",
            RepoType::Space => "spaces",
            RepoType::Kernel => "kernels",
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
    // `Datasets/x/resolve/...` would be a model repo here but might be a dataset upstream.
    let first = path.split('/').next().unwrap_or_default();
    if is_type_prefix(first) && !["datasets", "spaces", "kernels"].contains(&first) {
        return None;
    }
    let (repo_type, rest) = split_repo_type(path);
    let segments: Vec<&str> = rest.split('/').collect();
    // Repo ids have one (legacy) or two segments.
    let idx = segments.iter().position(|s| *s == "resolve")?;
    if !(1..=2).contains(&idx) || segments.len() < idx + 3 {
        return None;
    }
    // `org/resolve/resolve/...`: legacy repo `org` at revision `resolve`, or repo
    // `org/resolve`? The Hub may read it differently than we would, so refuse it.
    if idx == 1 && segments[2] == "resolve" {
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
    /// `/api/{models,datasets,spaces,kernels}/{org}/{name}[/...]`. Usually one repo id; two when the
    /// path can be read both ways (`gpt2/tree/main`: legacy `gpt2`, or `gpt2/tree`).
    Repo(RepoType, Vec<String>),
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
    let all: Vec<&str> = rest.split('/').collect();
    if all.iter().any(|s| unsafe_segment(s)) {
        return ApiTarget::Invalid;
    }
    // Empty segments (`/api//models/x`) are merged by many servers and proxies; refuse them
    // rather than guess. A single trailing slash is fine.
    if all[..all.len() - 1].iter().any(|s| s.is_empty()) {
        return ApiTarget::Invalid;
    }
    // The type segment must be spelled exactly: `MODELS`, `models%2F...` or `%6Dodels` could
    // be routed upstream as `models` while looking global here.
    let (kind, rest) = rest.split_once('/').unwrap_or((rest, ""));
    let repo_type = match kind {
        "models" => RepoType::Model,
        "datasets" => RepoType::Dataset,
        "spaces" => RepoType::Space,
        "kernels" => RepoType::Kernel,
        other => {
            let decoded = decode(other).unwrap_or_default();
            if is_type_prefix(&decoded) || decoded.contains('/') {
                return ApiTarget::Invalid;
            }
            return ApiTarget::Global;
        }
    };
    let segs: Vec<&str> = rest.split('/').collect();
    let valid = |ids: &[&str]| ids.iter().all(|s| is_valid_repo_segment(s));
    let repos = match segs.as_slice() {
        [] | [""] => return ApiTarget::Global,
        [one] | [one, ""] => {
            if !valid(&[one]) {
                return ApiTarget::Invalid;
            }
            vec![one.to_string()]
        }
        // A legacy single-name repo followed by an action looks like `gpt2/revision/main`,
        // but `org/tree` is also a valid repo name: check both readings.
        [a, action, ..] if REPO_ACTIONS.iter().any(|x| x.eq_ignore_ascii_case(action)) => {
            if !valid(&[a]) {
                return ApiTarget::Invalid;
            }
            let mut repos = vec![a.to_string()];
            if valid(&[a, action]) {
                repos.push(format!("{a}/{action}"));
            }
            repos
        }
        [a, b, ..] => {
            if !valid(&[a, b]) {
                return ApiTarget::Invalid;
            }
            vec![format!("{a}/{b}")]
        }
    };
    ApiTarget::Repo(repo_type, repos)
}

/// `/api/{type}s/{repo}/xet-{read,write}-token/{revision}`: the route `huggingface_hub` uses to
/// get a token for the XET CAS. Returns (type, repo, raw revision segment(s), is_write).
/// `None` if the path is something else, or malformed (the caller then treats it as any other
/// `/api` path, which `api_target` validates).
pub fn parse_xet_token_path(path: &str) -> Option<(RepoType, String, String, bool)> {
    let ApiTarget::Repo(repo_type, repos) = api_target(path) else {
        return None;
    };
    let rest = path.strip_prefix("/api/")?.split_once('/')?.1;
    for repo in repos {
        let Some(after) = rest.strip_prefix(repo.as_str()) else {
            continue;
        };
        let (write, rev) = if let Some(rev) = after.strip_prefix("/xet-read-token/") {
            (false, rev)
        } else if let Some(rev) = after.strip_prefix("/xet-write-token/") {
            (true, rev)
        } else if after == "/xet-write-token" {
            (true, "")
        } else {
            continue;
        };
        // Branch names may contain encoded slashes (`refs%2Fpr%2F1`), never raw ones.
        let rev_ok = !rev.contains('/')
            && decode(rev).is_some_and(|d| !d.is_empty() && d != "." && d != "..");
        if write || rev_ok {
            return Some((repo_type, repo, rev.to_string(), write));
        }
    }
    None
}

fn is_type_prefix(s: &str) -> bool {
    ["models", "datasets", "spaces", "kernels"]
        .iter()
        .any(|t| t.eq_ignore_ascii_case(s))
}

/// A file path inside a repo, as listed by the Hub: relative, no empty / `.` / `..` segments,
/// no backslashes or control characters. Anything else could make the upstream URL normalize
/// to a different endpoint.
pub fn is_safe_file_path(path: &str) -> bool {
    !path.is_empty()
        && !path.chars().any(|c| c == '\\' || c.is_control())
        && path
            .split('/')
            .all(|s| !s.is_empty() && s != "." && s != "..")
}

fn split_repo_type(path: &str) -> (RepoType, &str) {
    if let Some(rest) = path.strip_prefix("datasets/") {
        (RepoType::Dataset, rest)
    } else if let Some(rest) = path.strip_prefix("spaces/") {
        (RepoType::Space, rest)
    } else if let Some(rest) = path.strip_prefix("kernels/") {
        (RepoType::Kernel, rest)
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
    fn xet_token_paths() {
        assert_eq!(
            parse_xet_token_path("/api/models/org/name/xet-read-token/main"),
            Some((RepoType::Model, "org/name".into(), "main".into(), false))
        );
        assert_eq!(
            parse_xet_token_path("/api/datasets/gpt2/xet-read-token/refs%2Fpr%2F1"),
            Some((
                RepoType::Dataset,
                "gpt2".into(),
                "refs%2Fpr%2F1".into(),
                false
            ))
        );
        assert_eq!(
            parse_xet_token_path("/api/models/org/name/xet-write-token/main").map(|t| t.3),
            Some(true)
        );
        for bad in [
            "/api/models/org/name/xet-read-token/",
            "/api/models/org/name/xet-read-token/a/b",
            "/api/models/org/name/xet-read-token/..",
            "/api/models/org/../xet-read-token/main",
            "/api/models/org/name/tree/main",
        ] {
            assert_eq!(parse_xet_token_path(bad), None, "{bad}");
        }
    }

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
        let p = parse_resolve("/kernels/org/name/resolve/v1/build/torch-cpu/_ops.so").unwrap();
        assert_eq!(p.repo_type, RepoType::Kernel);
        assert_eq!(
            (p.repo.as_str(), p.file.as_str()),
            ("org/name", "build/torch-cpu/_ops.so")
        );
        assert_eq!(
            p.upstream_url("https://hf.co", "v1"),
            "https://hf.co/kernels/org/name/resolve/v1/build/torch-cpu/_ops.so"
        );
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
            Repo(RepoType::Model, vec!["org/name".into()])
        );
        assert_eq!(
            api_target("/api/datasets/org/name"),
            Repo(RepoType::Dataset, vec!["org/name".into()])
        );
        assert_eq!(
            api_target("/api/models/gpt2"),
            Repo(RepoType::Model, vec!["gpt2".into()])
        );
        assert_eq!(
            api_target("/api/kernels/org/name/tree/main/build"),
            Repo(RepoType::Kernel, vec!["org/name".into()])
        );
        assert_eq!(api_target("/api/kernels"), Global);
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
            Repo(RepoType::Model, vec!["gpt2".into(), "gpt2/revision".into()])
        );
        assert_eq!(api_target("/api/models/ok/repo/../../evil/model"), Invalid);
        assert_eq!(
            api_target("/api/models/ok/repo/%2e%2e/%2E%2E/evil/model"),
            Invalid
        );
        assert_eq!(api_target("/api/whoami-v2/../models/evil/model"), Invalid);
        assert_eq!(api_target("/api/models/ok/repo/a%5Cb"), Invalid);
        // A lone repo id is validated too: upstream may decode `%65vil` or `org%2Fname`.
        for bad in [
            "/api/models/%65vil",
            "/api/kernels/org%2Fname",
            "/api/datasets/org%2Fname/",
        ] {
            assert_eq!(api_target(bad), Invalid, "{bad}");
        }
    }

    #[test]
    fn api_targets_cannot_hide_the_repo() {
        use ApiTarget::*;
        // Spellings a server or proxy could normalize to /api/models/evil/model.
        for bad in [
            "/api//models/evil/model",
            "/api/MODELS/evil/model",
            "/api/Datasets/evil/data",
            "/api/Kernels/evil/kern",
            "/api/models%2Fevil%2Fmodel",
            "/api/%6Dodels/evil/model",
            "/api/models/evil//model",
        ] {
            assert_eq!(api_target(bad), Invalid, "{bad}");
        }
        // Repo named like an action: both readings are checked.
        assert_eq!(
            api_target("/api/models/evil/tree/main"),
            Repo(RepoType::Model, vec!["evil".into(), "evil/tree".into()])
        );
        assert_eq!(
            api_target("/api/models/evil/TREE"),
            Repo(RepoType::Model, vec!["evil".into(), "evil/TREE".into()])
        );
        assert_eq!(
            api_target("/api/models/org/name/"),
            Repo(RepoType::Model, vec!["org/name".into()])
        );
        assert_eq!(api_target("/api/whoami-v2"), Global);
        assert_eq!(api_target("/api/models?search=x"), Global);
    }

    #[test]
    fn ambiguous_resolve_paths_are_refused() {
        assert!(parse_resolve("/evil/resolve/resolve/main/f").is_none());
        assert!(parse_resolve("/Datasets/name/resolve/main/f").is_none());
        assert!(parse_resolve("/SPACES/name/resolve/main/f").is_none());
        assert!(parse_resolve("/Kernels/name/resolve/main/f").is_none());
        assert!(parse_resolve("/org/resolve-x/resolve/main/f").is_some());
    }

    #[test]
    fn safe_file_paths() {
        assert!(is_safe_file_path("a/b.bin"));
        for bad in [
            "",
            "../x",
            "a/../../api/whoami-v2",
            "a//b",
            "/abs",
            "a\\b",
            "./a",
        ] {
            assert!(!is_safe_file_path(bad), "{bad}");
        }
    }

    #[test]
    fn commit_detection() {
        assert!(is_commit("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_commit("main"));
    }
}
