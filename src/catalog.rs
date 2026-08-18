//! Global cache inventory: scans the on-disk `hf-hub` cache and reports every
//! repo/revision/file the node currently holds. Used by the `/_hf/catalog`
//! endpoint and by clients ("what does the mirror already have?").

use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogFile {
    pub repo: String,
    pub repo_type: String,
    pub revision: String,
    pub file: String,
    pub size: u64,
}

/// Scan `cache_dir` for all cached files across models, datasets, and spaces.
pub fn scan_catalog(cache_dir: &Path) -> Vec<CatalogFile> {
    let mut out = Vec::new();

    let Ok(entries) = std::fs::read_dir(cache_dir) else {
        return out;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };

        let (repo_type, prefix) = if let Some(rest) = name.strip_prefix("models--") {
            ("model", rest)
        } else if let Some(rest) = name.strip_prefix("datasets--") {
            ("dataset", rest)
        } else if let Some(rest) = name.strip_prefix("spaces--") {
            ("space", rest)
        } else {
            continue;
        };

        let repo = prefix.replace("--", "/");
        collect_repo(&path, &repo, repo_type, &mut out);
    }

    out.sort_by(|a, b| {
        (
            a.repo_type.as_str(),
            a.repo.as_str(),
            a.revision.as_str(),
            a.file.as_str(),
        )
            .cmp(&(
                b.repo_type.as_str(),
                b.repo.as_str(),
                b.revision.as_str(),
                b.file.as_str(),
            ))
    });
    out
}

fn collect_repo(repo_dir: &Path, repo: &str, repo_type: &str, out: &mut Vec<CatalogFile>) {
    let refs_dir = repo_dir.join("refs");
    let snapshots_dir = repo_dir.join("snapshots");

    // Map each named ref (e.g. "main") to its commit snapshot directory.
    let Ok(refs) = std::fs::read_dir(&refs_dir) else {
        return;
    };

    for r in refs.flatten() {
        let revision = match r.file_name().into_string() {
            Ok(name) => name,
            Err(_) => continue,
        };
        let commit = std::fs::read_to_string(r.path())
            .map(|c| c.trim().to_string())
            .unwrap_or_default();
        if commit.is_empty() {
            continue;
        }
        let snapshot = snapshots_dir.join(&commit);
        if snapshot.is_dir() {
            collect_files(&snapshot, &snapshot, repo, repo_type, &revision, out);
        }
    }
}

fn collect_files(
    root: &Path,
    dir: &Path,
    repo: &str,
    repo_type: &str,
    revision: &str,
    out: &mut Vec<CatalogFile>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(root, &path, repo, repo_type, revision, out);
            continue;
        }
        if path.is_file() {
            let Ok(relative) = path.strip_prefix(root) else {
                continue;
            };
            let file = relative
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            out.push(CatalogFile {
                repo: repo.to_string(),
                repo_type: repo_type.to_string(),
                revision: revision.to_string(),
                file,
                size,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seed(cache: &Path, folder: &str, file: &str, data: &[u8]) {
        let repo_dir = cache.join(folder);
        let snap = repo_dir.join("snapshots").join("main");
        std::fs::create_dir_all(&snap).unwrap();
        std::fs::write(snap.join(file), data).unwrap();
        let refs = repo_dir.join("refs");
        std::fs::create_dir_all(&refs).unwrap();
        std::fs::write(refs.join("main"), "main").unwrap();
    }

    #[test]
    fn scans_models_datasets_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path();
        seed(cache, "models--org--model", "config.json", b"abc");
        seed(cache, "datasets--org--set", "data.csv", b"12345");
        seed(cache, "spaces--org--app", "app.py", b"print()");

        let catalog = scan_catalog(cache);
        assert_eq!(catalog.len(), 3);

        let model = catalog.iter().find(|c| c.repo_type == "model").unwrap();
        assert_eq!(model.repo, "org/model");
        assert_eq!(model.revision, "main");
        assert_eq!(model.file, "config.json");
        assert_eq!(model.size, 3);

        let dataset = catalog.iter().find(|c| c.repo_type == "dataset").unwrap();
        assert_eq!(dataset.repo, "org/set");
        assert_eq!(dataset.size, 5);
    }

    #[test]
    fn empty_cache_yields_empty_catalog() {
        let dir = tempfile::tempdir().unwrap();
        assert!(scan_catalog(dir.path()).is_empty());
    }
}
