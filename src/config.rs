use serde::Deserialize;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Runtime configuration. Every field has a default, so a config file is optional;
/// CLI flags / environment variables override values from the file.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// Separate address serving only `/metrics` and `/health` (no `Host` check). When set,
    /// `/metrics` is no longer served on `listen`.
    pub metrics_listen: Option<SocketAddr>,
    /// Where blobs and metadata are stored. Can be shared by several nodes (NFS, ZFS dataset...).
    pub cache_dir: PathBuf,
    /// Upstream Hub endpoint.
    pub upstream: String,
    /// Token used for upstream requests when the client does not send its own `Authorization`.
    pub hf_token: Option<String>,
    /// Never contact upstream; serve only what is already cached.
    pub offline: bool,
    /// How long (seconds) a branch/tag -> commit resolution is reused before asking upstream again.
    pub revision_ttl_secs: u64,
    /// Maximum number of concurrent upstream file downloads on this node.
    pub max_concurrent_downloads: usize,
    /// Bearer token protecting the admin API (`/_mirror/*`) and the MCP endpoint (`/mcp`).
    /// Both are disabled while it is unset.
    pub admin_token: Option<String>,
    /// Host names clients may use to reach the mirror (the `Host` header), on top of the ones
    /// always accepted: IP addresses, `localhost`, single-label names and private-use domains
    /// (`.local`, `.lan`, `.home`, `.internal`, `.home.arpa`, `.localdomain`). `*.example.com`
    /// matches subdomains; `*` alone disables the check. This blocks DNS-rebinding attacks,
    /// where a web page in a LAN browser talks to the mirror under the attacker's domain.
    pub allowed_hosts: Vec<String>,
    /// Serve XET-backed files chunk by chunk to `hf_xet` clients (the mirror acts as their XET
    /// CAS and caches deduplicated xorb ranges). Default: `true`; set to `false` so every client
    /// downloads whole files over plain HTTP.
    pub xet: bool,
    /// With `xet`, also answer plain HTTP downloads of XET-backed files (clients without
    /// `hf_xet`: llama.cpp, curl, `hf_transfer`...) from the chunk cache, rebuilding the file
    /// from its xorb ranges, instead of downloading a second, whole copy into `blobs/`.
    /// Default: `false`.
    pub xet_http_from_chunks: bool,
    /// URL clients use to reach the mirror, e.g. `https://hf.example.com` behind a TLS proxy.
    /// Only used to build the XET URLs handed to clients; default: `http://` + the `Host` header.
    pub public_url: Option<String>,
    pub access: AccessConfig,
    /// Upper bound on the size of `blobs/`. Least recently used blobs that no replication
    /// project pins are evicted past it (see `evict.rs`). Unset: no limit.
    pub max_cache_size: Option<crate::projects::ByteSize>,
    /// Delete cached files (blobs and XET ranges) not used for this long, whatever the cache
    /// size (see `evict.rs`). Files pinned by a replication project are kept. Unset: files only
    /// go when `max_cache_size` needs the space.
    pub max_idle: Option<Age>,
    /// Replication projects: repo sets kept in sync and pinned (see `projects.rs`).
    pub projects: Vec<crate::projects::ProjectSpec>,
    /// Where a replication project's pinned files live (see `stores.rs`).
    pub project_storage: ProjectStorage,
}

/// Where replication projects keep their pinned files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ProjectStorage {
    /// In the shared `blobs/` directory, like every other cached file.
    #[default]
    Shared,
    /// In `stores/<project>/`, a directory the mirror creates on the cache's filesystem.
    /// Works on any filesystem (local, NFS, iSCSI); quotas are only the mirror's own.
    Directories,
    /// In `stores/<project>/`, only once it is a separate mount (a ZFS dataset created on the
    /// host by `hf-mirror zfs sync`): the filesystem enforces the quota and can snapshot it.
    /// Until then the project's files stay in the shared cache.
    Datasets,
}

impl ProjectStorage {
    pub fn name(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Directories => "directories",
            Self::Datasets => "datasets",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AccessConfig {
    /// Repo patterns allowed (`org/*`, `*/name`...). Empty = allow everything.
    #[serde(alias = "whitelist")]
    pub allow: Vec<String>,
    /// Repo patterns always denied. Checked before `allow`.
    #[serde(alias = "blacklist")]
    pub deny: Vec<String>,
}

/// A duration written with a unit: `90s`, `30m`, `12h`, `30d`, `2w` (also `1.5d`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Age(pub std::time::Duration);

impl Age {
    pub fn parse(s: &str) -> Result<Self, String> {
        let t = s.trim();
        let split = t
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(t.len());
        let (num, unit) = (t[..split].trim(), t[split..].trim());
        let n: f64 = num.parse().map_err(|_| format!("invalid duration '{s}'"))?;
        let secs: f64 = match unit.to_ascii_lowercase().as_str() {
            "s" | "sec" | "secs" => 1.0,
            "m" | "min" | "mins" => 60.0,
            "h" | "hour" | "hours" => 3600.0,
            "d" | "day" | "days" => 86400.0,
            "w" | "week" | "weeks" => 7.0 * 86400.0,
            "" => return Err(format!("duration '{s}' needs a unit (s, m, h, d or w)")),
            _ => return Err(format!("invalid duration unit in '{s}'")),
        };
        let v = n * secs;
        if !v.is_finite() || v <= 0.0 || v > u32::MAX as f64 * 86400.0 {
            return Err(format!("invalid duration '{s}'"));
        }
        Ok(Self(std::time::Duration::from_secs_f64(v)))
    }
}

impl<'de> Deserialize<'de> for Age {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 8080)),
            metrics_listen: None,
            cache_dir: PathBuf::from("/var/lib/hf-mirror"),
            upstream: "https://huggingface.co".to_string(),
            hf_token: None,
            offline: false,
            revision_ttl_secs: 60,
            max_concurrent_downloads: 8,
            admin_token: None,
            allowed_hosts: Vec::new(),
            xet: true,
            xet_http_from_chunks: false,
            public_url: None,
            access: AccessConfig::default(),
            max_cache_size: None,
            max_idle: None,
            projects: Vec::new(),
            project_storage: ProjectStorage::Shared,
        }
    }
}

impl Config {
    /// Load a TOML config file. A missing file is an error: if you pass a path, you mean it.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read config {}: {e}", path.display()))?;
        Self::parse(&content)
    }

    pub fn parse(content: &str) -> anyhow::Result<Self> {
        let mut config: Config = toml::from_str(content)?;
        config.upstream = config.upstream.trim_end_matches('/').to_string();
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_file_gives_defaults() {
        let c = Config::parse("").unwrap();
        assert_eq!(c.listen.to_string(), "0.0.0.0:8080");
        assert_eq!(c.metrics_listen, None);
        assert_eq!(c.upstream, "https://huggingface.co");
        assert!(!c.offline);
        assert!(c.xet);
        assert!(c.access.allow.is_empty());
    }

    #[test]
    fn max_idle_parses_durations_with_units() {
        let day = std::time::Duration::from_secs(86400);
        assert_eq!(Config::parse("").unwrap().max_idle, None);
        let c = Config::parse("max_idle = \"30d\"\n").unwrap();
        assert_eq!(c.max_idle, Some(Age(30 * day)));
        assert_eq!(Age::parse("2w").unwrap().0, 14 * day);
        assert_eq!(Age::parse(" 12h ").unwrap().0.as_secs(), 12 * 3600);
        assert_eq!(Age::parse("1.5d").unwrap().0.as_secs(), 129_600);
        assert_eq!(Age::parse("90s").unwrap().0.as_secs(), 90);
        for bad in ["30", "", "d", "0d", "-1d", "5y", "abc"] {
            assert!(Age::parse(bad).is_err(), "{bad}");
        }
        assert!(Config::parse("max_idle = \"soon\"\n").is_err());
    }

    #[test]
    fn can_disable_xet_in_toml() {
        let c = Config::parse("xet = false\n").unwrap();
        assert!(!c.xet);
    }

    #[test]
    fn xet_http_from_chunks_is_opt_in() {
        assert!(!Config::parse("").unwrap().xet_http_from_chunks);
        let c = Config::parse("xet_http_from_chunks = true\n").unwrap();
        assert!(c.xet_http_from_chunks);
    }

    #[test]
    fn parses_full_file_and_legacy_names() {
        let c = Config::parse(
            r#"
listen = "127.0.0.1:9000"
metrics_listen = "127.0.0.1:9101"
cache_dir = "/data"
upstream = "https://hf.example.com/"
offline = true
[access]
whitelist = ["org/*"]
deny = ["org/secret"]
"#,
        )
        .unwrap();
        assert_eq!(c.listen.port(), 9000);
        assert_eq!(c.metrics_listen.map(|a| a.port()), Some(9101));
        assert_eq!(c.upstream, "https://hf.example.com");
        assert!(c.offline);
        assert_eq!(c.access.allow, vec!["org/*"]);
        assert_eq!(c.access.deny, vec!["org/secret"]);
    }

    #[test]
    fn parses_projects_and_the_example_file() {
        let c = Config::parse(
            r#"
[[projects]]
name = "llms"
quota = "500GB"
schedule = "01:00-06:00"
[[projects.repos]]
repo = "Qwen/Qwen3-0.6B"
include = ["*.json"]
"#,
        )
        .unwrap();
        assert_eq!(c.projects[0].quota.unwrap().0, 500_000_000_000);
        assert_eq!(c.projects[0].repos[0].revision, "main");
        assert_eq!(c.projects[0].repos[0].repo_type, "model");
        // The commented-out project example in config.example.toml must stay valid.
        let example = include_str!("../config.example.toml");
        let block = &example[example.find("# [[projects]]").unwrap()..];
        let uncommented: String = block
            .lines()
            .map(|l| l.trim_start_matches('#').trim_start())
            .map(|l| format!("{}\n", l.split("  #").next().unwrap_or(l)))
            .collect();
        let c = Config::parse(&uncommented).unwrap();
        assert_eq!(c.projects[0].repos.len(), 2);
    }

    #[test]
    fn parses_project_storage() {
        assert_eq!(
            Config::parse("").unwrap().project_storage,
            ProjectStorage::Shared
        );
        let c = Config::parse("project_storage = \"datasets\"").unwrap();
        assert_eq!(c.project_storage, ProjectStorage::Datasets);
        assert!(Config::parse("project_storage = \"zfs\"").is_err());
    }

    #[test]
    fn rejects_unknown_keys() {
        assert!(Config::parse("passthrough = true").is_err());
    }
}
