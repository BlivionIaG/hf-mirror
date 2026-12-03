//! `hf-mirror zfs`: the host-side half of `project_storage = "datasets"`.
//!
//! The mirror itself never touches ZFS: it runs unprivileged (uid 10001, read-only root
//! filesystem, no capabilities, no `/dev/zfs`) and only *uses* `cache_dir/stores/<project>/`
//! once it is a separate mount (see `stores.rs`). This command runs on the machine that owns
//! the pool, as root, from a systemd timer:
//!
//! - `zfs init`, once, before the mirror runs: creates `<dataset>/stores`, a root-owned
//!   dataset mounted at `cache_dir/stores`, so the mirror can't create or swap anything there.
//! - `zfs sync`, every few minutes: one child dataset per replication project, with the
//!   project's quota as `refquota` and properties for big model files, owned by the mirror's
//!   uid; a snapshot after each finished sync, keeping the last few; datasets of deleted
//!   projects are reported, never destroyed.
//!
//! Why root and not `zfs allow` delegation: on Linux a delegated non-root user can create a
//! dataset but not mount it ("filesystem successfully created, but it may only be mounted by
//! root"), and the mirror needs it mounted. Snapshots alone can be delegated (see docs/zfs.md).
//!
//! Everything read from the cache directory (written by the mirror, so untrusted here) goes
//! through `openat` with `O_NOFOLLOW`, project names are validated like the mirror does, and
//! `zfs` is run directly with an argument list, never through a shell.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context};

use crate::config::Config;
use crate::projects::{valid_name, ProjectSpec};

#[derive(clap::Args, Debug)]
pub struct ZfsArgs {
    #[command(subcommand)]
    pub action: ZfsAction,
}

#[derive(clap::Subcommand, Debug)]
pub enum ZfsAction {
    /// One-time setup, before the mirror first runs with `project_storage = "datasets"`:
    /// create `<dataset>/stores`, owned by root, mounted at `<cache>/stores`.
    Init(Common),
    /// Create or update one dataset per replication project (quota, properties, owner) and
    /// snapshot it after each sync. Idempotent: run it from a timer.
    Sync(SyncArgs),
}

#[derive(clap::Args, Debug)]
pub struct Common {
    /// The ZFS dataset holding the mirror's cache directory, e.g. `tank/hf-mirror`.
    #[arg(long, env = "HF_MIRROR_ZFS_DATASET")]
    pub dataset: String,
    /// Print the changes instead of making them.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(clap::Args, Debug)]
pub struct SyncArgs {
    #[command(flatten)]
    pub common: Common,
    /// Owner of the project datasets: the uid the mirror runs as (on the host: with userns
    /// remapping or rootless Docker, the mapped uid).
    #[arg(long, default_value_t = 10001)]
    pub uid: u32,
    #[arg(long, default_value_t = 10001)]
    pub gid: u32,
    /// Snapshots kept per project (`@hf-mirror-sync-…`, one after each finished sync).
    /// 0 disables snapshots.
    #[arg(long, default_value_t = 7)]
    pub keep_snapshots: usize,
    /// Extra or overriding property for new project datasets, e.g. `-o compression=lz4`.
    #[arg(short = 'o', long = "property", value_name = "PROP=VALUE")]
    pub properties: Vec<String>,
}

/// Properties of new project datasets. Model weights are large, written once and read
/// sequentially, and barely compress.
const PROJECT_PROPERTIES: &[(&str, &str)] = &[
    ("recordsize", "1M"),
    ("compression", "off"),
    ("atime", "off"),
    ("xattr", "sa"),
    ("setuid", "off"),
    ("exec", "off"),
    ("devices", "off"),
];

/// Snapshot names this command owns (and prunes): `<dataset>@hf-mirror-sync-YYYYMMDD-HHMMSS`.
const SNAPSHOT_PREFIX: &str = "hf-mirror-sync-";

/// `refquota` for a project quota: a little headroom over what the mirror plans, for ZFS
/// metadata and, with compression off, the padding of each file's last record (up to
/// `recordsize`). The mirror's own quota check still uses the exact value.
pub fn refquota_for(quota: u64) -> u64 {
    quota.saturating_add(quota / 50).saturating_add(1 << 30)
}

pub fn run(args: &ZfsArgs, config: &Config) -> anyhow::Result<()> {
    match &args.action {
        ZfsAction::Init(common) => init(common),
        ZfsAction::Sync(sync_args) => sync(sync_args, config),
    }
}

/// Dataset names come from the command line: refuse anything `zfs` could read as an option
/// or as a snapshot/bookmark.
fn check_dataset_name(name: &str) -> anyhow::Result<()> {
    let ok = !name.is_empty()
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && !name.ends_with('/')
        && !name.contains("//")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':' | b'/'));
    if !ok {
        bail!("invalid dataset name {name:?}");
    }
    Ok(())
}

struct Zfs {
    dry_run: bool,
}

impl Zfs {
    /// Run a read-only `zfs` command (also in dry-run mode) and return its stdout.
    fn query(&self, args: &[&str]) -> anyhow::Result<String> {
        let out = Command::new("zfs")
            .args(args)
            .output()
            .context("cannot run `zfs` (is ZFS installed, and is this the host?)")?;
        if !out.status.success() {
            bail!(
                "zfs {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// Run a `zfs` command that changes something; only printed in dry-run mode.
    fn change(&self, args: &[&str]) -> anyhow::Result<()> {
        println!(
            "{}zfs {}",
            if self.dry_run { "would run: " } else { "" },
            args.join(" ")
        );
        if self.dry_run {
            return Ok(());
        }
        self.query(args).map(|_| ())
    }

    fn exists(&self, dataset: &str) -> bool {
        self.query(&["list", "-H", "-o", "name", dataset]).is_ok()
    }

    /// Parsable values of `props` (`-p`: sizes in bytes, `0`/`none` when unset).
    fn get(&self, dataset: &str, props: &[&str]) -> anyhow::Result<BTreeMap<String, String>> {
        let out = self.query(&[
            "get",
            "-H",
            "-p",
            "-o",
            "property,value",
            &props.join(","),
            dataset,
        ])?;
        Ok(out
            .lines()
            .filter_map(|l| l.split_once('\t'))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect())
    }

    /// Mountpoint of a mounted dataset, or an error saying why it isn't usable.
    fn mounted_at(&self, dataset: &str) -> anyhow::Result<PathBuf> {
        let p = self.get(dataset, &["mounted", "mountpoint"])?;
        if p.get("mounted").map(String::as_str) != Some("yes") {
            bail!("{dataset} is not mounted");
        }
        let mp = PathBuf::from(p.get("mountpoint").cloned().unwrap_or_default());
        if !mp.is_absolute() {
            bail!("{dataset} has no usable mountpoint ({})", mp.display());
        }
        Ok(mp)
    }
}

fn init(common: &Common) -> anyhow::Result<()> {
    check_dataset_name(&common.dataset)?;
    let zfs = Zfs {
        dry_run: common.dry_run,
    };
    let cache = zfs.mounted_at(&common.dataset)?;
    let stores_ds = format!("{}/stores", common.dataset);
    let stores_dir = cache.join(crate::stores::DIR);
    if zfs.exists(&stores_ds) {
        let mp = zfs.mounted_at(&stores_ds)?;
        if mp != stores_dir {
            bail!(
                "{stores_ds} is mounted at {}, but the mirror looks in {}",
                mp.display(),
                stores_dir.display()
            );
        }
        check_stores_dir(&stores_dir)?;
        println!("{stores_ds} already set up at {}", stores_dir.display());
        return Ok(());
    }
    // Mounting follows symlinks, and the cache directory belongs to the mirror's uid: refuse
    // anything but an absent or empty directory. Run this before the mirror first starts.
    match std::fs::symlink_metadata(&stores_dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => bail!("cannot inspect {}: {e}", stores_dir.display()),
        Ok(m) if !m.is_dir() => bail!(
            "{} exists and is not a directory: remove it first",
            stores_dir.display()
        ),
        Ok(_) => {
            if std::fs::read_dir(&stores_dir)?.next().is_some() {
                bail!(
                    "{} is not empty (left over from project_storage = \"directories\"?). \
                     Stop the mirror, move it away, and run this again",
                    stores_dir.display()
                );
            }
        }
    }
    zfs.change(&[
        "create",
        "-o",
        "setuid=off",
        "-o",
        "exec=off",
        "-o",
        "devices=off",
        &stores_ds,
    ])?;
    if !zfs.dry_run {
        let mp = zfs.mounted_at(&stores_ds)?;
        if mp != stores_dir {
            bail!(
                "{stores_ds} got mounted at {} instead of {}",
                mp.display(),
                stores_dir.display()
            );
        }
        std::os::unix::fs::lchown(&stores_dir, Some(0), Some(0))?;
        set_mode(&stores_dir, 0o755)?;
        check_stores_dir(&stores_dir)?;
    }
    println!(
        "ready: set project_storage = \"datasets\" (HF_MIRROR_PROJECT_STORAGE=datasets), then \
         run `hf-mirror zfs sync --dataset {}` from a timer",
        common.dataset
    );
    Ok(())
}

/// `stores/` must be a real directory only root can write to: dataset mountpoints are created
/// in it, and mounting follows symlinks.
fn check_stores_dir(dir: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(dir)
        .with_context(|| format!("cannot inspect {}", dir.display()))?;
    if !m.is_dir() {
        bail!("{} is not a directory", dir.display());
    }
    if m.uid() != 0 || m.mode() & 0o022 != 0 {
        bail!(
            "{} must be owned by root and writable only by it (chown root:root, chmod 755): \
             the mirror must not be able to create entries there",
            dir.display()
        );
    }
    Ok(())
}

fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

struct ProjectInfo {
    quota: Option<u64>,
    /// `finished_at` of the last run, if it finished with files (done or partial).
    finished_at: Option<u64>,
}

fn sync(args: &SyncArgs, config: &Config) -> anyhow::Result<()> {
    let common = &args.common;
    check_dataset_name(&common.dataset)?;
    let mut extra = Vec::new();
    for p in &args.properties {
        let Some((k, v)) = p.split_once('=') else {
            bail!("-o expects PROP=VALUE, got {p:?}");
        };
        if k.is_empty() || k.starts_with('-') || v.is_empty() {
            bail!("invalid property {p:?}");
        }
        extra.push((k.to_string(), v.to_string()));
    }
    let zfs = Zfs {
        dry_run: common.dry_run,
    };
    let cache = zfs.mounted_at(&common.dataset)?;
    let stores_ds = format!("{}/stores", common.dataset);
    let stores_dir = cache.join(crate::stores::DIR);
    if !zfs.exists(&stores_ds) {
        bail!(
            "{stores_ds} does not exist: run `hf-mirror zfs init --dataset {}` first",
            common.dataset
        );
    }
    let mp = zfs.mounted_at(&stores_ds)?;
    if mp != stores_dir {
        bail!(
            "{stores_ds} is mounted at {}, but the mirror looks in {}",
            mp.display(),
            stores_dir.display()
        );
    }
    check_stores_dir(&stores_dir)?;

    let projects = read_projects(&cache, config);
    let existing: BTreeSet<String> = zfs
        .query(&[
            "list",
            "-H",
            "-o",
            "name",
            "-t",
            "filesystem",
            "-d",
            "1",
            &stores_ds,
        ])?
        .lines()
        .filter_map(|l| l.strip_prefix(&format!("{stores_ds}/")))
        .map(str::to_string)
        .collect();

    let mut failures = 0;
    for (name, info) in &projects {
        if let Err(e) = sync_project(
            &zfs,
            args,
            &extra,
            &stores_ds,
            &stores_dir,
            name,
            info,
            &existing,
        ) {
            eprintln!("project '{name}': {e:#}");
            failures += 1;
        }
    }
    for orphan in existing.iter().filter(|n| !projects.contains_key(*n)) {
        println!(
            "{stores_ds}/{orphan}: no project '{orphan}' any more. The mirror moves its files \
             back to the shared cache; once {} is empty, remove it with \
             `zfs destroy -r {stores_ds}/{orphan}`",
            stores_dir.join(orphan).join("blobs").display()
        );
    }
    if failures > 0 {
        bail!("{failures} project(s) could not be set up");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn sync_project(
    zfs: &Zfs,
    args: &SyncArgs,
    extra: &[(String, String)],
    stores_ds: &str,
    stores_dir: &Path,
    name: &str,
    info: &ProjectInfo,
    existing: &BTreeSet<String>,
) -> anyhow::Result<()> {
    let ds = format!("{stores_ds}/{name}");
    check_dataset_name(&ds)?;
    let dir = stores_dir.join(name);
    let refquota = info
        .quota
        .map_or("none".to_string(), |q| refquota_for(q).to_string());

    if !existing.contains(name) {
        // `stores/` is root-owned, so only root could have put something here.
        if let Ok(m) = std::fs::symlink_metadata(&dir) {
            if !m.is_dir() || std::fs::read_dir(&dir)?.next().is_some() {
                bail!("{} exists and is not an empty directory", dir.display());
            }
        }
        let mut props: BTreeMap<String, String> = PROJECT_PROPERTIES
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        props.insert("refquota".into(), refquota.clone());
        for (k, v) in extra {
            props.insert(k.clone(), v.clone());
        }
        let opts: Vec<String> = props.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let mut cmd: Vec<&str> = vec!["create"];
        for o in &opts {
            cmd.extend(["-o", o.as_str()]);
        }
        cmd.push(&ds);
        zfs.change(&cmd)?;
        if zfs.dry_run {
            return Ok(());
        }
    } else {
        let current = zfs.get(&ds, &["refquota"])?;
        let want = if refquota == "none" {
            "0"
        } else {
            refquota.as_str()
        };
        if current.get("refquota").map(String::as_str) != Some(want) {
            zfs.change(&["set", &format!("refquota={refquota}"), &ds])?;
        }
    }
    if zfs.dry_run {
        return Ok(());
    }

    // Hand the dataset's root to the mirror. Its parent is root-owned, so the path can't be
    // swapped for a symlink; check anyway.
    let mp = zfs.mounted_at(&ds)?;
    if mp != dir {
        bail!(
            "{ds} is mounted at {}, expected {}",
            mp.display(),
            dir.display()
        );
    }
    let m = std::fs::symlink_metadata(&dir)?;
    if !m.is_dir() {
        bail!("{} is not a directory", dir.display());
    }
    {
        use std::os::unix::fs::MetadataExt;
        if m.uid() != args.uid || m.gid() != args.gid {
            std::os::unix::fs::lchown(&dir, Some(args.uid), Some(args.gid))?;
            set_mode(&dir, 0o750)?;
            println!(
                "{}: handed to the mirror's user (--uid/--gid)",
                dir.display()
            );
        }
    }

    if args.keep_snapshots > 0 {
        snapshot(zfs, &ds, info.finished_at, args.keep_snapshots)?;
    }
    Ok(())
}

/// Snapshot after a sync that finished since the newest of our snapshots; prune to `keep`.
fn snapshot(zfs: &Zfs, ds: &str, finished_at: Option<u64>, keep: usize) -> anyhow::Result<()> {
    let mut ours: Vec<(String, u64)> = zfs
        .query(&[
            "list",
            "-H",
            "-p",
            "-t",
            "snapshot",
            "-o",
            "name,creation",
            "-s",
            "creation",
            "-d",
            "1",
            ds,
        ])?
        .lines()
        .filter_map(|l| {
            let (name, created) = l.split_once('\t')?;
            let snap = name.split_once('@')?.1;
            snap.starts_with(SNAPSHOT_PREFIX)
                .then(|| (name.to_string(), created.trim().parse().unwrap_or(0)))
        })
        .collect();
    if let Some(finished) = finished_at {
        let newest = ours.last().map_or(0, |(_, c)| *c);
        if finished > newest {
            let name = format!("{ds}@{SNAPSHOT_PREFIX}{}", utc_stamp(finished));
            if !ours.iter().any(|(n, _)| *n == name) {
                zfs.change(&["snapshot", &name])?;
                ours.push((name, finished));
            }
        }
    }
    let excess = ours.len().saturating_sub(keep);
    for (name, _) in ours.iter().take(excess) {
        zfs.change(&["destroy", name])?;
    }
    Ok(())
}

/// `YYYYMMDD-HHMMSS` in UTC.
fn utc_stamp(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}{m:02}{d:02}-{:02}{:02}{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Projects from the config file and from `<cache>/projects/*/project.json` (API-managed),
/// with what `sync` needs from their state.
fn read_projects(cache: &Path, config: &Config) -> BTreeMap<String, ProjectInfo> {
    let mut out = BTreeMap::new();
    let mut specs: Vec<ProjectSpec> = config.projects.clone();
    let configured: BTreeSet<String> = specs.iter().map(|p| p.name.to_lowercase()).collect();
    let names: Vec<String> = std::fs::read_dir(cache.join("projects"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| valid_name(n) && !configured.contains(&n.to_lowercase()))
        .collect();
    for name in names {
        let Ok(data) = read_beneath(cache, &["projects", &name, "project.json"]) else {
            continue;
        };
        match serde_json::from_slice::<ProjectSpec>(&data) {
            Ok(p) if p.name == name => specs.push(p),
            _ => eprintln!("ignoring unreadable project definition for '{name}'"),
        }
    }
    for spec in specs {
        if !valid_name(&spec.name) {
            continue;
        }
        let finished_at = read_beneath(cache, &["projects", &spec.name, "state.json"])
            .ok()
            .and_then(|d| serde_json::from_slice::<serde_json::Value>(&d).ok())
            .and_then(|v| {
                let run = &v["last_run"];
                matches!(run["status"].as_str(), Some("done" | "partial"))
                    .then(|| run["finished_at"].as_u64())
                    .flatten()
            });
        out.insert(
            spec.name.clone(),
            ProjectInfo {
                quota: spec.quota.map(|q| q.0),
                finished_at,
            },
        );
    }
    out
}

/// Read `base/parts[0]/…/parts[n]` (at most 1 MiB) without following any symlink below `base`:
/// the cache directory is written by the mirror, which this command, running as root, must
/// not trust.
fn read_beneath(base: &Path, parts: &[&str]) -> std::io::Result<Vec<u8>> {
    use std::ffi::CString;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    let cstr = |b: &[u8]| CString::new(b).map_err(std::io::Error::other);
    let base_c = cstr(base.as_os_str().as_bytes())?;
    // SAFETY: valid NUL-terminated path; the returned fd is owned below.
    let fd = unsafe {
        libc::open(
            base_c.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh descriptor we own.
    let mut cur = unsafe { OwnedFd::from_raw_fd(fd) };
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() || *part == "." || *part == ".." || part.contains('/') {
            return Err(std::io::Error::other("bad path component"));
        }
        let last = i + 1 == parts.len();
        let flags = libc::O_RDONLY
            | libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | if last {
                libc::O_NONBLOCK // never block on a FIFO
            } else {
                libc::O_DIRECTORY
            };
        let c = cstr(part.as_bytes())?;
        // SAFETY: `cur` is a valid directory fd, `c` a valid NUL-terminated name.
        let fd = unsafe { libc::openat(cur.as_raw_fd(), c.as_ptr(), flags) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: as above.
        cur = unsafe { OwnedFd::from_raw_fd(fd) };
    }
    let file = std::fs::File::from(cur);
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    let mut data = Vec::new();
    file.take(1 << 20).read_to_end(&mut data)?;
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_are_utc() {
        assert_eq!(utc_stamp(0), "19700101-000000");
        assert_eq!(utc_stamp(1_796_330_271), "20261203-203751");
        assert_eq!(utc_stamp(951_782_400), "20000229-000000");
    }

    #[test]
    fn dataset_names() {
        assert!(check_dataset_name("tank/hf-mirror").is_ok());
        assert!(check_dataset_name("tank/hf-mirror/stores/llms_v1.2").is_ok());
        for bad in [
            "",
            "-o",
            "tank//x",
            "tank/x@snap",
            "tank/x#b",
            "tank/x/",
            "tank/a b",
        ] {
            assert!(check_dataset_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn refquota_has_headroom() {
        assert_eq!(
            refquota_for(100 << 30),
            (100u64 << 30) + (2u64 << 30) + (1 << 30)
        );
    }

    #[test]
    fn reads_beneath_without_following_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("projects/llms");
        std::fs::create_dir_all(&p).unwrap();
        std::fs::write(p.join("project.json"), b"{}").unwrap();
        assert_eq!(
            read_beneath(dir.path(), &["projects", "llms", "project.json"]).unwrap(),
            b"{}"
        );
        let secret = dir.path().join("secret");
        std::fs::write(&secret, b"x").unwrap();
        std::os::unix::fs::symlink(&secret, p.join("state.json")).unwrap();
        assert!(read_beneath(dir.path(), &["projects", "llms", "state.json"]).is_err());
        std::os::unix::fs::symlink(&p, dir.path().join("projects/evil")).unwrap();
        assert!(read_beneath(dir.path(), &["projects", "evil", "project.json"]).is_err());
        assert!(read_beneath(dir.path(), &["projects", "..", "secret"]).is_err());
    }

    #[test]
    fn reads_config_and_api_projects() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("projects/api-one");
        std::fs::create_dir_all(&p).unwrap();
        std::fs::write(
            p.join("project.json"),
            br#"{"name":"api-one","quota":"10GB","repos":[]}"#,
        )
        .unwrap();
        std::fs::write(
            p.join("state.json"),
            br#"{"last_run":{"trigger":"manual","node":"","started_at":1,"finished_at":5,
                "status":"done","deadline":null,"bytes_planned":0,"repos":[]}}"#,
        )
        .unwrap();
        // A mismatched name is ignored.
        let q = dir.path().join("projects/other");
        std::fs::create_dir_all(&q).unwrap();
        std::fs::write(q.join("project.json"), br#"{"name":"x","repos":[]}"#).unwrap();
        let config = Config::parse(
            "[[projects]]\nname = \"cfg\"\nquota = \"1TB\"\n[[projects.repos]]\nrepo = \"a/b\"\n",
        )
        .unwrap();
        let projects = read_projects(dir.path(), &config);
        assert_eq!(projects.keys().collect::<Vec<_>>(), ["api-one", "cfg"]);
        assert_eq!(projects["api-one"].quota, Some(10_000_000_000));
        assert_eq!(projects["api-one"].finished_at, Some(5));
        assert_eq!(projects["cfg"].quota, Some(1_000_000_000_000));
        assert_eq!(projects["cfg"].finished_at, None);
    }
}
