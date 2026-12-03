# ZFS storage

The cache works on any filesystem, but ZFS is a good fit: checksums on disk, cheap snapshots, quotas, and large records for multi-GB weight files. This page covers giving hf-mirror its own dataset with Docker or Kubernetes, without hand-managing a host directory in the compose file, and [one dataset per replication project](#per-project-datasets) with ZFS-enforced quotas and snapshots.

| | Docker | Kubernetes |
|---|---|---|
| Dataset created by | you, once (`zfs create`) | OpenEBS ZFS LocalPV, from a PVC |
| Files | [`docker/docker-compose.zfs.yml`](../docker/docker-compose.zfs.yml) | [`deploy/k8s/`](../deploy/k8s/) (kustomize) |
| Ownership for uid 10001 | `chown` once on the host | `fsGroup` (kubelet) |
| Anything running as root in a container | no | no |

## Dataset properties

| Property | Value | Why |
|---|---|---|
| `recordsize` | `1M` | Weights are large files read sequentially. Fewer, larger records mean less metadata and faster streaming. Small files (configs, JSON metadata) still use small records, since a file smaller than `recordsize` gets a single record of its own size. Needs the pool's `large_blocks` feature, on by default for pools created by OpenZFS 0.6.5 or later: check with `zpool get feature@large_blocks tank` (`enabled` or `active`). Otherwise use `128K`. |
| `compression` | `lz4` | Safetensors/GGUF weights barely compress, but lz4 gives up early on incompressible blocks, so it costs almost nothing, and it shrinks the JSON metadata and tokenizer files. `off` is fine too. Avoid `zstd` at high levels: CPU for no gain. |
| `atime` | `off` | The mirror tracks "last used" for eviction with mtime, not atime ([architecture.md](architecture.md)), so access-time writes on every read are pure overhead. |
| `xattr` | `sa` | Keeps extended attributes in the inode instead of hidden directories. Cheap and recommended on Linux. |
| `dedup` | `off` | The mirror already stores each file once, keyed by its hash. ZFS dedup would only add a large RAM cost. |
| `quota` / `refquota` | your budget | A hard ceiling. Set `HF_MIRROR_MAX_CACHE_SIZE` about 10% under it, because eviction runs once a minute and trims down to 90% of the limit. |
| `logbias`, `sync` | defaults | The mirror calls `fsync` once per completed file, not per write. There is nothing to tune. |

`primarycache` can stay at `all`. If the box is short on RAM and mostly serves models once each, `primarycache=metadata` keeps the ARC for metadata and stops big weight files from pushing everything else out.

Snapshots of the cache are cheap and consistent enough to roll back to (a blob only appears in `blobs/` once verified), but a lost cache is just downloaded again, so they are optional.

## No root anywhere

The image is distroless (no shell, no package manager) and runs as uid/gid `10001`. Nothing in either setup runs as root inside a container: no root init container, no root sidecar, no volume plugin. The only privileged step is a one-time `zfs create` and `chown` by the host admin. With [per-project datasets](#per-project-datasets), `hf-mirror zfs sync` also runs as root, but on the host, from a systemd timer, outside any container.

A new dataset's root is owned by `root:root` with mode `0755`, so the mirror can't write to it until it is handed over:

```bash
chown 10001:10001 /tank/hf-mirror
chmod 0750 /tank/hf-mirror
```

Only the top directory needs this. Everything the mirror creates below it is already owned by uid 10001. Never "fix" a permission error by running the container as root.

A side benefit on Docker: if the dataset ever fails to mount, the empty directory underneath is still owned by root, so the mirror fails loudly instead of filling the root filesystem.

## Docker

Create the dataset once, then the compose file declares a named volume (`hf-mirror-cache`) that Docker's built-in `local` driver binds to the dataset's mountpoint. No third-party volume plugin is involved:

```bash
zfs create -o recordsize=1M -o compression=lz4 -o atime=off -o xattr=sa \
           -o quota=2T tank/hf-mirror
chown 10001:10001 /tank/hf-mirror && chmod 0750 /tank/hf-mirror

HF_MIRROR_DATASET_PATH=/tank/hf-mirror \
  docker compose -f docker/docker-compose.zfs.yml up -d
docker volume inspect hf-mirror-cache
```

`docker compose down -v` or `docker volume rm hf-mirror-cache` removes only Docker's record of the volume. The dataset and its data stay.

The service in [`docker-compose.zfs.yml`](../docker/docker-compose.zfs.yml) is locked down:

| Setting | Effect |
|---|---|
| `user: "10001:10001"` | Never root, even if the image's default user changed. |
| `read_only: true` | The root filesystem is read-only. The mirror writes only to the cache volume and needs no `tmpfs`. |
| `cap_drop: [ALL]` | No Linux capabilities. Port 8080 is unprivileged, so none are needed. |
| `security_opt: [no-new-privileges:true]` | Nothing in the container can gain privileges through setuid binaries (there are none in the image anyway). |

Make sure ZFS mounts before Docker starts containers. Most distributions do this already. If not:

```bash
systemctl edit docker
# [Unit]
# After=zfs-mount.service
# Requires=zfs-mount.service
```

### The Docker daemon itself

The container is unprivileged, but a default Docker daemon still runs as root on the host. If you want uid 10001 in the container not to be uid 10001 on the host either, use one of these. Only the `chown` target changes:

- **User namespace remapping** (`"userns-remap": "default"` in `/etc/docker/daemon.json`): container uids map to the `dockremap` range in `/etc/subuid`. With a range starting at 100000, chown the dataset to `110001:110001` (start + 10001).
- **Rootless Docker**: the daemon runs as your user. Container uid 0 is your own uid and uid N (N ≥ 1) is subuid start + N − 1, so with a range starting at 100000, chown to `110000:110000`. The user must be able to reach the dataset's mountpoint.

After the first start, `ls -ln /tank/hf-mirror` on the host shows which uid the mirror's files really get.

### Why not a ZFS volume plugin

A volume plugin would create the dataset on `docker volume create -d zfs …`. The best known one is [TrilliumIT/docker-zfs-plugin](https://github.com/TrilliumIT/docker-zfs-plugin). As of December 2026 it is **not maintained**: its last commit is from February 2020 (v1.0.5). The forks are not active either: [csachs](https://github.com/csachs/docker-zfs-plugin) (last commit January 2022) and [ZentriaMC](https://github.com/ZentriaMC/docker-zfs-plugin) (April 2022). A 2025 managed-plugin rewrite ([icefo/docker-zfs-plugin](https://github.com/icefo/docker-zfs-plugin)) is described by its author as a proof of concept.

A plugin runs as root on the host, sits in the path of every container start, and here would only save the one-time `zfs create`. So the setup above doesn't use one.

## Kubernetes: OpenEBS ZFS LocalPV

[OpenEBS ZFS LocalPV](https://github.com/openebs/zfs-localpv) is a CSI driver that creates one dataset per PVC, with the properties set on the StorageClass. It is actively maintained (v2.11.2 at the time of writing; `atime` as a StorageClass parameter needs 2.11 or later).

```bash
# On the ZFS node: a parent dataset for Kubernetes volumes.
zfs create tank/k8s

# The driver (alone; the umbrella openebs/openebs chart includes it too).
helm repo add openebs-zfslocalpv https://openebs.github.io/zfs-localpv
helm repo update
helm install zfs-localpv openebs-zfslocalpv/zfs-localpv -n openebs --create-namespace

# Edit deploy/k8s/storageclass.yaml (poolname) and pvc.yaml (size), then:
kubectl apply -k deploy/k8s
kubectl -n hf-mirror get pvc,pods
zfs list -r tank/k8s        # the new pvc-… dataset
```

What the manifests do:

- **`recordsize: 1M` on OpenEBS**: the driver's docs and CRD describe 128 Kbytes as the maximum, but v2.11.2 doesn't validate the value and passes it straight to `zfs create`, so 1M works on a pool with `large_blocks`. Check the result with `zfs get recordsize tank/k8s/pvc-…`. If your pool lacks the feature, or a future driver version starts enforcing its documented limit, set `"128k"` in the StorageClass: streaming is a little slower, nothing else changes.

- **StorageClass `zfs-hf-mirror`**: `fstype: zfs` (a dataset, not a zvol with ext4 on top), the properties from the table above, `refquota` from the PVC size, `thinprovision: "yes"`, and `reclaimPolicy: Retain`, so deleting the PVC doesn't delete the cache. `volumeBindingMode: WaitForFirstConsumer` creates the dataset on the node where the pod lands. With several nodes, only some of which have the pool, uncomment `allowedTopologies`.
- **PVC** `hf-mirror-cache`, `ReadWriteOnce`, 2 Ti.
- **Deployment**, one replica with the `Recreate` strategy (a local dataset can't be mounted on two nodes, and two pods on the same node would just compete). It runs as uid 10001 with a read-only root filesystem and no capabilities, and is probed on `/health`. `HF_TOKEN` and `HF_MIRROR_ADMIN_TOKEN` are read from an optional Secret (commented out).
- **No root init container.** The pod sets `fsGroup: 10001` with `fsGroupChangePolicy: OnRootMismatch`: kubelet gives the new dataset's root to group 10001 (group-writable, setgid) when it mounts it, and skips the recursive walk on later starts once the top directory already matches. This works because the driver's provisioner records a filesystem type on the PV (`--default-fstype`), so kubelet applies `fsGroup` to these `ReadWriteOnce` volumes. The pod passes the `restricted` Pod Security level. If `kubectl -n hf-mirror logs deploy/hf-mirror` shows a permission error on the cache directory, check `ls -ld` on the dataset's mountpoint on the node: it should be group `10001` and group-writable.
- **Service** on port 8080. Switch to `type: LoadBalancer` or add an Ingress so LAN clients can set `HF_ENDPOINT`.

To grow the cache, raise the PVC's `storage` (the class allows expansion) and `HF_MIRROR_MAX_CACHE_SIZE` with it.

ZFS LocalPV volumes live on one node. For the two-node HA setup in [deployment.md](deployment.md#4-two-front-nodes--vip--shared-storage-ha), keep the dataset on the storage box and share it over NFS (an NFS CSI driver or a static NFS PV with `ReadWriteMany`) instead.

## Per-project datasets

By default every cached file lives in one directory, `blobs/`, and a replication project's quota is only the mirror's own check. With `project_storage` the mirror can keep each project's pinned files in a store of its own, `cache_dir/stores/<project>/`, and on ZFS that store can be a dataset:

| `project_storage` | Where a project's files go | Quota enforced by | Works on |
|---|---|---|---|
| `shared` (default) | `blobs/`, with everything else | the mirror (before downloading) | anything |
| `directories` | `stores/<project>/`, created by the mirror | the mirror | anything: local disk, NFS, an iSCSI LUN with ext4/xfs, a ZFS dataset |
| `datasets` | `stores/<project>/`, once it is a separate mount | the mirror, then ZFS (`refquota`) | a ZFS dataset on the host, or exported over NFS from the storage box |

Set it with `project_storage = "datasets"` in the config file or `HF_MIRROR_PROJECT_STORAGE=datasets`.

How it works, in every mode but `shared`:

- Files are always downloaded into `blobs/` and verified there. At the end of each sync, the node that ran it *settles* the project's store: files the project no longer pins go back to `blobs/` (where LRU eviction can drop them), then every pinned file is moved in. A store holds exactly the project's pinned files, so a snapshot of it is a complete copy of the project.
- Moves are hard links when the store is on the same filesystem as `blobs/` (`directories`), so they cost nothing. Between datasets they are copies, written to a temp name, synced and renamed. On OpenZFS 2.2 or later with block cloning enabled, that copy within one pool can be a clone that takes no extra space or time; otherwise each pinned file is written twice, once.
- Readers look in `blobs/` first, then in the stores. Nothing is ever downloaded into a store.
- A file pinned by two projects is in both stores (one inode with `directories`, two copies with `datasets`, so each dataset's quota and snapshots stay self-contained).
- `max_cache_size` and eviction only apply to `blobs/`: files that moved into a store no longer count against it.
- Every 5 minutes, each node also settles projects nobody is syncing (catches up after a crash, or once a new dataset appears) and empties the stores of deleted projects back into `blobs/`.
- `GET /_mirror/projects/<name>` (and the MCP `list_projects` tool) shows `storage`: the mode, whether the store is ready, its files and bytes, and for a separate filesystem its size and free space (for a dataset with a `refquota`, the quota). The run record has a `storage` line saying what the last settle did. `GET /_mirror/usage` adds `project_store_bytes` per repo.

### `datasets`: the mirror stays unprivileged

Creating and mounting a dataset needs root, and the container never gets it: no `/dev/zfs`, no capabilities, uid 10001, read-only root filesystem. Instead, the same binary has a host-side command that runs **on the machine that owns the pool**, as root:

```bash
# Once, before starting the mirror with project_storage = "datasets":
hf-mirror zfs init --dataset tank/hf-mirror
# Then every few minutes (systemd timer below):
hf-mirror --config /etc/hf-mirror/config.toml zfs sync --dataset tank/hf-mirror
```

- `init` creates `tank/hf-mirror/stores`, mounted at `<cache>/stores`, owned by root with mode `0755` and `setuid=off,exec=off,devices=off`. Because it is a mountpoint owned by root, the mirror can read it but cannot create, rename or replace anything in it. That matters: mounting follows symlinks, and the rest of the cache directory belongs to uid 10001.
- `sync` reads the projects (the `--config` file's `[[projects]]` plus API projects in `<cache>/projects/`) and, for each one:
  - creates `tank/hf-mirror/stores/<project>` with `recordsize=1M`, `compression=off`, `atime=off`, `xattr=sa`, `setuid=off`, `exec=off`, `devices=off`, and `refquota` = the project quota + 2% + 1 GiB (none without a quota), then hands its root to `10001:10001` (`--uid`/`--gid` to change, for example with userns remapping);
  - updates `refquota` when the project quota changes;
  - after each sync that finished (`done` or `partial`), takes a snapshot `@hf-mirror-sync-YYYYMMDD-HHMMSS` (UTC) and keeps the last 7 (`--keep-snapshots`, 0 disables). It only ever destroys snapshots with that prefix;
  - reports datasets of deleted projects, and never destroys them: the mirror moves their files back to `blobs/`, then `zfs destroy -r` is yours to run.
- `-o PROP=VALUE` overrides a property of new datasets, `--dry-run` prints the `zfs` commands instead of running them.
- Everything it reads from the cache directory is written by the mirror, so it treats it as untrusted: files are opened with `openat` and `O_NOFOLLOW` (a symlink planted there is not followed), project names are validated like the mirror does, sizes are capped, and `zfs` is run with an argument list, never a shell.

Until a project's dataset exists and is mounted, the mirror leaves its files in `blobs/` (still pinned) and says so in the project's `storage` status. It never creates `stores/<project>` itself in this mode, and an unmounted dataset's empty mountpoint is ignored, so nothing lands on the parent dataset by accident.

**Why root and not `zfs allow`?** Delegation lets a non-root user create datasets, set quotas and take snapshots, but on Linux a delegated user cannot mount: `zfs create` then fails with "filesystem successfully created, but it may only be mounted by root". The mirror needs the dataset mounted, so creation stays with root, on the host, outside the container. If you prefer to create project datasets by hand, snapshots alone can be delegated to an unprivileged host user (`zfs allow -u hfsnap snapshot,destroy,mount tank/hf-mirror/stores`; `mount` is required by `destroy` but no mount happens) and that user can run `hf-mirror zfs sync --keep-snapshots 7` with datasets already in place. A chown is still needed once per new dataset.

**Compression.** `compression=off` is the default for project datasets, as weights don't compress. One cost: with compression off, ZFS stores a file's last record at full `recordsize`, so each file over 1 MiB can waste up to 1 MiB. The 2% + 1 GiB `refquota` headroom covers that for typical repos. `-o compression=lz4` (or `zle`) removes the padding for almost no CPU.

#### systemd on the host

Install the binary on the host from the image (it is static):

```bash
id=$(docker create ghcr.io/blivioniag/hf-mirror:latest)
docker cp "$id":/usr/local/bin/hf-mirror /usr/local/sbin/hf-mirror && docker rm "$id"
```

Then [`deploy/systemd/hf-mirror-zfs.service`](../deploy/systemd/hf-mirror-zfs.service) and [`hf-mirror-zfs.timer`](../deploy/systemd/hf-mirror-zfs.timer) run `zfs sync` every 2 minutes:

```bash
cp deploy/systemd/hf-mirror-zfs.{service,timer} /etc/systemd/system/
systemctl edit hf-mirror-zfs.service   # set HF_MIRROR_ZFS_DATASET, config path
systemctl enable --now hf-mirror-zfs.timer
journalctl -u hf-mirror-zfs.service
```

The unit runs as root but keeps only the capabilities `zfs` needs (`CAP_SYS_ADMIN` for the ioctl and mount, `CAP_CHOWN`, `CAP_FOWNER`, `CAP_DAC_OVERRIDE`), with no network and `/dev/zfs` as its only device. It can't use `ProtectSystem=` or `PrivateTmp=`: those give the service its own mount namespace, and the datasets it mounts would not be visible to the rest of the host.

#### Docker

The container must see datasets that are mounted after it started. The cache volume in [`docker-compose.zfs.yml`](../docker/docker-compose.zfs.yml) is a plain bind of the cache dataset, which does not carry mounts below it, so `stores/` gets a bind mount of its own with `propagation: rslave`: datasets mounted on the host later appear in the container, and nothing propagates back. Uncomment the `stores` lines in the compose file. If Docker refuses with "not a shared or slave mount", make the host mount shared once: `mount --make-rshared /tank/hf-mirror` (systemd hosts usually are already).

#### NFS, iSCSI, Kubernetes

- **NFS export of a ZFS dataset** (the HA setup in [deployment.md](deployment.md)): run `hf-mirror zfs` on the storage box, where the pool is. Project datasets must be exported with their parent: with `sharenfs` set on `tank/hf-mirror`, children inherit it; with `/etc/exports`, add `crossmnt` to the parent's export. NFSv4 clients then see each dataset as its own filesystem, so `datasets` works on every node, and ZFS enforces the quotas on the server. The mirror's locks (create-exclusive lock files with leases) and renames all stay inside one filesystem, which is what NFS makes atomic; moves between `blobs/` and a store are copy + rename, never a cross-filesystem rename. Check `storage.separate_filesystem` in `GET /_mirror/projects/<name>` on a client after the first `zfs sync`.
- **iSCSI zvol (ext4/xfs on top)**: to the mirror it is an ordinary disk. Use `shared` or `directories`. Set the size on the zvol (`volsize`) and snapshot the zvol from the storage box (with the filesystem frozen or the mirror stopped for a consistent snapshot).
- **Kubernetes with OpenEBS ZFS LocalPV**: one PVC is one dataset, and the pod can't mount new ones without privileges. Use `directories` there. A per-project setup is possible with a `hostPath` volume for `stores/` and `mountPropagation: HostToContainer`, with `hf-mirror zfs` on the node, but that ties the pod to the node.
