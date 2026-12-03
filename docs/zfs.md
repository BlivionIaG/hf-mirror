# ZFS storage

The cache works on any filesystem, but ZFS is a good fit: checksums on disk, cheap snapshots, quotas, and large records for multi-GB weight files. This page covers giving hf-mirror its own dataset with Docker or Kubernetes, without hand-managing a host directory in the compose file.

| | Docker | Kubernetes |
|---|---|---|
| Dataset created by | you, once (`zfs create`), or a volume plugin | OpenEBS ZFS LocalPV, from a PVC |
| Files | [`docker/docker-compose.zfs.yml`](../docker/docker-compose.zfs.yml) | [`deploy/k8s/`](../deploy/k8s/) (kustomize) |
| Ownership for uid 10001 | `chown` once | init container, every start |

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

## Permissions (distroless, uid 10001)

The image has no shell and runs as uid/gid `10001`. A new dataset's root is owned by `root:root` with mode `0755`, so the mirror can't write to it until it is handed over:

```bash
chown 10001:10001 /tank/hf-mirror
chmod 0750 /tank/hf-mirror
```

Only the top directory needs this. Everything the mirror creates below it is already owned by uid 10001. Don't run the container as root to avoid this step.

A side benefit on Docker: if the dataset ever fails to mount, the empty directory underneath is still owned by root, so the mirror fails loudly instead of filling the root filesystem.

## Docker

### Recommended: named volume bound to a dataset

No plugin needed. Create the dataset once, then the compose file declares a named volume (`hf-mirror-cache`) that Docker's built-in `local` driver binds to the dataset's mountpoint:

```bash
zfs create -o recordsize=1M -o compression=lz4 -o atime=off -o xattr=sa \
           -o quota=2T tank/hf-mirror
chown 10001:10001 /tank/hf-mirror && chmod 0750 /tank/hf-mirror

HF_MIRROR_DATASET_PATH=/tank/hf-mirror \
  docker compose -f docker/docker-compose.zfs.yml up -d
docker volume inspect hf-mirror-cache
```

`docker compose down -v` or `docker volume rm hf-mirror-cache` removes only Docker's record of the volume. The dataset and its data stay.

Make sure ZFS mounts before Docker starts containers. Most distributions do this already. If not:

```bash
systemctl edit docker
# [Unit]
# After=zfs-mount.service
# Requires=zfs-mount.service
```

The compose file also runs the container with a read-only root filesystem, no capabilities and `no-new-privileges`. The mirror only writes to the cache directory.

### Alternative: a ZFS volume plugin

A volume plugin creates a dataset per `docker volume create -d zfs …`. The best known one is [TrilliumIT/docker-zfs-plugin](https://github.com/TrilliumIT/docker-zfs-plugin): a host binary run by systemd, with driver name `zfs` and volume names that are full dataset paths, and ZFS properties passed as `-o`.

Maintenance status, as of December 2026: **not maintained**. Its last commit is from February 2020 (v1.0.5). The forks are not active either: [csachs](https://github.com/csachs/docker-zfs-plugin) (scoped to a parent dataset, last commit January 2022) and [ZentriaMC](https://github.com/ZentriaMC/docker-zfs-plugin) (April 2022). A 2025 managed-plugin rewrite ([icefo/docker-zfs-plugin](https://github.com/icefo/docker-zfs-plugin)) is described by its author as a proof of concept. A storage plugin is in the path of every container start and runs as root, so we don't recommend depending on one for this. The only thing it saves over the setup above is the one-time `zfs create`.

If you use one anyway, see the commented block at the end of [`docker-compose.zfs.yml`](../docker/docker-compose.zfs.yml): create the volume with the properties above, `chown` its mountpoint, and declare it `external: true` in compose.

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
- **Init container `chown-cache`** (busybox, as root with only `CHOWN` and `FOWNER`) hands the dataset's root to uid 10001. It changes the top directory only, so it is instant on a full cache. It is used instead of `securityContext.fsGroup` because the driver's CSIDriver object doesn't declare an `fsGroupPolicy`, so whether kubelet applies `fsGroup` depends on how the PV's fsType gets recorded, and when it does apply it, it walks every file on each start. A namespace enforcing the `restricted` Pod Security level rejects a root init container: there, `chown` the dataset on the node once instead and delete the init container.
- **Service** on port 8080. Switch to `type: LoadBalancer` or add an Ingress so LAN clients can set `HF_ENDPOINT`.

To grow the cache, raise the PVC's `storage` (the class allows expansion) and `HF_MIRROR_MAX_CACHE_SIZE` with it.

ZFS LocalPV volumes live on one node. For the two-node HA setup in [deployment.md](deployment.md#4-two-front-nodes--vip--shared-storage-ha), keep the dataset on the storage box and share it over NFS (an NFS CSI driver or a static NFS PV with `ReadWriteMany`) instead.

## Possible follow-up

The mirror doesn't know it runs on ZFS. A ZFS-aware mode could give each replication project its own child dataset with a matching `quota`, so ZFS enforces project quotas and per-project snapshots become possible. That isn't implemented; open an issue if you want it.
