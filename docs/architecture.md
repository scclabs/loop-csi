# loop-csi Architecture & Storage Backend Guide

`loop-csi` (`v1.0`, `loop.csi.scclabs.dev`) turns a directory on a shared parallel filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**) into a standard Kubernetes `ReadWriteOnce` CSI storage class backed by sparse `ext4` or `xfs` images, with raw `Block` volumes, CSI inline ephemeral volumes, LUKS2 encryption, and per-volume cgroup v2 I/O QoS.

## 1. Pool On-Disk Layout

Every configured pool (`--pool=<name>=<path>`) must be mounted at the exact same path on every controller Pod and on every node DaemonSet host. Objects are spread over two levels of 256 hash shards (`<h0>/<h1>` are the first two bytes of the SHA-256 of the name, in hex), so no directory grows beyond a few dozen entries even with 10^6 volumes:

```text
<pool_root>/
├── volumes/<h0>/<h1>/<volume>/
│   ├── disk.img          # Sparse ext4/xfs (or LUKS2-wrapped) image (4 KiB blocks, F_OFD_SETLK target)
│   ├── disk.img.lease    # Read-write claim (node, bootID, volumeID, device, acquired), written once per publish
│   ├── volume.json       # Creation metadata (capacity, copyMethod, source, VolumeParams)
│   ├── attrs.json        # Optional mutable overrides (trim settings, QoS limits)
│   ├── uuid.pending      # Transient: XFS UUID still to change on first read-write publish
│   └── .snap/<snap>/     # (cephfs-snapdir strategy only) CephFS snapshot view
├── snapshots/<h0>/<h1>/<snap>/{disk.img,meta.json}   # reflink/copy snapshots
├── ephemeral/<h0>/<h1>/<volume>/                     # CSI inline ephemeral volumes
├── .nodes/
│   ├── <node>.lease      # Node lease: one heartbeat per node and pool
│   └── <node>/inbox/     # Controller -> node requests: <volume>.freeze, <volume>.attrs
├── .staging/             # Large temporaries (image creation, copies) before their rename
├── .templates/           # Pre-formatted template images, one per fs/size/mkfs options
└── .gc.lock              # OFD lock electing the one controller replica that runs GC
```

Pools written by v0.x (`<pool>/<volume>`, `<pool>/.snapshots/<snap>`, `<pool>/.ephemeral/<volume>`) keep working in place: lookups try the sharded path and fall back to the legacy one, and new objects are always created sharded. Nothing is migrated.

`.staging/` holds image-sized temporaries; when it is on a different filesystem (`EXDEV`) the copy falls back to a temporary next to the target. Small metadata temporaries (`.*.tmp-*`) stay next to their file. The periodic orphan GC (`--orphan-cleanup-interval`, `--orphan-min-age`) scans `.staging/` and the legacy locations only, so its cost does not grow with the pool; `loop-csi inspect --clean-temp` does a full walk. The same GC deletes CSI ephemeral volumes whose node is gone (no OFD lock, stale claim and node lease for `--orphan-ephemeral-grace`), and with two controller replicas only the holder of `.gc.lock` runs it.

## 2. Three-Layer Single-Writer Fencing

Because the underlying pool is `ReadWriteMany`, `loop-csi` enforces single-writer exclusivity at three independent layers:

1. **OFD Lock on `disk.img` (`F_OFD_SETLK`)**: `NodePublishVolume` acquires `F_WRLCK` (or `F_RDLCK` for read-only) on the open file description of `disk.img` and hands that locked fd directly to the Linux `loop` driver (`LOOP_CONFIGURE`). Because OFD locks are bound to the kernel `struct file` rather than process PID, the cross-node lock remains held across `loop-csi` DaemonSet restarts and releases automatically via `LO_FLAGS_AUTOCLEAR` on unmount. Raw read-only publishes have no mount to keep the device open, so their loop device is bound without autoclear and detached explicitly on unpublish.
2. **Claim plus node lease**: a read-write publish writes the volume's claim (`disk.img.lease`) once. Liveness comes from the node lease `<pool>/.nodes/<node>.lease`, which a single node agent goroutine renews every `leaseInterval` (default `10s`) for all of the node's volumes in that pool. A claim is alive while its own timestamp is younger than `leaseTTL` (default `45s`) or while the holder's node lease is fresh and carries the same `bootID` (a rebooted node does not keep its old claims alive). Idle shared-filesystem I/O is therefore one small write per node and pool per interval instead of one per volume. Requires NTP/chrony clock sync across nodes. Unpublish stops the volume's goroutine before removing the claim, and the node lease of a pool is removed once the node has no active volumes there. When renewals keep failing for longer than `leaseTTL`, `NodeGetVolumeStats` reports the volume abnormal.
3. **`ext4` Multi-Mount Protection (`mmp`)**: Enabled by default on `ext4` volumes (configurable via `mmp: "false"`).

## 3. Filesystems, Encryption, Mount Options & QoS

- **Filesystems (`fsType`)**:
  - `ext4` (default): `mkfs.ext4 -F -q -b 4096 -m <reservedBlocksPercentage, default 0> [-i <bytesPerInode>] -O ^orphan_file,metadata_csum_seed[,mmp] -E lazy_itable_init=1,lazy_journal_init=1,nodiscard[,mmp_update_interval=5]`, `e2fsck -p`, `resize2fs`.
  - `xfs`: `mkfs.xfs -f -b size=4096 -s size=4096`, `xfs_growfs`, `xfs_admin`.
  - **UUIDs**: restores, clones and template copies get a new filesystem UUID, so a copy can be mounted on the same node as its source. For `ext4` (always formatted with `metadata_csum_seed`) the driver rewrites the UUID in the primary and backup superblocks in process and marks the MMP block clean, in about a millisecond, with no `tune2fs` and no MMP wait; other images fall back to `tune2fs -U random`. For `xfs` it runs `xfs_admin -U generate` and reads the superblock back, because `xfs_admin` exits 0 without changing anything when the log is dirty (a live copy). In that case the volume gets a `uuid.pending` marker, and the node replays the log (`nouuid` mount and unmount) and changes the UUID on the first read-write publish.
- **Template images (`--image-templates`, default on)**: the first volume with a given filesystem, size and mkfs options is formatted into `<pool>/.templates/`; later ones are cloned from it (`FICLONE` where the pool supports reflinks, otherwise a sparse `SEEK_DATA`/`SEEK_HOLE` copy in 4 MiB chunks) and given a new UUID. If anything fails the volume is formatted directly. Up to 64 templates are kept per pool.
- **Mount Options (`mountOptions`)**: Validated against a strict per-filesystem allowlist (`ValidateMountFlags`) rejecting empty values, commas, whitespace, NUL bytes, and unknown flags before mounting.
- **LUKS2 Encryption (`encrypted: "true"`)**: Formats and opens the attached loop device with `cryptsetup` (`--type luks2 --key-file -` via stdin—never on the CLI or in temp files/logs) using mapper name `loop-csi-<sha256[:16]>`. Passphrases come from kubelet via `csi.storage.k8s.io/node-publish-secret-name` and `csi.storage.k8s.io/node-publish-secret-namespace` in `NodePublishVolumeRequest.Secrets`; the controller ClusterRole has **zero `secrets` RBAC access**.
- **Per-Volume cgroup v2 QoS**: With `podInfoOnMount: true` and `/sys/fs/cgroup` mounted (`--cgroup-root=/sys/fs/cgroup`), the node plugin resolves the workload pod's cgroup v2 directory (both cgroupfs and systemd slice naming) and writes `<major>:<minor> rbps=... wbps=... riops=... wiops=...` to `io.max`. Live changes via `VolumeAttributesClass` (`volumeAttributesClass.enabled`) persist to `attrs.json` on the pool.

## 4. Publish Modes (`Publish-Only` CSI Node)

`NodeGetCapabilities` intentionally omits `STAGE_UNSTAGE_VOLUME` because kubelet does not pass `readonly` to `NodeStageVolume`. `NodePublishVolume` routes each publish cleanly:

- **Read-Write (`ModeReadWrite`)**: Acquires `F_WRLCK` → checks lease → runs `fsck` if superblock `Errors` is set → attaches loop device (`4096` block size, `LO_FLAGS_DIRECT_IO` verified via `LOOP_GET_STATUS64` readback, `LO_FLAGS_AUTOCLEAR`) → unlocks LUKS2 mapper if `encrypted` → mounts `ext4` or `xfs` (with validated `mountOptions`) → grows filesystem if image grew → applies cgroup v2 `io.max` QoS → bind-mounts to target.
- **Read-Only Mount (`readOnlyMode: mount`, default)**: Acquires `F_RDLCK` → checks lease → attaches read-only loop device → mounts `ext4` (`ro,noload,noatime`) or `xfs` → read-only bind-mount to target.
- **Read-Only Raw (`readOnlyMode: raw`)**: Acquires `F_RDLCK` → checks lease → binds a read-only, buffered loop device without autoclear (it only holds the lock; nothing mounts it) → read-only bind-mounts the volume directory itself (exposing `disk.img` as a file). Meant for unprivileged userspace readers of the image (for example an `ext4` image exporter or backup job).

The superblock is read only after the lock is taken, and before any new publish the node re-checks that the pool is on a shared filesystem. The node accepts unknown volume-context keys (a newer controller during a rolling upgrade); the controller still rejects unknown StorageClass parameters.

## 5. Controller HA, Topology, Capacity & Live Freeze

- **Controller High Availability**: Runs 2 replicas (`controller.replicas: 2`) with `RollingUpdate` strategy, soft `podAntiAffinity`, `PodDisruptionBudget` (`minAvailable: 1`), and leader election across `csi-provisioner`, `csi-resizer`, and `csi-snapshotter`.
- **Topology & Storage Capacity**: When `--enable-topology=true` (default), `IdentityServer` advertises `VOLUME_ACCESSIBILITY_CONSTRAINTS` and volumes/nodes use `<driverName>/pool-<pool>` topology keys (compatible with `volumeBindingMode: WaitForFirstConsumer`). With `storageCapacity: true`, `csi-provisioner --enable-capacity` publishes `CSIStorageCapacity` objects bounded by `--pool-reserve-percent` and `--overprovision-ratio`.
- **Automatic Host-Side Live Freeze (`allowLiveCopy` / `allowLiveClone`)**: Snapshots and clones of a mounted read-write volume are refused unless `allowLiveCopy` (on `VolumeSnapshotClass`) or `allowLiveClone` (on `StorageClass`) is `true` (or an atomic `reflink` / `cephfs-snapdir` strategy applies). When enabled, the controller writes `<volume>.freeze` into the claim holder's inbox (`<pool>/.nodes/<node>/inbox/`); the node agent checks each inbox directory every `--freeze-poll-interval` (default `100ms`, one `stat` per pool, re-reading the directory only when it changed), issues `FIFREEZE`, and writes `freeze.ack`. For `--legacy-freeze-window` (default `10m`) after start a node also polls the v0.x per-volume `freeze.req`, so a controller that is not upgraded yet keeps working during a rolling upgrade. `ControllerModifyVolume` likewise drops `<volume>.attrs` into the inbox, so QoS and trim changes apply at once instead of on the next `attrs.json` resync. Copy contexts are bounded by the remaining freeze deadline (`--freeze-timeout`, default `30s`) and verify `freeze.ack` has not expired (`ErrFreezeExpired`) so a stalled copy can never silently produce a torn snapshot after timeout thaw. Bandwidth can be capped with `--copy-bandwidth-limit`.
- **Controller Checks & Hardening**:
  - `CreateVolume` is idempotent only for a compatible capacity: an existing volume smaller than `required` or larger than `limit` returns `AlreadyExists`.
  - `DeleteVolume` is refused while any lock, fresh lease, or CephFS snapshot exists.
  - Every pool operation re-checks the pool filesystem and returns `FailedPrecondition` if the shared filesystem is not mounted. Expected refusals (`FailedPrecondition`, `Aborted`, `AlreadyExists`) are logged at info level.
  - Pool paths, volume/snapshot names, and backing files are validated against traversal (`..`), symlinks (`O_NOFOLLOW`), and non-regular files (FIFOs/device nodes); external tools (`mkfs.ext4`, `e2fsck`, `resize2fs`, `tune2fs`, `mkfs.xfs`, `xfs_growfs`, `xfs_admin`, `cryptsetup`) are resolved from fixed root-owned system directories with a minimal clean environment, allowlisted, bounded by timeout, and terminated with `--`. Per-volume/snapshot striped locks allow concurrent operations across distinct volumes without global mutex serialization or AB-BA clone/snapshot deadlocks.

- **Listing**: `ListVolumes` and `ListSnapshots` page through an in-memory, per-pool sorted name index (rebuilt from the layout every 30s or on first use, updated in place by this replica's creates and deletes) with a keyset token (`next_token` is the last ID returned), so a page costs a binary search plus the metadata reads for that page, and concurrent creates or deletes never make a page skip or repeat an entry.

## 6. Node Internals

- **Mount table cache**: `/proc/self/mountinfo` is parsed once into a map and re-read only when `poll(2)` on it reports a mount namespace change (`POLLPRI`), so volume stats and metrics cost a map lookup instead of a full table parse per volume.
- **Path safety**: on Linux every metadata or image file below a pool root or the plugin's state directory is opened with one `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)` walk from the root, so a component swapped for a symlink between a check and the open is refused by the kernel. Symlinks above the pool root are the operator's choice and are followed. Directory creation, renames and removals still go by path after a component-wise `Lstat` check (`ensurePoolPathSafe`).
- **Pod cgroups**: the cgroup a QoS rule goes to is cached per pod and revalidated on use; the fallback walk of `/sys/fs/cgroup` is limited to depth 5.

## 7. Observability

Controller and node driver pods expose Prometheus `/metrics` when `--metrics-addr` is set (the binary default is `""`, disabled; the Helm chart passes `--metrics-addr=:9809`) and `/healthz` from an isolated `prometheus.Registry`, exposed through ClusterIP Services (`<release>-controller-metrics`, `<release>-node-metrics`) and an optional `monitoring.coreos.com/v1` `ServiceMonitor`. Metric families include `loop_csi_rpc_requests_total`, `loop_csi_rpc_duration_seconds`, `loop_csi_pool_bytes_total`, `loop_csi_pool_bytes_available`, `loop_csi_pool_usable`, `loop_csi_node_published_volumes`, `loop_csi_node_abnormal_volumes`, `loop_csi_node_lease_max_age_seconds`, `loop_csi_lease_renewal_failures_total`, `loop_csi_lock_conflicts_total`, `loop_csi_fsck_runs_total`, `loop_csi_trim_runs_total`, `loop_csi_trim_reclaimed_bytes_total`, `loop_csi_trim_duration_seconds`, `loop_csi_snapshot_operations_total`, `loop_csi_snapshot_duration_seconds`, `loop_csi_freeze_operations_total`, `loop_csi_freeze_duration_seconds`, `loop_csi_orphan_files_cleaned_total`, and `loop_csi_gc_orphan_ephemeral_deleted_total`. `loop_csi_node_lease_max_age_seconds` and `loop_csi_lease_renewal_failures_total` track the node lease.

## 8. Storage Backend Compatibility Matrix

| Feature | IBM Storage Scale (GPFS) | VAST Data (NFS) | CephFS (`ceph.ko`) |
| --- | --- | --- | --- |
| **`directIO`** | **Must use `"off"` (or `preferred`)**: `statfs(0x47504653)` guard blocks `O_DIRECT` / `LO_FLAGS_DIRECT_IO` to prevent `mmfs26` `dioRdWr` NULL dereference when loop `kworker` (`current->mm == NULL`) issues async DIO. Verify kernel is unaffected by IBM APAR `IJ60020`. | `required` supported (`DIO=1` verified on VAST NFSv3; `nfsvers=4.1/4.2` + `hard` recommended for production). | `required` / `preferred` supported with kernel client. |
| **Cross-node OFD Lock** | Verified (GPFS distributed token locks + 45s node lease). | Verified (do not use `nolock`). | MDS session locks. |
| **`FITRIM` Reclamation** | Verified (`FALLOC_FL_PUNCH_HOLE` reclaims freed blocks on unmount). | NFSv3 / v4.1 do not reclaim; NFSv4.2 depends on server `DEALLOCATE`. | Supported (RADOS object punch). |
| **Snapshot Strategy** | `auto` / `copy` (automatic controller-coordinated `FIFREEZE`/`FITHAW` for live volumes). | `auto` (`reflink` on NFSv4.2 `CLONE`, else sparse `copy`). | `cephfs-snapdir` (`.snap/<name>`). |

## 9. Deviations from the v1.0 Blueprint

`docs/implementation-plan.md` is the design this release implements. Where the implementation differs:

- **Claim file**: the per-volume `disk.img.lease` is kept as the claim (written once per publish, no longer renewed) instead of a new `claim.json`, so v0.x pools need no migration and old and new nodes read each other's claims.
- **Per-volume goroutines**: they remain, but only run timers (periodic trim, attrs resync) and poll their own freeze request while frozen; all idle shared-filesystem I/O is in the single node agent.
- **Inbox notification**: the agent stats each inbox directory every poll interval and re-reads it on an mtime change (or at least every second); there is no `inotify`, which does not see changes made by other nodes on GPFS or NFS.
- **Staging**: only image-sized temporaries use `.staging/`; metadata temporaries stay next to their file so their rename stays within one directory.
- **openat2**: anchored, symlink-free resolution covers every file open below a pool root or the state directory. Directory creation, rename and removal still go by path after a component check, and the pool root is opened per call rather than held, because a held descriptor would point at the old directory after the shared filesystem is remounted.
- **Index**: one sorted slice per pool and kind, guarded by one mutex, refreshed by TTL; no 64-way sharding was needed (a 10^6-name page is about 2 µs).
