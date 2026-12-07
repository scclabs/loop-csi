# loop-csi Architecture & Storage Backend Guide

`loop-csi` (`v0.2.0`, `loop.csi.scclabs.dev`) turns a directory on a shared parallel filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**) into a standard Kubernetes `ReadWriteOnce` block-emulated `ext4` or `xfs` CSI storage class, with optional CSI inline ephemeral volumes, LUKS2 encryption, and per-volume cgroup v2 I/O QoS.

## 1. Pool On-Disk Layout

Every configured pool (`--pool=<name>=<path>`) must be mounted at the exact same path on every controller Pod and on every node DaemonSet host:

```text
<pool_root>/
├── <pvc-volume-name>/
│   ├── disk.img          # Sparse ext4/xfs (or LUKS2-wrapped) image (4 KiB blocks, F_OFD_SETLK target)
│   ├── disk.img.lease    # Atomic JSON heartbeat lease (node, bootID, volumeID, device, acquired, heartbeat)
│   ├── volume.json       # Creation metadata (capacityBytes, copyMethod, source)
│   ├── attrs.json        # Optional mutable volume overrides (trim settings, QoS limits)
│   ├── freeze.req        # Transient controller -> node host-side FIFREEZE request
│   ├── freeze.ack        # Transient node -> controller freeze acknowledgement
│   └── .snap/<snap>/     # (cephfs-snapdir strategy only) CephFS instant snapshot view
├── .ephemeral/
│   └── <inline-vol>/     # CSI Ephemeral inline volumes (same per-volume file structure)
└── .snapshots/
    └── <snap-name>/
        ├── disk.img      # (reflink/copy strategy) snapshot image
        └── meta.json
```

Transient creation and copy staging files (`.disk.img.creating-*`, `.disk.img.copying-*`, `.*.tmp-*`) older than `--orphan-min-age` are swept periodically by the controller's orphan garbage collector (`--orphan-cleanup-interval`).

## 2. Three-Layer Single-Writer Fencing

Because the underlying pool is `ReadWriteMany`, `loop-csi` enforces single-writer exclusivity at three independent layers:

1. **OFD Lock on `disk.img` (`F_OFD_SETLK`)**: `NodePublishVolume` acquires `F_WRLCK` (or `F_RDLCK` for read-only) on the open file description of `disk.img` and hands that locked fd directly to the Linux `loop` driver (`LOOP_CONFIGURE`). Because OFD locks are bound to the kernel `struct file` rather than process PID, the cross-node lock remains held across `loop-csi` DaemonSet restarts and releases automatically via `LO_FLAGS_AUTOCLEAR` on unmount. Raw read-only publishes have no mount to keep the device open, so their loop device is bound without autoclear and detached explicitly on unpublish.
2. **Heartbeat Lease (`disk.img.lease`)**: Renewed atomically every `leaseInterval` (default `10s`) with `leaseTTL` (default `45s`). Blocks concurrent writers or readers even if the underlying storage protocol drops lock state on server failover. Requires NTP/chrony clock sync across nodes. Unpublish stops the heartbeat goroutine and waits for it before removing the lease, so a late renewal cannot recreate it. When renewals keep failing for longer than `leaseTTL`, `NodeGetVolumeStats` reports the volume abnormal. The recorded `bootID` is for operators only.
3. **`ext4` Multi-Mount Protection (`mmp`)**: Enabled by default on `ext4` volumes (`mkfs.ext4 -O mmp -E mmp_update_interval=5`, configurable via `mmp: "false"`).

## 3. Filesystems, Encryption, Mount Options & QoS

- **Filesystems (`fsType`)**: Supports `ext4` (default, with `bytesPerInode` and `reservedBlocksPercentage` formatting controls, `e2fsck -p`, and `resize2fs`) and `xfs` (`mkfs.xfs -f -b size=4096`, `xfs_growfs`, `xfs_repair`, `xfs_admin`). Snapshot restores and clones regenerate the filesystem UUID (`tune2fs -U random` / `xfs_admin -U generate`) to avoid duplicate UUID conflicts on the same host.
- **Mount Options (`mountOptions`)**: Validated against a strict per-filesystem allowlist (`ValidateMountFlags`) rejecting empty values, commas, whitespace, NUL bytes, and unknown flags before mounting.
- **LUKS2 Encryption (`encrypted: "true"`)**: Formats and opens the attached loop device with `cryptsetup` (`--type luks2 --key-file -` via stdin—never on the CLI or in temp files/logs) using mapper name `loop-csi-<sha256[:16]>`. Passphrases come from kubelet via `csi.storage.k8s.io/node-publish-secret-name` and `csi.storage.k8s.io/node-publish-secret-namespace` in `NodePublishVolumeRequest.Secrets`; the controller ClusterRole has **zero `secrets` RBAC access**.
- **Per-Volume cgroup v2 QoS**: With `podInfoOnMount: true` and `/sys/fs/cgroup` mounted (`--cgroup-root=/sys/fs/cgroup`), the node plugin resolves the workload pod's cgroup v2 directory (both cgroupfs and systemd slice naming) and writes `<major>:<minor> rbps=... wbps=... riops=... wiops=...` to `io.max`. Live changes via `VolumeAttributesClass` (`volumeAttributesClass.enabled`) persist to `attrs.json` on the pool.

## 4. Publish Modes (`Publish-Only` CSI Node)

`NodeGetCapabilities` intentionally omits `STAGE_UNSTAGE_VOLUME` because kubelet does not pass `readonly` to `NodeStageVolume`. `NodePublishVolume` routes each publish cleanly:

- **Read-Write (`ModeReadWrite`)**: Acquires `F_WRLCK` → checks lease → runs `fsck` if superblock `Errors` is set → attaches loop device (`4096` block size, `LO_FLAGS_DIRECT_IO` verified via `LOOP_GET_STATUS64` readback, `LO_FLAGS_AUTOCLEAR`) → unlocks LUKS2 mapper if `encrypted` → mounts `ext4` or `xfs` (with validated `mountOptions`) → grows filesystem if image grew → applies cgroup v2 `io.max` QoS → bind-mounts to target.
- **Read-Only Mount (`readOnlyMode: mount`, default)**: Acquires `F_RDLCK` → checks lease → attaches read-only loop device → mounts `ext4` (`ro,noload,noatime`) or `xfs` → read-only bind-mount to target.
- **Read-Only Raw (`readOnlyMode: raw`)**: Acquires `F_RDLCK` → checks lease → binds a read-only, buffered loop device without autoclear (it only holds the lock; nothing mounts it) → read-only bind-mounts the volume directory itself (exposing `disk.img` as a file). Designed for unprivileged userspace `ext4` readers such as `devbox-commit`.

The superblock is read only after the lock is taken, and before any new publish the node re-checks that the pool is on a shared filesystem. The node accepts unknown volume-context keys (a newer controller during a rolling upgrade); the controller still rejects unknown StorageClass parameters.

## 5. Controller HA, Topology, Capacity & Live Freeze

- **Controller High Availability**: Runs 2 replicas (`controller.replicas: 2`) with `RollingUpdate` strategy, soft `podAntiAffinity`, `PodDisruptionBudget` (`minAvailable: 1`), and leader election across `csi-provisioner`, `csi-resizer`, and `csi-snapshotter`.
- **Topology & Storage Capacity**: When `--enable-topology=true` (default), `IdentityServer` advertises `VOLUME_ACCESSIBILITY_CONSTRAINTS` and volumes/nodes use `<driverName>/pool-<pool>` topology keys (compatible with `volumeBindingMode: WaitForFirstConsumer`). With `storageCapacity: true`, `csi-provisioner --enable-capacity` publishes `CSIStorageCapacity` objects bounded by `--pool-reserve-percent` and `--overprovision-ratio`.
- **Automatic Host-Side Live Freeze (`allowLiveCopy` / `allowLiveClone`)**: Snapshots and clones of a mounted read-write volume are refused unless `allowLiveCopy` (on `VolumeSnapshotClass`) or `allowLiveClone` (on `StorageClass`) is `true` (or an atomic `reflink` / `cephfs-snapdir` strategy applies). When enabled, the controller writes `freeze.req` in the volume directory; the lease-holding node plugin polls every `--freeze-poll-interval` (default `100ms`), issues `FIFREEZE`, and writes `freeze.ack`. Copy contexts are bounded by the remaining freeze deadline (`--freeze-timeout`, default `30s`) and verify `freeze.ack` has not expired (`ErrFreezeExpired`) so a stalled copy can never silently produce a torn snapshot after timeout thaw. Bandwidth can be capped with `--copy-bandwidth-limit`.
- **Controller Checks & Hardening**:
  - `CreateVolume` is idempotent only for a compatible capacity: an existing volume smaller than `required` or larger than `limit` returns `AlreadyExists`.
  - `DeleteVolume` is refused while any lock, fresh lease, or CephFS snapshot exists.
  - Every pool operation re-checks the pool filesystem and returns `FailedPrecondition` if the shared filesystem is not mounted. Expected refusals (`FailedPrecondition`, `Aborted`, `AlreadyExists`) are logged at info level.
  - Pool paths, volume/snapshot names, and backing files are validated against traversal (`..`), symlinks (`O_NOFOLLOW`), and non-regular files (FIFOs/device nodes); external tools (`mkfs.ext4`, `e2fsck`, `resize2fs`, `tune2fs`, `mkfs.xfs`, `xfs_growfs`, `xfs_repair`, `xfs_admin`, `cryptsetup`) are allowlisted, bounded by timeout, and terminated with `--`. Per-volume/snapshot striped locks allow concurrent operations across distinct volumes without global mutex serialization or AB-BA clone/snapshot deadlocks.

## 6. Observability

Controller and node driver pods expose Prometheus `/metrics` (default port `9809`, `--metrics-addr=:9809`) and `/healthz` from an isolated `prometheus.Registry`, exposed through ClusterIP Services (`<release>-controller-metrics`, `<release>-node-metrics`) and an optional `monitoring.coreos.com/v1` `ServiceMonitor`. Metric families include `loop_csi_rpc_requests_total`, `loop_csi_rpc_duration_seconds`, `loop_csi_pool_bytes_total`, `loop_csi_pool_bytes_available`, `loop_csi_pool_usable`, `loop_csi_node_published_volumes`, `loop_csi_node_abnormal_volumes`, `loop_csi_node_lease_max_age_seconds`, `loop_csi_lease_renewal_failures_total`, `loop_csi_lock_conflicts_total`, `loop_csi_fsck_runs_total`, `loop_csi_trim_runs_total`, `loop_csi_trim_reclaimed_bytes_total`, `loop_csi_trim_duration_seconds`, `loop_csi_snapshot_operations_total`, `loop_csi_snapshot_duration_seconds`, `loop_csi_freeze_operations_total`, `loop_csi_freeze_duration_seconds`, and `loop_csi_orphan_files_cleaned_total`.

## 7. Storage Backend Compatibility Matrix

| Feature | IBM Storage Scale (GPFS) | VAST Data (NFS) | CephFS (`ceph.ko`) |
| --- | --- | --- | --- |
| **`directIO`** | **Must use `"off"` (or `preferred`)**: `statfs(0x47504653)` guard blocks `O_DIRECT` / `LO_FLAGS_DIRECT_IO` to prevent `mmfs26` `dioRdWr` NULL dereference when loop `kworker` (`current->mm == NULL`) issues async DIO. Verify kernel is unaffected by IBM APAR `IJ60020`. | `required` supported (`DIO=1` verified on VAST NFSv3; `nfsvers=4.1/4.2` + `hard` recommended for production). | `required` / `preferred` supported with kernel client. |
| **Cross-node OFD Lock** | Verified (GPFS distributed token locks + 45s lease). | Verified (do not use `nolock`). | MDS session locks. |
| **`FITRIM` Reclamation** | Verified (`FALLOC_FL_PUNCH_HOLE` reclaims freed blocks on unmount). | NFSv3 / v4.1 do not reclaim; NFSv4.2 depends on server `DEALLOCATE`. | Supported (RADOS object punch). |
| **Snapshot Strategy** | `auto` / `copy` (automatic controller-coordinated `FIFREEZE`/`FITHAW` for live volumes). | `auto` (`reflink` on NFSv4.2 `CLONE`, else sparse `copy`). | `cephfs-snapdir` (`.snap/<name>`). |
