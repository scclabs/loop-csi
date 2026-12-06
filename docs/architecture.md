# loop-csi Architecture & Storage Backend Guide

`loop-csi` (`loop.csi.scclabs.dev`) turns a directory on a shared parallel filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**) into a standard Kubernetes `ReadWriteOnce` block-emulated `ext4` CSI storage class.

## 1. Pool On-Disk Layout

Every configured pool (`--pool=<name>=<path>`) must be mounted at the exact same path on the controller Deployment and on every node DaemonSet host:

```text
<pool_root>/
├── <pvc-volume-name>/
│   ├── disk.img          # Sparse ext4 image (4 KiB blocks, F_OFD_SETLK lock target)
│   ├── disk.img.lease    # Atomic JSON heartbeat lease (node, bootID, volumeID, device, acquired, heartbeat)
│   ├── volume.json       # Creation metadata (capacityBytes, copyMethod, source)
│   └── .snap/<snap>/     # (cephfs-snapdir strategy only) CephFS instant snapshot view
└── .snapshots/
    └── <snap-name>/
        ├── disk.img      # (reflink/copy strategy) snapshot image
        └── meta.json
```

## 2. Three-Layer Single-Writer Fencing

Because the underlying pool is `ReadWriteMany`, `loop-csi` enforces single-writer exclusivity at three independent layers:

1. **OFD Lock on `disk.img` (`F_OFD_SETLK`)**: `NodePublishVolume` acquires `F_WRLCK` (or `F_RDLCK` for read-only) on the open file description of `disk.img` and hands that locked fd directly to the Linux `loop` driver (`LOOP_CONFIGURE`). Because OFD locks are bound to the kernel `struct file` rather than process PID, the cross-node lock remains held across `loop-csi` DaemonSet restarts and releases automatically via `LO_FLAGS_AUTOCLEAR` on unmount. Raw read-only publishes have no mount to keep the device open, so their loop device is bound without autoclear and detached explicitly on unpublish.
2. **Heartbeat Lease (`disk.img.lease`)**: Renewed atomically every `leaseInterval` (default `10s`) with `leaseTTL` (default `45s`). Blocks concurrent writers or readers even if the underlying storage protocol drops lock state on server failover. Requires NTP/chrony clock sync across nodes. Unpublish stops the heartbeat goroutine and waits for it before removing the lease, so a late renewal cannot recreate it. When renewals keep failing for longer than `leaseTTL`, `NodeGetVolumeStats` reports the volume abnormal. The recorded `bootID` is for operators only.
3. **`ext4` Multi-Mount Protection (`mmp`)**: Enabled by default (`mkfs.ext4 -O mmp -E mmp_update_interval=5`, configurable via `mmp: "false"`).

## 3. Publish Modes (`Publish-Only` CSI Node)

`NodeGetCapabilities` intentionally omits `STAGE_UNSTAGE_VOLUME` because kubelet does not pass `readonly` to `NodeStageVolume`. `NodePublishVolume` routes each publish cleanly:

- **Read-Write (`ModeReadWrite`)**: Acquires `F_WRLCK` → checks lease → runs `e2fsck -p` if superblock `Errors` is set → attaches loop device (`4096` block size, `LO_FLAGS_DIRECT_IO` verified via `LOOP_GET_STATUS64` readback, `LO_FLAGS_AUTOCLEAR`) → mounts `ext4` (`noatime,errors=remount-ro,noinit_itable`) → grows filesystem via `resize2fs` if image grew → bind-mounts to target.
- **Read-Only Mount (`readOnlyMode: mount`, default)**: Acquires `F_RDLCK` → checks lease → attaches read-only loop device → mounts `ext4` with `ro,noload,noatime` → read-only bind-mount to target.
- **Read-Only Raw (`readOnlyMode: raw`)**: Acquires `F_RDLCK` → checks lease → binds a read-only, buffered loop device without autoclear (it only holds the lock; nothing mounts it) → read-only bind-mounts the volume directory itself (exposing `disk.img` as a file). Designed for unprivileged userspace `ext4` readers such as `devbox-commit`.

The superblock is read only after the lock is taken, and before any new publish the node re-checks that the pool is on a shared filesystem. The node accepts unknown volume-context keys (a newer controller during a rolling upgrade); the controller still rejects unknown StorageClass parameters.

## 3a. Controller Checks

- `CreateVolume` is idempotent only for a compatible capacity: an existing volume smaller than `required` or larger than `limit` returns `AlreadyExists`.
- Snapshots and clones are refused only while the source is mounted read-write (exclusive lock or a fresh foreign lease), unless `allowLiveCopy` is set. Read-only `mount`/`raw` readers hold a shared lock and do not block copies.
- `DeleteVolume` is refused while any lock or fresh lease exists.
- Every pool operation (`CreateVolume`, `DeleteVolume`, `ControllerExpandVolume`, `ValidateVolumeCapabilities`, `CreateSnapshot`, `DeleteSnapshot`) re-checks the pool filesystem and returns `FailedPrecondition` if the shared filesystem is not mounted. Expected refusals (`FailedPrecondition`, `Aborted`, `AlreadyExists`) are logged at info level.
- Pool paths, volume/snapshot names, and backing files are validated against traversal (`..`), symlinks (`O_NOFOLLOW`), and non-regular files (FIFOs/device nodes); external `e2fsprogs` calls (`mkfs.ext4`, `e2fsck`, `resize2fs`) are allowlisted, bounded by timeout, and terminated with `--`. Per-volume/snapshot striped locks allow concurrent operations across distinct volumes without global mutex serialization or AB-BA clone/snapshot deadlocks.

## 4. Storage Backend Compatibility Matrix

| Feature | IBM Storage Scale (GPFS) | VAST Data (NFS) | CephFS (`ceph.ko`) |
| --- | --- | --- | --- |
| **`directIO`** | **Must use `"off"` (or `preferred`)**: `statfs(0x47504653)` guard blocks `O_DIRECT` / `LO_FLAGS_DIRECT_IO` to prevent `mmfs26` `dioRdWr` NULL dereference when loop `kworker` (`current->mm == NULL`) issues async DIO. Verify kernel is unaffected by IBM APAR `IJ60020`. | `required` supported (`DIO=1` verified on VAST NFSv3; `nfsvers=4.1/4.2` + `hard` recommended for production). | `required` / `preferred` supported with kernel client. |
| **Cross-node OFD Lock** | Verified (GPFS distributed token locks + 45s lease). | Verified (do not use `nolock`). | MDS session locks. |
| **`FITRIM` Reclamation** | Verified (`FALLOC_FL_PUNCH_HOLE` reclaims freed blocks on unmount). | NFSv3 / v4.1 do not reclaim; NFSv4.2 depends on server `DEALLOCATE`. | Supported (RADOS object punch). |
| **Snapshot Strategy** | `auto` / `copy` (with caller `FIFREEZE` for live volumes). | `auto` (`reflink` on NFSv4.2 `CLONE`, else sparse `copy`). | `cephfs-snapdir` (`.snap/<name>`). |
