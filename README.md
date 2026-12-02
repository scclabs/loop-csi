# loop-csi

Kubernetes CSI driver (`loop.csi.scclabs.dev`) that provisions **ReadWriteOnce** `ext4` volumes backed by sparse disk images (`disk.img`) on a shared filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**).

## Why loop-csi

In clusters with a shared parallel filesystem but without distributed block storage (or with per-node block-attach limits), stateful workloads such as DevBox root disks (`overlay` `upperdir`), databases, and build caches suffer from remote MDS small-file overhead or missing POSIX/`RENAME_WHITEOUT`/`trusted.*` xattr semantics.

`loop-csi` encapsulates each PVC into a sparse `ext4` image (`<pool>/<volume>/disk.img`) and attaches it on the host node via Linux loop devices inside a privileged node DaemonSet—keeping workload Pods unprivileged while delivering local `ext4` semantics, hard capacity/inode isolation, online resize, snapshots/clones, and O(1) deletion.

## Safety & Architecture Highlights

- **Three-layer single-writer fencing**:
  1. `F_OFD_SETLK` (`F_WRLCK` / `F_RDLCK`) held directly on the `disk.img` open file description owned by the kernel loop device (survives node plugin restarts).
  2. Atomic heartbeat lease file (`disk.img.lease`, default 10s interval / 45s TTL).
  3. `ext4` Multi-Mount Protection (`mmp`, enabled by default).
- **Direct I/O verification & GPFS guard**: Enforces 4 KiB logical block size and `LO_FLAGS_DIRECT_IO` readback check (`directIO: required | preferred | "off"`), with `statfs(0x47504653)` runtime guard preventing `O_DIRECT` kernel panic (`mmfs26` `dioRdWr`) on IBM Storage Scale.
- **Configurable read-only publish (`readOnlyMode`)**:
  - `mount` (default): Attaches a read-only loop device and mounts `ext4` with `ro,noload,noatime` for general-purpose workloads.
  - `raw`: Bind-mounts the volume directory read-only under `F_RDLCK` so unprivileged userspace `ext4` readers (such as `devbox-commit`) can inspect `disk.img` without the filesystem being mounted. The `F_RDLCK` is held by a read-only loop device bound without autoclear, so it survives node plugin restarts like the other modes.
- **Pool guard**: Pools must sit on `nfs`, `gpfs`, `ceph` or `lustre` (`statfs` magic). A pool directory whose shared filesystem is not mounted is refused instead of silently putting volumes on a node's local disk (`allowUnsharedPools: true` overrides this for tests).
- **Health**: Volume stats report a read-write volume abnormal when its filesystem was remounted read-only or its lease has not been renewed within `leaseTTL`. The node `Probe` fails when `/dev/loop-control` is unusable; both pods run the `livenessprobe` sidecar.
- **Snapshots & Clones**: Supports `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, and `cephfs-snapdir` (`.snap/<name>`).
- **Space reclamation**: Batched `FITRIM` on unmount (`trimOnUnmount: true`) rather than live `-o discard`.

## Installation (Helm)

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  -f values.yaml
```

Example `values.yaml`:

```yaml
pools:
  - name: vast
    path: /mnt/vast/loop-csi

storageClasses:
  # General-purpose RWO workloads (readOnlyMode defaults to "mount")
  - name: shared-loop-vast
    pool: vast
    directIO: required
    trimOnUnmount: true
    mmp: true

  # DevBox root disks (readOnlyMode: raw lets unprivileged devbox-commit parse disk.img)
  - name: devbox-loop-vast
    pool: vast
    directIO: required
    readOnlyMode: raw
    trimOnUnmount: true
    mmp: true

snapshotClass:
  create: true
  name: loop-csi-snapclass
  strategy: auto
  # Only when the caller freezes the filesystem around CreateSnapshot.
  # Otherwise snapshots of read-write volumes wait until they are unpublished.
  allowLiveCopy: false
```

Read-only publishes (`mount` and `raw`) do not block snapshots or clones; only a read-write mount (or a fresh lease of another node) does. `DeleteVolume` is refused while any publish exists.

`fsGroupPolicy` defaults to `File`, so a pod's `fsGroup` is applied to read-write volumes.

> **IBM Storage Scale (GPFS)**: Set `directIO: "off"` (or `preferred`) on GPFS pools and verify your host kernel is not affected by IBM APAR `IJ60020`.

## Development

```bash
make test             # Unit tests with -race
make vet              # Host + GOOS=linux go vet
make lint             # golangci-lint
make build            # Static Linux binary -> bin/loop-csi
make helm-lint        # Lint and template charts/loop-csi
make test-e2e-linux   # Real Linux kernel loop E2E in privileged Docker
```

Cluster verification (`hack/loop-csi-cluster-verify.sh`), benchmarks (`hack/loop-csi-bench.sh`) and the latest results on GPFS and VAST are described in [docs/testing.md](docs/testing.md).
