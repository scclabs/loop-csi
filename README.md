# loop-csi

`loop-csi` (`v0.1.0`, CSI driver `loop.csi.scclabs.dev`) provisions **ReadWriteOnce** `ext4` volumes backed by sparse disk images (`disk.img`) on a shared filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**).

## Overview

In clusters with a shared parallel filesystem but without distributed block storage (or with per-node block-attach limits), stateful workloads such as DevBox root disks (`overlay` `upperdir`), databases, and build caches suffer from remote MDS small-file overhead or missing POSIX/`RENAME_WHITEOUT`/`trusted.*` xattr semantics. `loop-csi` attaches each `disk.img` on the host node via Linux loop devices inside a privileged node DaemonSet—keeping workload Pods unprivileged while delivering local `ext4` semantics, hard capacity/inode isolation, online resize, snapshots/clones, and O(1) deletion.

## Core Capabilities

- **Three-layer single-writer fencing**: Kernel `F_OFD_SETLK` (`F_WRLCK`/`F_RDLCK`) bound to the loop device fd (survives DaemonSet restarts), atomic heartbeat lease (`disk.img.lease`, default 10s/45s), and `ext4` Multi-Mount Protection (`mmp`).
- **Direct I/O & GPFS safety guard**: Enforces 4 KiB logical block size and `LO_FLAGS_DIRECT_IO` readback (`directIO: required | preferred | "off"`), with `statfs(0x47504653)` guard preventing `mmfs26` `dioRdWr` kernel panic on GPFS.
- **Read-only publish modes (`readOnlyMode`)**: `mount` (read-only `ext4` loop mount) and `raw` (read-only bind-mount under `F_RDLCK` for unprivileged userspace `ext4` readers like `devbox-commit`).
- **Pool guard & health monitoring**: Refuses unshared local-disk pools via `statfs` magic check, reports read-write remount-ro / expired leases via volume stats, and runs `livenessprobe` sidecars.
- **Snapshots, clones & reclaim**: Supports `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, `cephfs-snapdir`, and batched `FITRIM` on unmount.

## Quick Start

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --version 0.1.0 \
  --namespace loop-csi-system --create-namespace \
  --set pools[0].name=vast \
  --set pools[0].path=/mnt/vast/loop-csi \
  --set storageClasses[0].name=shared-loop-vast \
  --set storageClasses[0].pool=vast
```

> **IBM Storage Scale (GPFS)**: Set `directIO: "off"` (or `preferred`) on GPFS pools and verify your host kernel is not affected by IBM APAR `IJ60020`. See [docs/deployment.md](docs/deployment.md) for `values.yaml` examples.

## Documentation

| Document | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Pool on-disk layout, three-layer fencing, publish modes, controller checks, and backend compatibility matrix |
| [docs/deployment.md](docs/deployment.md) | Helm installation, `values.yaml` example, StorageClass/SnapshotClass parameters, and GPFS notes |
| [docs/testing.md](docs/testing.md) | Unit, kernel E2E, multi-node cluster verification (`hack/loop-csi-cluster-verify.sh`), and benchmark results |
| [docs/development.md](docs/development.md) | Local `make` targets, CI checks, and release workflow |

## License

Apache License 2.0
