# loop-csi

`loop-csi` (`v0.2.0`, CSI driver `loop.csi.scclabs.dev`) provisions **ReadWriteOnce** `ext4` and `xfs` volumes backed by sparse disk images (`disk.img`) on a shared filesystem (**IBM Storage Scale / GPFS**, **VAST Data NFS**, **CephFS**).

## Overview

In clusters with a shared parallel filesystem but without distributed block storage (or with per-node block-attach limits), stateful workloads such as container sandboxes (overlayfs `upperdir`), CI/CD build caches, and embedded databases suffer from remote MDS small-file overhead or missing POSIX/`RENAME_WHITEOUT`/`trusted.*` xattr semantics. `loop-csi` attaches each `disk.img` on the host node via Linux loop devices inside a privileged node DaemonSet—keeping workload Pods unprivileged while delivering local `ext4`/`xfs` semantics, hard capacity/inode isolation, online resize, snapshots/clones, optional LUKS2 encryption, per-volume cgroup v2 QoS, and O(1) deletion.

## Core Capabilities

- **Three-layer single-writer fencing**: Kernel `F_OFD_SETLK` (`F_WRLCK`/`F_RDLCK`) bound to the loop device fd (survives DaemonSet restarts), static volume claim (`disk.img.lease`) kept alive by a single per-node pool lease (`<pool>/.nodes/<node>.lease`, default 10s/45s), and `ext4` Multi-Mount Protection (`mmp`).
- **Multi-filesystem & tuning**: Supports `ext4` (default, configurable `bytesPerInode` and `reservedBlocksPercentage`) and `xfs` (`fsType`), plus allowlisted `mountOptions` validation.
- **Direct I/O & GPFS safety guard**: Enforces 4 KiB logical block size and `LO_FLAGS_DIRECT_IO` readback (`directIO: required | preferred | "off"`), with `statfs(0x47504653)` guard preventing `mmfs26` `dioRdWr` kernel panic on GPFS.
- **Read-only publish modes (`readOnlyMode`)**: `mount` (read-only loop mount) and `raw` (read-only bind-mount under `F_RDLCK` for unprivileged userspace filesystem/image readers, e.g. offline backup, layer extraction, or integrity scanners).
- **CSI ephemeral inline volumes**: Supports `Persistent` and `Ephemeral` `volumeLifecycleModes` (`podInfoOnMount: true`) stored under `<pool>/ephemeral/<h0>/<h1>` (with orphan cleanup when a node disappears).
- **LUKS2 encryption**: Optional per-volume LUKS2 encryption (`encrypted: true`) using kubelet `node-publish-secret-*` passphrases passed directly to `NodePublishVolume`—the controller ClusterRole has zero `secrets` permissions.
- **Per-volume cgroup v2 QoS & live updates**: Enforces `iopsLimit` / `bpsLimit` (and split read/write limits) via host `/sys/fs/cgroup` `io.max`, with optional `VolumeAttributesClass` live tuning for QoS and trim settings (`attrs.json`).
- **HA controller, topology & capacity**: Runs 2 controller replicas by default with leader-elected sidecars, `PodDisruptionBudget`, soft `podAntiAffinity`, `CSIStorageCapacity` (`storageCapacity: true`), pool topology (`<driverName>/pool-<pool>`), reserve/overprovision ratios, and orphan temp-file GC.
- **Live snapshots, clones & reclaim**: Supports `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, `cephfs-snapdir`, automatic controller-coordinated host-side `FIFREEZE`/`FITHAW` for `allowLiveCopy`/`allowLiveClone`, `--copy-bandwidth-limit` pacing, and bounded-concurrency `FITRIM` on unmount or `trimInterval`.
- **Observability**: Exposes Prometheus `/metrics` (`:9809`) and `/healthz` for controller and node pods, with ClusterIP Services and optional `ServiceMonitor`.

## Quick Start

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --version 0.2.0 \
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
| [docs/architecture.md](docs/architecture.md) | Pool on-disk layout, three-layer fencing, filesystems, LUKS2, cgroup v2 QoS, live freeze, HA/topology, and backend compatibility |
| [docs/deployment.md](docs/deployment.md) | Helm installation, `values.yaml` examples, CLI flags, StorageClass/SnapshotClass parameters, metrics, and GPFS notes |
| [docs/testing.md](docs/testing.md) | Unit, kernel E2E, multi-node cluster verification (`hack/loop-csi-cluster-verify.sh`), and benchmark results |
| [docs/development.md](docs/development.md) | Local `make` targets, runtime/E2E tools, CI checks, and release workflow |
| [docs/implementation-plan.md](docs/implementation-plan.md) | v1.0 architecture blueprint: decoupling, simplification, contract alignment, scale/perf optimizations, security hardening, and bug-fix checklist |

## License

Apache License 2.0
