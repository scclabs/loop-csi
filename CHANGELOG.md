# Changelog

All notable changes to `loop-csi` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-20

### Added

- **Kubernetes RWX PVC-backed storage pools & `pool-mounter` anchor (`pools[].pvc`, `loop-csi pool-mounter`)** ([#15](https://github.com/scclabs/loop-csi/pull/15), [#19](https://github.com/scclabs/loop-csi/pull/19)):
  - Supports deploying `loop-csi` over any existing kernel shared-filesystem CSI StorageClass (IBM Storage Scale / GPFS, VAST NFS, CephFS, Lustre) without host `/etc/fstab` configuration.
  - Runs a lightweight per-pool anchor DaemonSet (`<fullname>-pool-mounter-<pool>`) that validates shared-FS magic, bind-mounts (`MS_BIND` + `MS_PRIVATE`) the backing RWX PVC onto `<poolMounter.hostRoot>/<pool>`, preserves host mounts across `SIGTERM`/`SIGKILL` and upgrades, and self-heals external unmounts via `/healthz`/`/readyz` watch loops.
  - Added `--pool-wait-timeout` and `--wait-pool` so cold-starting nodes wait only for configured PVC-backed pools before initial CSI topology registration, while skipping wait on restarts with active recovered volumes (`ActiveVolumeCount() > 0`).
  - Added `keepOnUninstall: true` (`helm.sh/resource-policy: keep`), `existingClaim` reuse, mixed `path`/`pvc` pools, and `poolMounter.image.tag` pinning.
- **Zero-downtime NBD durability, write-coalescer modes & preallocation (`pkg/nbddev`, `internal/driver`, `charts/loop-csi`)** ([#16](https://github.com/scclabs/loop-csi/pull/16), [#18](https://github.com/scclabs/loop-csi/pull/18)):
  - Added StorageClass parameter `writeCoalesce` (`auto` | `sync` | `off`), including zero-unpersisted-ACK group-commit (`sync`) and strict direct pass-through (`off`), plus node-wide dirty memory budget `--nbd-coalesce-memory-limit` (`nbd.coalesceMemoryLimit`, default `128Mi`).
  - Added StorageClass parameter `preallocate` (`true` | `false`) to preallocate full `disk.img` blocks via `fallocate` on create and online expand with capacity-accounting integration.
  - Added `--nbd-dead-conn-timeout` (auto-derived `min(60s, 2/3 * leaseTTL)`), `--nbd-request-timeout` (raised default to `120s`), and `--nbd-require-netlink` (`nbd.requireNetlink`, with Helm guard requiring `node.hostNetwork: true`).
  - Added transparent `ESTALE` backing-file reopen (`fdRef` + `ReopenBacking`), transient write retries (`EINTR`/`EAGAIN`/`ESTALE`), `failedBlks` stale-read protection, graceful `SHUT_RD` half-close drain, and concurrent `Manager.Close()`.
- **Active self-fencing, soft-delete `.trash` recovery & Prometheus alerting** ([#16](https://github.com/scclabs/loop-csi/pull/16), [#18](https://github.com/scclabs/loop-csi/pull/18)):
  - Added `--self-fence` (`selfFence: true` default) with per-pool isolated renewal/inbox workers and a monotonic local watchdog that actively fences local RW volumes (`FenceNBD` / `MS_REMOUNT|MS_RDONLY` + `BLKROSET`) before `leaseTTL` (raised default `90s`) expires, evaluated against shared-FS server mtime (`poolServerNow`) to eliminate NTP skew.
  - Added `--trash-retention` (`trashRetention`) soft-delete into `<pool>/.trash/`, controller GC expiration purging (even when `--orphan-cleanup-interval=0`), and `loop-csi inspect --restore-trash <pool>/<entry>` CLI restoration with automatic zombie lease stripping.
  - Added `PrometheusRule` Helm template (`metrics.prometheusRule.enabled`, covering `LoopCSINodeSelfFenced`, `LoopCSINodeFSShutdown`, `LoopCSINodeAbnormalVolumes`, `LoopCSINodeLeaseAgeHigh`, `LoopCSILeaseRenewalFailing`, `LoopCSIPoolUnusable`, `LoopCSIPoolLowSpace` gated on `loop_csi_pool_usable == 1`, and `LoopCSIFsckFailed`) and XFS forced-shutdown detection (`CheckFSHealth`).
- **Comprehensive Linux kernel, NBD wire-protocol & multi-node cluster E2E suites** ([#17](https://github.com/scclabs/loop-csi/pull/17), [#19](https://github.com/scclabs/loop-csi/pull/19)):
  - Added `pkg/nbddev/nbddev_wire_e2e_linux_test.go` and `internal/driver/e2e_suite_hardening_{positive,faults}_linux_test.go` covering real `AF_UNIX` NBD wire protocol, `preallocate`, `.trash` restore & GC, compiled `pool-mounter` & cold-start/restart recovery, LUKS2 `.fs.initialized` guard, self-fencing, cross-controller locks, and `SIGKILL` recovery.
  - Extended `hack/loop-csi-cluster-verify.sh` with `V16` (`VERIFY_V04=1`, `VERIFY_PVC_POOL_SC`) covering PVC `pool-mounter`, `writeCoalesce=sync|off`, `preallocate=true`, `SINGLE_NODE_MULTI_WRITER`, `ReadWriteOncePod`, fail-closed raw block live snapshots, `.trash` restore, `PrometheusRule`, and `barrier=0` rejection.

### Changed & Hardened

- **Data-plane, node recovery & LUKS2 safety** ([#16](https://github.com/scclabs/loop-csi/pull/16), [#18](https://github.com/scclabs/loop-csi/pull/18), [#19](https://github.com/scclabs/loop-csi/pull/19)):
  - Snapshot-based write-coalescer `flushAll` (prevents livelock under continuous writers), `asyncAcked`-gated error latching, omitted size attributes on NBD reconnect (avoids `blk_mq_freeze_queue` deadlock), serialized reserved vs. non-reserved NBD attach, and forced disconnect on fenced sessions during `Close()`.
  - Added LUKS2 `.fs.initialized` marker refusing destructive re-`mkfs` (`codes.DataLoss`), passphrase verification on republish, fail-closed corrupt `volume.json` and bidirectional Block/FS mismatch checks, persisted `SelfFenced` state across restarts, and `SINGLE_NODE_MULTI_WRITER` capability advertisement on both controller and node servers.
  - Moved `WaitForPools` after `node.Start()` and skipped waiting whenever active volumes are recovered on restart, preventing degraded secondary pools from stalling NBD reconnects or triggering false self-fencing during rolling upgrades ([#19](https://github.com/scclabs/loop-csi/pull/19)).
  - Wired `NodeServer.Healthy()` into CSI `Probe()`, prioritized concurrent NBD recovery first in `NodeServer.Start()`, and skipped waiting on in-flight periodic `FITRIM` during `NodeServer.Close()`.
- **Controller durability, concurrency & Helm chart edge cases** ([#16](https://github.com/scclabs/loop-csi/pull/16), [#18](https://github.com/scclabs/loop-csi/pull/18)):
  - Added parent-directory `syncDir` after atomic renames, `.meta.lock` & snapshot `F_RDLCK`/`F_WRLCK` locks, `.create.lock` checks in `DeleteVolume`/`DeleteSnapshot`, fail-closed live copy & raw-block protection (`allowUnfrozenLiveCopy` opt-in), and removal of unsafe ext4 mount flags (`barrier=0`, `nobarrier`, `data=writeback`).
  - Added gRPC panic recovery in `logInterceptor`, pre-initialized `loop_csi_fsck_runs_total` labels on startup, timestamped `.deleting-<unixSec>-...` tombstones, `EINTR` copy retries, and Helm YAML boolean normalization (`writeCoalesce: off`, stringified booleans, empty `poolReservePercent`, `tolerations` inheritance, `leaseAgeThresholdSeconds`).
  - Bumped `charts/loop-csi/Chart.yaml` `version` and `appVersion` to `0.4.0` and refreshed `README.md` and `docs/` with GPFS / VAST / Ceph RBD / `pool-mounter` benchmark comparisons ([#15](https://github.com/scclabs/loop-csi/pull/15), [#16](https://github.com/scclabs/loop-csi/pull/16), [#18](https://github.com/scclabs/loop-csi/pull/18), [#19](https://github.com/scclabs/loop-csi/pull/19)).

### Artifacts

- **Container image** (`linux/amd64`, `linux/arm64`): `ghcr.io/scclabs/loop-csi:0.4.0`
- **Helm OCI chart**: `oci://ghcr.io/scclabs/charts/loop-csi` (`--version 0.4.0`)

---

## [0.3.0] - 2026-12-20

### Added

- **Multi-connection userspace NBD backend (`pkg/nbddev`, `ioBackend: loop | nbd | auto`)** ([#11](https://github.com/scclabs/loop-csi/pull/11)):
  - Solves the GPFS kernel `loop` `O_DIRECT` crash (`mmfs26 dioRdWr` with `current->mm == NULL`) and single-threaded buffered-loop random-read cliff by running **8 × `AF_UNIX` sockets × 16 workers** in userspace with real `O_DIRECT`, 16 MiB socket buffers, `writev`, and page-aligned `sync.Pool`.
  - Supports Linux Generic Netlink (`NBD_CMD_CONNECT` dynamic unlimited `/dev/nbdN`, `NBD_ATTR_DEAD_CONN_TIMEOUT` zero-downtime node plugin restart reconnect, and in-place `NBD_CMD_RECONFIGURE` online resize) when `node.hostNetwork: true`, with automatic fallback to `/dev/nbd0..15` ioctl mode.
  - Added StorageClass parameter `ioBackend` (`loop` | `nbd` | `auto`, where `auto` selects `nbd` on GPFS and `loop` elsewhere) and Helm values `node.hostNetwork`, `node.healthPort`, and `node.metricsPort` ([#11](https://github.com/scclabs/loop-csi/pull/11), [#12](https://github.com/scclabs/loop-csi/pull/12)).
- **GPFS 4 MiB aligned contiguous write coalescer (`pkg/nbddev/coalesce.go`)** ([#11](https://github.com/scclabs/loop-csi/pull/11)):
  - Automatically enabled for `O_DIRECT` NBD volumes on backing filesystems with block size ≥ 1 MiB, coalescing contiguous sequential writes into 4 MiB aligned `pwrite`s (bounded to `8 × 4 MiB = 32 MiB`, 30 ms idle flush) with lock-free atomic bypass for 4K random I/O and strict read-after-write / FUA / Flush / Trim coherence.
- **Extended cluster verification suite (`hack/loop-csi-cluster-verify.sh`)** ([#14](https://github.com/scclabs/loop-csi/pull/14)):
  - Added optional `TOLERATE_TAINTS`, `NODE_HOST_NETWORK`, `NODE_HEALTH_PORT`, `NODE_METRICS_PORT`, and `VERIFY_NBD=1` (`V15`) end-to-end verification covering NBD Filesystem, Raw Block, LUKS2, online expansion, zero-downtime node plugin restart reconnect under active I/O, `NodeGetVolumeStats` on raw block, `ioBackend=auto` on GPFS, and the GPFS loop `directIO=required` guard.

### Changed & Optimized

- **Kernel `loop` queue tuning** ([#11](https://github.com/scclabs/loop-csi/pull/11)): Reuse `/dev/loop-control` fd across attach retries and configure `/sys/block/loopN/queue/{nomerges=0, wbt_lat_usec=0, nr_requests=256}` on RW attach.
- **Control-plane & node-plane scale optimizations** ([#11](https://github.com/scclabs/loop-csi/pull/11)):
  - 16-worker parallel L0 shard scanning, lock-free singleflight pool index refresh, and per-request node lease caching.
  - Zero-alloc `PollFd` in `mountTableCache` with `MountState` fast path, 30× fewer idle per-volume heartbeat wakeups, cached `poolRoot`, deduplicated template-clone `fsync`, and 16 MiB `copy_file_range` chunks.
- **Helm Chart metadata & documentation** ([#11](https://github.com/scclabs/loop-csi/pull/11), [#14](https://github.com/scclabs/loop-csi/pull/14)): Updated `charts/loop-csi/Chart.yaml` to `0.3.0` (`appVersion: "0.3.0"`) and refreshed `README.md` and `docs/` with full GPFS / `loop-csi` / Ceph RBD / VAST Block benchmark comparisons and architecture diagrams.

### Fixed & Hardened

- **NBD & Loop data-plane safety** ([#12](https://github.com/scclabs/loop-csi/pull/12), [#13](https://github.com/scclabs/loop-csi/pull/13)):
  - Fixed NBD detach shutdown ordering so disconnect and worker drain complete before coalescer flush and `fdatasync`; latched async writeback errors for `NBD_CMD_FLUSH` and propagated `flushOp` errors to waiters.
  - Separated `NBD_CMD_TRIM` and `NBD_CMD_WRITE_ZEROES` (`FALLOC_FL_ZERO_RANGE` for `NO_HOLE`, zero-`pwrite` fallback, `FUA` honoring, and range validation).
  - Eliminated FD-reuse and concurrent `Attach`/`Reconnect`/`Detach`/`Resize` races; pinned ioctl setup with `LockOSThread` and acquired `NBD_SET_SOCK[0]` before device configuration; enforced `/sys/block/nbdN/backend` ownership matching and `binary.NativeEndian` netlink serialization with alt-arch ioctl definitions.
  - Hardened loop device rdev verification (`loop.max_part`), missing container `/dev/loopN` node recreation, and fail-closed `openMountRoot` device-ID validation.
- **Control-plane locking, safe deletion & CSI compliance** ([#12](https://github.com/scclabs/loop-csi/pull/12), [#13](https://github.com/scclabs/loop-csi/pull/13)):
  - Added cross-replica `.create.lock` OFD locking in `CreateVolume`/`createFileSnapshot`, shared OFD lock + lease re-verification in offline `cloneVolume`/`createFileSnapshot`, and atomic tombstone deletion (`removeLockedVolumeDir`) in `DeleteVolume` and `CleanOrphanEphemeral`.
  - Fixed sharded metadata `NotFound` guards, `nameIndex` generation counter & delta tracking, freeze watcher mutex scoping (preventing shared-FS stalls from blocking `forceThawTimeout`), `ListSnapshots` pagination boundary, `ValidateVolumeCapabilities`/`GetCapacity`/`ControllerExpandVolume` input validation, and inherited XFS mount flag re-validation.
- **Node recovery, LUKS2 data-loss prevention & Raw Block stats** ([#12](https://github.com/scclabs/loop-csi/pull/12), [#13](https://github.com/scclabs/loop-csi/pull/13)):
  - Resolved kubelet's global block map path (`.../volumeDevices/<vol>/dev/<podUID>`) back to the published target in `NodeGetVolumeStats` via `os.SameFile`, fixing `NotFound` errors on real Kubernetes `volumeMode: Block` volumes.
  - Added `TearingDown` crash-safe rollback persistence, `readOnly` support in `CryptManager.Open` (`--readonly`), `isImageHeaderZero` guard refusing destructive `luksFormat` on non-zero images, direct formatting after fresh `luksFormat` (eliminating ciphertext magic collision), `nbdReconnectFailed` observability in `NodeGetVolumeStats`/metrics, 5s `mountTableMaxAge` TTL refresh (`emergency_ro` aware), and graceful shutdown coordination.
- **Helm Chart, Dockerfile & release pipeline** ([#12](https://github.com/scclabs/loop-csi/pull/12), [#13](https://github.com/scclabs/loop-csi/pull/13)):
  - Prevented Go template scientific notation on large numeric values (`loop-csi.numOrStr`), enforced strict `loop-csi.boolParam`, fixed `image.tag` stringification, fixed `node.updateStrategy: {type: OnDelete}` rendering, passed `--lease-interval` to controller, tightened controller RBAC, installed `/usr/local/bin/loop-csi` + `dmsetup` in Dockerfile, and hardened `.github/workflows/release.yml` tag checkout and packaging.

### Artifacts

- **Container image** (`linux/amd64`, `linux/arm64`): `ghcr.io/scclabs/loop-csi:0.3.0`
- **Helm OCI chart**: `oci://ghcr.io/scclabs/charts/loop-csi` (`--version 0.3.0`)

---

## [0.2.2] - 2026-12-16

- Atomic read-only bind mounts via `open_tree` + `mount_setattr` + `move_mount`, cgroup v2 `kernfs` read fix, `STATX_ATTR_MOUNT_ROOT` and GPFS `O_DIRECT` guards, LUKS2/freeze/CSI hardening, read-only unpublish OFD lock drain, expand capacity limit check, and 24 real-kernel Linux E2E suites ([#9](https://github.com/scclabs/loop-csi/pull/9), [#10](https://github.com/scclabs/loop-csi/pull/10)).

## [0.2.1] - 2026-12-10

- Security hardening for block/clone isolation, ephemeral volume caps, freeze recovery, raw bind mounts, QoS, and node DaemonSet (`LCSI-01..06`) ([#8](https://github.com/scclabs/loop-csi/pull/8)).

## [0.2.0] - 2026-12-09

- Multi-FS (`ext4`/`xfs`), Raw Block volumes, LUKS2 encryption, cgroup v2 QoS, Prometheus metrics, HA controller + PDB, 256×256 sharded layout, per-node aggregated leases, template clones, and Chinese documentation ([#4](https://github.com/scclabs/loop-csi/pull/4), [#5](https://github.com/scclabs/loop-csi/pull/5), [#6](https://github.com/scclabs/loop-csi/pull/6), [#7](https://github.com/scclabs/loop-csi/pull/7)).

## [0.1.1] - 2026-12-05

- Documentation audit, security hardening, and scale/performance optimizations ([#3](https://github.com/scclabs/loop-csi/pull/3)).

## [0.1.0] - 2026-12-05

- Initial standalone release of `loop-csi` with host-side `FIFREEZE`/`FITHAW` live snapshot coordination ([#1](https://github.com/scclabs/loop-csi/pull/1), [#2](https://github.com/scclabs/loop-csi/pull/2)).

[0.4.0]: https://github.com/scclabs/loop-csi/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/scclabs/loop-csi/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/scclabs/loop-csi/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/scclabs/loop-csi/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/scclabs/loop-csi/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/scclabs/loop-csi/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/scclabs/loop-csi/releases/tag/v0.1.0
