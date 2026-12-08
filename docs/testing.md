# Testing loop-csi

## Test layers

| Layer | Command | What it covers |
| --- | --- | --- |
| Unit | `make test` (`go test -race ./...`) | Controller and node logic against a fake host and fake loop devices (fencing, idempotency, recovery after plugin restart, heartbeat shutdown order, readers vs writers, pool guard, topology, capacity, QoS, LUKS2, metrics, volume stats, sharded layout and legacy fallback, keyset pagination, node lease and inbox, GC leader, orphan ephemeral GC, template images, in-process ext4 UUID/MMP rewrite). Fuzzers: `FuzzParseVolumeID`, `FuzzParseMountInfo`, `FuzzReadFSUUID`, `FuzzBuildResizedDMTable`. |
| Kernel E2E | `make test-e2e-linux` | Real loop devices, `ext4`/`xfs`, `metadata_csum_seed` + MMP, `FIFREEZE`/`FITRIM`, OFD locks, raw block (`KeepBound`), LUKS2 (`cryptsetup` + `dmsetup` resize), mount options/`bytesPerInode`, periodic online `FITRIM`, early freeze expiry, live-snapshot UUID regen for ext4 (in process, `e2fsck -fn` clean) and XFS (dirty log, `uuid.pending`), template volumes with unique UUIDs, the event-driven mount table cache, `openat2` symlink refusal, and `inspect --clean-temp`, in a privileged container. |
| Cluster | `hack/loop-csi-cluster-verify.sh` | Two nodes on a real shared filesystem: functional, fencing and security checks (below). |
| Scale | `go test -run Scale -bench Scale ./internal/driver` | 10^6-volume `ListVolumes` page and index insert, node agent tick with 10^4 volumes, 10^4-line mount table parse, and a check that a renewal writes only the node lease. |
| Performance | `hack/loop-csi-bench.sh` | fio and a small-file workload on loop-csi against the filesystem's own CSI driver on the same node. |

## Cluster verification

`hack/loop-csi-cluster-verify.sh` deploys the chart into a scratch namespace and runs:

- **Functional**: T1 provision, T2 write, T3 online expansion, T5 snapshot and restore with a content digest, T6 cross-node takeover, T7 trim on unmount.
- **Fencing**: T4 second writer refused, S3 read-only publish refused while a writer runs, R2 writer refused while readers exist, S5/R3 fences survive a node plugin restart (read-write and raw), S2 static volume claim kept alive by the renewed node lease, plus the node's control inbox.
- **Readers**: R1 concurrent read-only mounts on two nodes, R2 snapshot and clone allowed while readers exist, R3 raw publish readable from userspace (`debugfs`) and not writable.
- **Security**: S1 workload pods see no loop devices and cannot mount, S4 snapshots of mounted volumes refused without `allowLiveCopy`, S6 a pool on the node's local disk and an unknown StorageClass parameter refused, S7 RBAC (controller cannot read secrets or create pods, node plugin has no API access), no container restarts.
- **fsGroup**: R3 an unprivileged pod with `fsGroup` writes the volume.
- **v0.2.0 features**: V1 Prometheus `/metrics` services and scrapes, V2 `bytesPerInode` + allowlisted `mountOptions` (and invalid option rejection), V3 `CSINode` capacity + topology + `CSIStorageCapacity` + `WaitForFirstConsumer`, V4 HA controller failover + `PodDisruptionBudget`, V5 periodic online `FITRIM` space reclamation, V6 `loop-csi inspect --json` & `--clean-temp`, V7 online `allowLiveClone`, V8 `xfs` + online `xfs_growfs` + concurrent RW/`nouuid` RO clones, V9 raw `Block` volumes + online resize + cross-node fencing, V10 CSI inline ephemeral + generic ephemeral volumes, V11 LUKS2 encrypted volumes + online resize + cross-node move, V12 cgroup v2 `io.max` QoS / graceful fallback.
- **v1.0 features**: V13 live-snapshot restore for `ext4` and `xfs` mounted read-write next to its still-mounted source with its own filesystem UUID, provisioned within 40 s (no MMP stall); V14 volumes cloned from a cached template image, each with a unique UUID; zero driver container restarts across the suite. Pool paths follow the sharded v1 layout, and the suite can run next to an installed release (`DRIVER`, `POOL_DIR`).

Results on a Kubernetes 1.32 cluster (Ubuntu 22.04, kernel 5.15) with two nodes:

| Version | Pool | directIO | Result |
| --- | --- | --- | --- |
| v1.0 | IBM Storage Scale (GPFS) | `off` | 76/76 passed (ext4 & xfs live-snapshot restores in 3s each, template clones, node lease & inbox; V12 note: cgroup v2 `io` controller not delegated to pod cgroups; graceful fallback verified) |
| v0.2.0 | IBM Storage Scale (GPFS) | `off` | 71/71 passed (V12 note: cgroup v2 `io` controller not delegated to pod cgroups; graceful fallback verified) |
| v0.1.0 | IBM Storage Scale (GPFS) | `off` | 36/36 passed |
| v0.1.0 | VAST NFSv3 (`nconnect=16`) | `required` | 35/35 passed; T7 noted: NFSv3 cannot punch holes, so trim does not return space |

## Performance

`hack/loop-csi-bench.sh`, one node, 20Gi volumes, fio libaio with `direct=1` inside the pod, 4 GiB sequential files, 4k random I/O with 4 jobs × qd32 for 30s, and 20,000 4 KiB files in 100 directories.

### VAST NFSv3 (`directIO: required`)

| test | loop-csi | VAST CSI | loop/native |
| --- | --- | --- | --- |
| seq write 1M | 1,732 MiB/s | 1,614 MiB/s | 1.07x |
| seq read 1M | 1,025 MiB/s | 1,764 MiB/s | 0.58x |
| rand write 4k | 4,901 IOPS | 5,158 IOPS | 0.95x |
| rand read 4k | 5,161 IOPS | 5,048 IOPS | 1.02x |
| create 20k files | 2,720 files/s | 220 files/s | 12.4x |
| stat 20k files | 118,160 files/s | 19,298 files/s | 6.1x |
| delete 20k files | 35,364 files/s | 447 files/s | 79.2x |

### IBM Storage Scale (`directIO: off`)

| test | loop-csi | GPFS CSI | loop/native |
| --- | --- | --- | --- |
| seq write 1M | 451 MiB/s | 194 MiB/s | 2.33x |
| seq read 1M | 2,262 MiB/s | 3,664 MiB/s | 0.62x |
| rand write 4k | 5,930 IOPS | 13,626 IOPS | 0.44x |
| rand read 4k | 1,260 IOPS | 47,221 IOPS | 0.03x |
| create 20k files | 5,930 files/s | 521 files/s | 11.4x |
| stat 20k files | 123,865 files/s | 66,471 files/s | 1.9x |
| delete 20k files | 54,901 files/s | 1,387 files/s | 39.6x |

Reading the numbers:

- Small-file metadata is 6-80x faster on both filesystems: creates, stats and deletes are local ext4 operations instead of round trips to the shared filesystem's metadata service. This is the workload loop-csi is for (root disks, build trees, package caches).
- With direct I/O (VAST) the data path is close to the native driver except for large sequential reads, where the loop device adds a hop.
- On Storage Scale the loop device must run without direct I/O (the `mmfs26` `dioRdWr` panic guard), and a buffered loop device serves its requests one at a time. Random reads therefore run at the filesystem's single-queue rate: a raw buffered loop device over a GPFS file measured 1,101 IOPS at qd32, the same as GPFS itself at qd1 (1,272 IOPS). Use loop-csi on Storage Scale for metadata-heavy volumes, not for random-read-heavy datasets.
