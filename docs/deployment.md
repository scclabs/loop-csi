# Deployment & Configuration

## Helm Installation

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --version 0.2.0 \
  --namespace loop-csi-system --create-namespace \
  -f values.yaml
```

> **IBM Storage Scale (GPFS)**: Set `directIO: "off"` (or `preferred`) on GPFS pools and verify your host kernel is not affected by IBM APAR `IJ60020`.

## Example `values.yaml`

```yaml
pools:
  - name: vast
    path: /mnt/vast/loop-csi

storageClasses:
  # General-purpose RWO workloads (readOnlyMode defaults to "mount")
  - name: shared-loop-vast
    pool: vast
    volumeBindingMode: WaitForFirstConsumer
    fsType: ext4
    mountOptions:
      - noatime
      - discard
    directIO: required
    trimOnUnmount: true
    trimInterval: 6h
    mmp: true
    allowLiveClone: true
    cloneStrategy: auto
    iopsLimit: 5000
    bpsLimit: 200Mi

  # XFS encrypted volume using a kubelet-delivered Secret passphrase
  - name: encrypted-xfs-vast
    pool: vast
    fsType: xfs
    directIO: required
    encrypted: true
    nodePublishSecretName: loop-csi-luks-key
    nodePublishSecretNamespace: loop-csi-system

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
  # When true, the controller automatically coordinates host-side FIFREEZE/FITHAW
  # with the lease-holding node plugin around the copy (no caller freeze needed).
  # Otherwise copy snapshots of read-write volumes wait until unpublished.
  allowLiveCopy: false

snapshotClasses:
  - name: loop-csi-snapclass-live
    strategy: auto
    allowLiveCopy: true
    deletionPolicy: Delete

metrics:
  enabled: true
  port: 9809
  serviceMonitor:
    enabled: true
    interval: 30s
    labels:
      release: prometheus
```

## Key Helm Configuration Parameters

Full defaults and comments are in [charts/loop-csi/values.yaml](../charts/loop-csi/values.yaml).

### Core, Topology, Capacity & RBAC

| Parameter | Default | Description |
|---|---|---|
| `pools` | `[]` | Required list of `{name, path}` directories on shared storage (`nfs`, `gpfs`, `ceph`, `lustre`), mounted at the same path on controller and all nodes |
| `allowUnsharedPools` | `false` | Allow pools on local filesystems (for tests / single-node clusters only) |
| `fsGroupPolicy` | `File` | `CSIDriver.spec.fsGroupPolicy`; `File` applies a pod's `fsGroup` to read-write volumes |
| `podInfoOnMount` | `true` | `CSIDriver.spec.podInfoOnMount`; passes pod metadata to `NodePublishVolume` (needed for cgroup v2 QoS and ephemeral volumes) |
| `storageCapacity` | `true` | `CSIDriver.spec.storageCapacity`; enables `csi-provisioner --enable-capacity` and `CSIStorageCapacity` RBAC |
| `volumeLifecycleModes` | `[Persistent, Ephemeral]` | `CSIDriver.spec.volumeLifecycleModes`; supports PVCs and CSI inline ephemeral volumes |
| `enableTopology` | `true` | Passes `--enable-topology`; advertises `VOLUME_ACCESSIBILITY_CONSTRAINTS` and `<driverName>/pool-<pool>` topology |
| `volumeAttributesClass.enabled` | `false` | Passes `--feature-gates=VolumeAttributesClass=true` to `csi-resizer` (kept `false` by default for Kubernetes 1.32 compatibility) |
| `poolReservePercent` | `0` | Controller `--pool-reserve-percent`; percentage of pool capacity reserved from reported available capacity |
| `overprovisionRatio` | `1.0` | Controller `--overprovision-ratio`; capacity multiplier reported to scheduler/capacity tracking |

### StorageClass Parameters (`storageClasses[]`)

| Parameter | Default | Description |
|---|---|---|
| `volumeBindingMode` | `Immediate` | Kubernetes StorageClass `volumeBindingMode` (`Immediate` or `WaitForFirstConsumer`) |
| `mountOptions` | `[]` | Kubernetes StorageClass `mountOptions` list (validated against allowlists per `fsType`) |
| `fsType` | `ext4` | Filesystem created in `disk.img`: `ext4` or `xfs` |
| `directIO` | `required` | `required \| preferred \| "off"` (`required` is refused on GPFS by the `statfs` panic guard) |
| `readOnlyMode` | `mount` | `mount` (`ro,noload,noatime` loop mount) or `raw` (read-only bind-mount exposing `disk.img` under `F_RDLCK`) |
| `trimOnUnmount` | `true` | Run batched `FITRIM` on unmount to reclaim holes |
| `trimMinLength` | `"1048576"` | Minimum contiguous free-block extent (bytes) passed to `FITRIM` |
| `trimInterval` | `""` | Periodic background `FITRIM` interval (e.g. `6h`); empty disables periodic trim |
| `mmp` | `true` | Enable `ext4` Multi-Mount Protection (`mmp`) |
| `bytesPerInode` | `0` | `ext4` `-i` bytes-per-inode ratio (`0` = `mkfs.ext4` default, or `4096`..`67108864`) |
| `reservedBlocksPercentage` | `5` | `ext4` `-m` reserved blocks percentage (`0`..`50`) |
| `allowLiveClone` | `false` | Allow PVC-to-PVC clone of an actively mounted RW volume using controller-coordinated `FIFREEZE`/`FITHAW` |
| `cloneStrategy` | `auto` | Clone copy strategy: `auto`, `reflink`, or `copy` |
| `encrypted` | `false` | Format and mount `disk.img` inside a LUKS2 container via `cryptsetup` |
| `nodePublishSecretName` | `""` | Sets `csi.storage.k8s.io/node-publish-secret-name` for kubelet-delivered LUKS2 passphrases |
| `nodePublishSecretNamespace` | `""` | Sets `csi.storage.k8s.io/node-publish-secret-namespace` for kubelet-delivered LUKS2 passphrases |
| `iopsLimit` / `readIopsLimit` / `writeIopsLimit` | `0` | Cgroup v2 `io.max` IOPS caps (`iopsLimit` sets both read/write unless individually overridden) |
| `bpsLimit` / `readBpsLimit` / `writeBpsLimit` | `"0"` | Cgroup v2 `io.max` bytes/sec caps (supports integer bytes or `K`/`M`/`G`/`Ki`/`Mi`/`Gi` suffixes) |
| `reclaimPolicy` | `Delete` | Kubernetes StorageClass `reclaimPolicy` (`Delete` or `Retain`) |
| `isDefaultClass` | `false` | Mark this StorageClass as the cluster default |

### SnapshotClass Parameters (`snapshotClass` & `snapshotClasses[]`)

| Parameter | Default | Description |
|---|---|---|
| `snapshotClass.create` | `true` | Create the default `VolumeSnapshotClass` |
| `snapshotClass.name` | `loop-csi-snapclass` | Name of the default `VolumeSnapshotClass` |
| `snapshotClass.strategy` | `auto` | `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, or `cephfs-snapdir` |
| `snapshotClass.allowLiveCopy` | `false` | Allow snapshot of an actively mounted read-write volume (controller coordinates automatic host-side `FIFREEZE`/`FITHAW`) |
| `snapshotClass.deletionPolicy` | `Delete` | Kubernetes VolumeSnapshotClass `deletionPolicy` (`Delete` or `Retain`) |
| `snapshotClasses` | `[]` | Optional list of additional `VolumeSnapshotClass` entries (`name`, `strategy`, `allowLiveCopy`, `deletionPolicy`, `isDefaultClass`, `create`) |

### Controller HA, Node DaemonSet, Runtime Tuning & Observability

| Parameter | Default | Description |
|---|---|---|
| `controller.replicas` | `2` | Controller Deployment replicas (`strategy` defaults to `RollingUpdate` when `> 1`, `Recreate` when `1`) |
| `controller.strategy` | `{}` | Optional Deployment `strategy` override |
| `controller.pdb` | `{enabled: true, minAvailable: 1}` | `PodDisruptionBudget` rendered when `enabled` and `controller.replicas > 1` |
| `controller.affinity` | `{}` | Defaults to soft `podAntiAffinity` across `kubernetes.io/hostname` when empty |
| `node.updateStrategy` | `RollingUpdate (maxUnavailable: 1)` | Node DaemonSet update strategy |
| `node.affinity` | `{}` | Optional node DaemonSet pod affinity |
| `sidecars.resources` | `{defaults: {requests: {cpu: 10m, memory: 32Mi}}}` | Resource requests/limits for all CSI sidecars (supports per-sidecar keys and `controller.sidecarResources` / `sidecarResources`) |
| `leaseInterval` / `leaseTTL` | `10s` / `45s` | Heartbeat lease renewal interval and expiration TTL |
| `freezeTimeout` / `freezeWait` / `freezePollInterval` | `30s` / `5s` / `100ms` | Controller freeze hold timeout (`--freeze-timeout`), ack wait (`--freeze-wait`), and node poll cadence (`--freeze-poll-interval`) |
| `copyBandwidthLimit` | `"0"` | Controller `--copy-bandwidth-limit` rate cap for copy operations (`"0"` = unlimited) |
| `orphanCleanupInterval` / `orphanMinAge` | `1h` / `1h` | Controller `--orphan-cleanup-interval` and `--orphan-min-age` for sweeping stale temp files |
| `maxVolumesPerNode` | `128` | Node `--max-volumes-per-node` publish limit |
| `maxConcurrentTrims` | `2` | Node `--max-concurrent-trims` concurrency limit for `FITRIM` |
| `operationTimeout` | `600s` | Timeout passed to `csi-provisioner`, `csi-resizer`, and `csi-snapshotter` |
| `healthPort` | `9808` | HTTP `/healthz` port served by the `livenessprobe` sidecar |
| `metrics.enabled` / `metrics.port` | `true` / `9809` | Exposes `--metrics-addr=:9809` and creates `<release>-controller-metrics` and `<release>-node-metrics` `ClusterIP` Services |
| `metrics.serviceMonitor` | `{enabled: false, interval: 30s, labels: {}}` | Creates a `monitoring.coreos.com/v1` `ServiceMonitor` when both `metrics.enabled` and `metrics.serviceMonitor.enabled` are `true` |
| `logLevel` | `info` | Driver log level (`debug`, `info`, `warn`, `error`) |

## Security & Behavioral Notes

- **Zero controller Secret RBAC**: The controller `ClusterRole` never grants access to Kubernetes `secrets`. When `encrypted: true` is used, kubelet reads `csi.storage.k8s.io/node-publish-secret-name` / `node-publish-secret-namespace` and delivers the passphrase directly to `NodePublishVolume`.
- Read-only publishes (`mount` and `raw`) do not block snapshots or clones; only a read-write mount (or a fresh lease of another node) does.
- `DeleteVolume` is refused while any publish (`F_WRLCK` or `F_RDLCK` or fresh lease) exists.
