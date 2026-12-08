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

  # Read-only raw inspection capable pool (readOnlyMode: raw lets unprivileged
  # userspace readers such as backup or inspection jobs parse disk.img)
  - name: loop-vast-raw
    pool: vast
    directIO: required
    readOnlyMode: raw
    trimOnUnmount: true
    mmp: true

  # Raw block volumes (unformatted disk.img exposed as a block device)
  - name: loop-vast-block
    pool: vast
    volumeMode: block

snapshotClasses:
  - name: loop-csi-snapclass
    strategy: auto
    # Copy snapshots of read-write volumes wait until unpublished.
    allowLiveCopy: false
    deletionPolicy: Delete
    isDefaultClass: true
  # When allowLiveCopy is true, the controller automatically coordinates
  # host-side FIFREEZE/FITHAW with the lease-holding node plugin around the
  # copy (no caller freeze needed).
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
| `storageCapacity` | `true` | `CSIDriver.spec.storageCapacity`; enables `csi-provisioner --enable-capacity` and the RBAC it needs (see [Controller RBAC](#controller-rbac)) |
| `volumeLifecycleModes` | `[Persistent, Ephemeral]` | `CSIDriver.spec.volumeLifecycleModes`; supports PVCs and CSI inline ephemeral volumes |
| `enableTopology` | `true` | Passes `--enable-topology`; advertises `VOLUME_ACCESSIBILITY_CONSTRAINTS` and `<driverName>/pool-<pool>` topology (grants `nodes` read RBAC) |
| `volumeAttributesClass.enabled` | `false` | Passes `--feature-gates=VolumeAttributesClass=true` to `csi-resizer` (kept `false` by default for Kubernetes 1.32 compatibility) |
| `poolReservePercent` | `0` | Controller `--pool-reserve-percent`; percentage of pool capacity reserved from reported available capacity |
| `overprovisionRatio` | `1.0` | Controller `--overprovision-ratio`; capacity multiplier reported to scheduler/capacity tracking |

### StorageClass Parameters (`storageClasses[]`)

| Parameter | Default | Description |
|---|---|---|
| `volumeBindingMode` | `Immediate` | Kubernetes StorageClass `volumeBindingMode` (`Immediate` or `WaitForFirstConsumer`) |
| `mountOptions` | `[]` | Kubernetes StorageClass `mountOptions` list (validated against allowlists per `fsType`) |
| `fsType` | `ext4` | Filesystem created in `disk.img`: `ext4` or `xfs` |
| `volumeMode` | `filesystem` | `filesystem` or `block`; rendered as the `volumeMode` StorageClass parameter (see [Raw block volumes](#raw-block-volumes)) |
| `directIO` | `required` | `required \| preferred \| "off"` (`required` is refused on GPFS by the `statfs` panic guard) |
| `readOnlyMode` | `mount` | `mount` (`ro,noload,noatime` loop mount) or `raw` (read-only bind-mount exposing `disk.img` under `F_RDLCK`) |
| `trimOnUnmount` | `true` | Run batched `FITRIM` on unmount to reclaim holes |
| `trimMinLength` | `"1048576"` | Minimum contiguous free-block extent (bytes) passed to `FITRIM` |
| `trimInterval` | `""` | Periodic background `FITRIM` interval (e.g. `6h`); empty disables periodic trim |
| `mmp` | `true` | Enable `ext4` Multi-Mount Protection (`mmp`) |
| `bytesPerInode` | `0` | `ext4` `-i` bytes-per-inode ratio (`0` = `mkfs.ext4` default, or `4096`..`67108864`) |
| `reservedBlocksPercentage` | `0` | `ext4` `-m` reserved blocks percentage (`0`..`50`); omitted means `0` (no space reserved for root) |
| `allowLiveClone` | `false` | Allow PVC-to-PVC clone of an actively mounted RW volume using controller-coordinated `FIFREEZE`/`FITHAW` |
| `cloneStrategy` | `auto` | Clone copy strategy: `auto`, `reflink`, or `copy` |
| `encrypted` | `false` | Format and mount `disk.img` inside a LUKS2 container via `cryptsetup` |
| `nodePublishSecretName` | `""` | Sets `csi.storage.k8s.io/node-publish-secret-name` for kubelet-delivered LUKS2 passphrases |
| `nodePublishSecretNamespace` | `""` | Sets `csi.storage.k8s.io/node-publish-secret-namespace` for kubelet-delivered LUKS2 passphrases |
| `iopsLimit` / `readIopsLimit` / `writeIopsLimit` | `0` | Cgroup v2 `io.max` IOPS caps (`iopsLimit` sets both read/write unless individually overridden) |
| `bpsLimit` / `readBpsLimit` / `writeBpsLimit` | `"0"` | Cgroup v2 `io.max` bytes/sec caps (supports integer bytes or `K`/`M`/`G`/`Ki`/`Mi`/`Gi` suffixes) |
| `reclaimPolicy` | `Delete` | Kubernetes StorageClass `reclaimPolicy` (`Delete` or `Retain`) |
| `isDefaultClass` | `false` | Mark this StorageClass as the cluster default |

### SnapshotClass Parameters (`snapshotClasses[]`)

`snapshotClasses` is a list (default `[]`, so no `VolumeSnapshotClass` is created unless listed), symmetric with `storageClasses`. Each entry:

| Parameter | Default | Description |
|---|---|---|
| `name` | required | `VolumeSnapshotClass` name |
| `strategy` | `auto` | `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, or `cephfs-snapdir` |
| `allowLiveCopy` | `false` | Allow snapshot of an actively mounted read-write volume (controller coordinates automatic host-side `FIFREEZE`/`FITHAW`) |
| `deletionPolicy` | `Delete` | Kubernetes VolumeSnapshotClass `deletionPolicy` (`Delete` or `Retain`) |
| `isDefaultClass` | `false` | Sets the `snapshot.storage.k8s.io/is-default-class` annotation |

### Controller HA, Node DaemonSet, Runtime Tuning & Observability

| Parameter | Default | Description |
|---|---|---|
| `controller.replicas` | `2` | Controller Deployment replicas (`strategy` defaults to `RollingUpdate` when `> 1`, `Recreate` when `1`) |
| `controller.strategy` | `{}` | Optional Deployment `strategy` override |
| `controller.pdb` | `{enabled: true, minAvailable: 1}` | `PodDisruptionBudget` rendered when `enabled` and `controller.replicas > 1` |
| `controller.affinity` | `{}` | Defaults to soft `podAntiAffinity` across `kubernetes.io/hostname` when empty |
| `node.updateStrategy` | `RollingUpdate (maxUnavailable: 1)` | Node DaemonSet update strategy |
| `node.affinity` | `{}` | Optional node DaemonSet pod affinity |
| `sidecars.resources.defaults` | `{requests: {cpu: 10m, memory: 32Mi}}` | Resource requests/limits applied to every CSI sidecar |
| `sidecars.resources.<container-name>` | `{}` | Per-sidecar override deep-merged over `defaults`; keys are container names: `csi-provisioner`, `csi-resizer`, `csi-snapshotter`, `liveness-probe` (controller and node), `node-driver-registrar` |
| `leaseInterval` / `leaseTTL` | `10s` / `45s` | Node lease renewal interval (one write per node and pool) and the TTL after which a claim whose node lease stopped is considered dead |
| `freezeTimeout` / `freezeWait` / `freezePollInterval` | `30s` / `5s` / `100ms` | Controller freeze hold timeout (`--freeze-timeout`), ack wait (`--freeze-wait`), and node poll cadence (`--freeze-poll-interval`) |
| `copyBandwidthLimit` | `"0"` | Controller `--copy-bandwidth-limit` rate cap for copy operations (`"0"` = unlimited) |
| `orphanCleanupInterval` / `orphanMinAge` | `1h` / `1h` | Controller `--orphan-cleanup-interval` and `--orphan-min-age` for sweeping stale temp files (`.staging/` and legacy locations; only the `.gc.lock` holder runs it) |
| `orphanEphemeralGrace` | `1h` | Controller `--orphan-ephemeral-grace`: CSI ephemeral volumes of a vanished node (no lock, stale claim and node lease) are deleted after this long; negative disables |
| `imageTemplates` | `true` | Controller `--image-templates`: create empty volumes by cloning a per-pool template formatted once per filesystem/size/mkfs options (`<pool>/.templates/`) |
| `legacyFreezeWindow` | `10m` | Node `--legacy-freeze-window`: after start, also poll v0.x per-volume `freeze.req` files for this long (rolling upgrades from v0.x); negative disables |
| `maxVolumesPerNode` | `0` | Node `--max-volumes-per-node` publish limit; `0` = unlimited (also the binary default) |
| `maxConcurrentTrims` | `2` | Node `--max-concurrent-trims` concurrency limit for `FITRIM` |
| `operationTimeout` | `600s` | Timeout passed to `csi-provisioner`, `csi-resizer`, and `csi-snapshotter` |
| `healthPort` | `9808` | HTTP `/healthz` port served by the `livenessprobe` sidecar |
| `metrics.enabled` / `metrics.port` | `true` / `9809` | The binary's `--metrics-addr` defaults to `""` (metrics server disabled); when enabled the chart passes `--metrics-addr=:<port>` (`:9809`) and creates `<release>-controller-metrics` and `<release>-node-metrics` `ClusterIP` Services |
| `metrics.serviceMonitor` | `{enabled: false, interval: 30s, labels: {}}` | Creates a `monitoring.coreos.com/v1` `ServiceMonitor` when both `metrics.enabled` and `metrics.serviceMonitor.enabled` are `true` |
| `logLevel` | `info` | Driver log level (`debug`, `info`, `warn`, `error`) |

## Upgrading from v0.x

The pool layout is read in place: existing volumes, snapshots and ephemeral volumes stay where they are, and only new objects go to the sharded `volumes/`, `snapshots/` and `ephemeral/` directories. Controller and node plugins of both versions interoperate during a rolling upgrade: a v1 node keeps polling v0.x `freeze.req` files for `legacyFreezeWindow`, and a v1 controller only uses a node's inbox when that node has a live node lease.

Chart values changed shape; migrate before `helm upgrade`:

| v0.x | v1 |
| --- | --- |
| `snapshotClass: {create, name, strategy, allowLiveCopy, deletionPolicy}`, created by default as `loop-csi-snapclass` | `snapshotClasses: [{name, strategy, allowLiveCopy, deletionPolicy, isDefaultClass}]`, empty by default: add the old class as an entry or the upgrade deletes it |
| `create` keys on snapshot classes | removed: every list entry is created |
| `controller.sidecarResources.*`, `sidecarResources.*` | `sidecars.resources.defaults` and `sidecars.resources.<container-name>` |
| `maxVolumesPerNode: 128` (default) | default `0` (unlimited): set it explicitly to keep a limit |
| `reservedBlocksPercentage` documented as `5` | default `0` (what v0.x actually used) |

## Raw Block Volumes

A StorageClass with `volumeMode: block` provisions an unformatted `disk.img` (no `mkfs`, `fsType`/`mountOptions`/ext4 tuning do not apply) and only accepts PVCs with `spec.volumeMode: Block`; a `Filesystem` PVC on such a class is rejected with `InvalidArgument`. A PVC with `spec.volumeMode: Block` on a `filesystem` class is also provisioned as a raw block volume, because the requested block access type wins. Pods consume it through `volumeDevices`:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data-blk}
spec:
  storageClassName: loop-vast-block
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 10Gi}}
---
# in the Pod spec
containers:
  - name: app
    volumeDevices:
      - name: data
        devicePath: /dev/xvda
volumes:
  - name: data
    persistentVolumeClaim: {claimName: data-blk}
```

The node plugin publishes the loop device itself as the block device; single-writer fencing and online expansion apply as for filesystem volumes.

## Controller RBAC

The controller `ClusterRole` always grants what the sidecars need for PVs, PVCs, events, StorageClasses, CSINodes, VolumeAttributesClasses and VolumeSnapshots/Contents. Everything else is conditional:

| Permission | Scope | Granted when |
|---|---|---|
| `nodes` get/list/watch | ClusterRole | `enableTopology: true` or `storageCapacity: true` |
| `csistoragecapacities` get/list/watch/create/update/patch/delete | Role (release namespace) | `storageCapacity: true` |
| `pods` get, `apps` `replicasets`/`deployments`/`statefulsets` get (owner lookup for `--capacity-ownerref-level=2`) | Role (release namespace) | `storageCapacity: true` |
| `coordination.k8s.io` `leases` (sidecar leader election) | Role (release namespace) | always |

`csi-resizer` runs with `--handle-volume-inuse-error=false` (the driver supports ONLINE expansion), so it needs no cluster-wide `pods` access.

## Security & Behavioral Notes

- **Hardened controller**: Every controller container (driver and sidecars) runs with `seccompProfile: RuntimeDefault`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true` and `capabilities.drop: [ALL]`. The driver keeps UID 0 because it owns the files it creates in the root-owned pool directories; it never mounts or opens block devices. Only the node DaemonSet's driver container is privileged.

- **Zero controller Secret RBAC**: The controller `ClusterRole` never grants access to Kubernetes `secrets`. When `encrypted: true` is used, kubelet reads `csi.storage.k8s.io/node-publish-secret-name` / `node-publish-secret-namespace` and delivers the passphrase directly to `NodePublishVolume`.
- Read-only publishes (`mount` and `raw`) do not block snapshots or clones; only a read-write mount (or a fresh lease of another node) does.
- `DeleteVolume` is refused while any publish (`F_WRLCK` or `F_RDLCK` or fresh lease) exists.
