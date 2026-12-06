# Deployment & Configuration

## Helm Installation

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --version 0.1.0 \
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

## Key Configuration Parameters

Full defaults and comments are in [charts/loop-csi/values.yaml](../charts/loop-csi/values.yaml).

| Parameter | Default | Description |
|---|---|---|
| `pools` | `[]` | Required list of `{name, path}` directories on shared storage (`nfs`, `gpfs`, `ceph`, `lustre`), mounted at the same path on controller and all nodes |
| `allowUnsharedPools` | `false` | Allow pools on local filesystems (for tests / single-node clusters only) |
| `fsGroupPolicy` | `File` | `CSIDriver.spec.fsGroupPolicy`; `File` applies a pod's `fsGroup` to read-write volumes |
| `storageClasses[].directIO` | `required` | `required \| preferred \| "off"` (`required` is refused on GPFS by the `statfs` panic guard) |
| `storageClasses[].readOnlyMode` | `mount` | `mount` (`ro,noload,noatime` ext4 mount) or `raw` (read-only bind-mount exposing `disk.img` under `F_RDLCK`) |
| `storageClasses[].trimOnUnmount` | `true` | Run batched `FITRIM` on unmount to reclaim holes |
| `storageClasses[].trimMinLength` | `"1048576"` | Minimum contiguous free-block extent (bytes) passed to `FITRIM` |
| `storageClasses[].mmp` | `true` | Enable `ext4` Multi-Mount Protection (`mmp`) |
| `storageClasses[].reclaimPolicy` | `Delete` | Kubernetes StorageClass `reclaimPolicy` (`Delete` or `Retain`) |
| `storageClasses[].isDefaultClass` | `false` | Mark this StorageClass as the cluster default |
| `snapshotClass.create` | `true` | Create a default `VolumeSnapshotClass` |
| `snapshotClass.name` | `loop-csi-snapclass` | Name of the `VolumeSnapshotClass` |
| `snapshotClass.strategy` | `auto` | `auto` (`FICLONE` reflink with sparse copy fallback), `reflink`, `copy`, or `cephfs-snapdir` |
| `snapshotClass.allowLiveCopy` | `false` | Allow snapshot/clone of an actively mounted read-write volume (controller coordinates host-side `FIFREEZE`/`FITHAW`) |
| `snapshotClass.deletionPolicy` | `Delete` | Kubernetes VolumeSnapshotClass `deletionPolicy` (`Delete` or `Retain`) |
| `leaseInterval` / `leaseTTL` | `10s` / `45s` | Heartbeat lease renewal interval and expiration TTL |
| `operationTimeout` | `600s` | Timeout passed to `csi-provisioner`, `csi-resizer`, and `csi-snapshotter` |
| `healthPort` | `9808` | HTTP `/healthz` port served by the `livenessprobe` sidecar |
| `logLevel` | `info` | Driver log level (`debug`, `info`, `warn`, `error`) |

## Behavioral Notes

- Read-only publishes (`mount` and `raw`) do not block snapshots or clones; only a read-write mount (or a fresh lease of another node) does.
- `DeleteVolume` is refused while any publish (`F_WRLCK` or `F_RDLCK` or fresh lease) exists.
