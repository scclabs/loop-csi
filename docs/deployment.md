# 部署与配置指南

## Helm 安装

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  -f values.yaml
```

> **IBM Storage Scale (GPFS)**：在 GPFS 存储池上请将 `directIO` 设为 `"off"`（或 `preferred`），并确认宿主机内核不受 IBM APAR `IJ60020` 影响。

## `values.yaml` 示例

```yaml
pools:
  - name: vast
    path: /mnt/vast/loop-csi

storageClasses:
  # 通用 RWO 工作负载（readOnlyMode 默认为 "mount"）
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

  # 使用 kubelet 下发 Secret 口令的 XFS 加密卷
  - name: encrypted-xfs-vast
    pool: vast
    fsType: xfs
    directIO: required
    encrypted: true
    nodePublishSecretName: loop-csi-luks-key
    nodePublishSecretNamespace: loop-csi-system

  # 支持只读原始镜像读取的存储类（readOnlyMode: raw 允许非特权用户态
  # 读取器如备份或巡检任务直接解析 disk.img）
  - name: loop-vast-raw
    pool: vast
    directIO: required
    readOnlyMode: raw
    trimOnUnmount: true
    mmp: true

  # 原始块卷（未格式化的 disk.img 作为块设备暴露）
  - name: loop-vast-block
    pool: vast
    volumeMode: block

snapshotClasses:
  - name: loop-csi-snapclass
    strategy: auto
    # 读写挂载卷的拷贝快照默认等待卸载后执行
    allowLiveCopy: false
    deletionPolicy: Delete
    isDefaultClass: true
  # 开启 allowLiveCopy 后，控制器会自动协调持锁节点插件在拷贝前后执行
  # 宿主机侧 FIFREEZE/FITHAW（无需调用方手动冻结）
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

## 核心 Helm 配置参数

完整默认值与注释请参见 [charts/loop-csi/values.yaml](../charts/loop-csi/values.yaml)。

### 核心、拓扑、容量与 RBAC

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `pools` | `[]` | 必填。共享存储（`nfs`、`gpfs`、`ceph`、`lustre`）上的 `{name, path}` 目录列表，控制器与所有节点须挂载到完全相同的路径 |
| `allowUnsharedPools` | `false` | 允许在本地文件系统上配置存储池（仅用于测试或单节点集群） |
| `fsGroupPolicy` | `File` | `CSIDriver.spec.fsGroupPolicy`；`File` 会将 Pod 的 `fsGroup` 应用到读写卷 |
| `podInfoOnMount` | `true` | `CSIDriver.spec.podInfoOnMount`；向 `NodePublishVolume` 传递 Pod 元数据（cgroup v2 QoS 与临时卷必需） |
| `storageCapacity` | `true` | `CSIDriver.spec.storageCapacity`；启用 `csi-provisioner --enable-capacity` 及所需 RBAC（参见 [控制器 RBAC](#控制器-rbac)） |
| `volumeLifecycleModes` | `[Persistent]` | `CSIDriver.spec.volumeLifecycleModes`；默认仅启用 PVC 持久卷（避免非特权 Pod 绕过 PVC `ResourceQuota`），如需 CSI 内联临时卷可设为 `[Persistent, Ephemeral]` |
| `maxEphemeralVolumeSize` | `"10Gi"` | 节点 `--max-ephemeral-volume-size`；开启 `Ephemeral` 时单卷允许的最大内联临时卷容量 |
| `enableTopology` | `true` | 传入 `--enable-topology`；声明 `VOLUME_ACCESSIBILITY_CONSTRAINTS` 与 `<driverName>/pool-<pool>` 拓扑（授予 `nodes` 只读 RBAC） |
| `volumeAttributesClass.enabled` | `false` | 向 `csi-resizer` 传入 `--feature-gates=VolumeAttributesClass=true`（默认 `false` 以保持广泛集群兼容性） |
| `poolReservePercent` | `0` | 控制器与节点 `--pool-reserve-percent`；从上报可用容量中扣除的预留百分比，同时用于建卷、扩容及临时卷的容量水位保护 |
| `overprovisionRatio` | `1.0` | 控制器 `--overprovision-ratio`；向调度器与容量追踪上报的容量超售系数 |

### StorageClass 参数（`storageClasses[]`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `volumeBindingMode` | `Immediate` | Kubernetes StorageClass `volumeBindingMode`（`Immediate` 或 `WaitForFirstConsumer`） |
| `mountOptions` | `[]` | Kubernetes StorageClass `mountOptions` 列表（按 `fsType` 执行白名单校验） |
| `fsType` | `ext4` | `disk.img` 内部创建的文件系统类型：`ext4` 或 `xfs` |
| `volumeMode` | `filesystem` | `filesystem` 或 `block`；渲染为 StorageClass 的 `volumeMode` 参数（参见 [原始块卷](#原始块卷)） |
| `allowBlockMode` | `false` | 在 `volumeMode: filesystem` 的 StorageClass 上是否允许同时供应 `spec.volumeMode: Block` 的 PVC |
| `directIO` | `required` | `required \| preferred \| "off"`（在 GPFS 上 `required` 会被 `statfs` 崩溃保护拦截） |
| `readOnlyMode` | `mount` | `mount`（`ro,noload,noatime` loop 挂载）或 `raw`（在 `F_RDLCK` 下通过私有隔离目录单文件只读 bind-mount 暴露 `disk.img`） |
| `trimOnUnmount` | `true` | 卸载时执行分批 `FITRIM` 以回收空闲块 |
| `trimMinLength` | `"1048576"` | 传递给 `FITRIM` 的最小连续空闲块长度（字节） |
| `trimInterval` | `""` | 后台周期性 `FITRIM` 间隔（非零时至少 `1m`，如 `6h`）；为空或 `0` 则关闭周期 trim |
| `mmp` | `true` | 开启 `ext4` 多挂载保护（`mmp`） |
| `bytesPerInode` | `0` | `ext4` `-i` 每 inode 字节数（`0` 表示 `mkfs.ext4` 默认值，或 `4096`..`67108864`） |
| `reservedBlocksPercentage` | `0` | `ext4` `-m` 预留块百分比（`0`..`50`）；省略时为 `0`（不为 root 预留空间） |
| `allowLiveClone` | `false` | 允许通过控制器协调 `FIFREEZE`/`FITHAW` 对正在读写挂载的卷执行 PVC 克隆 |
| `cloneStrategy` | `auto` | 克隆拷贝策略：`auto`、`reflink` 或 `copy` |
| `encrypted` | `false` | 通过 `cryptsetup` 将 `disk.img` 格式化并挂载为 LUKS2 加密容器 |
| `nodePublishSecretName` | `""` | 设置 `csi.storage.k8s.io/node-publish-secret-name`，用于 kubelet 下发 LUKS2 口令 |
| `nodePublishSecretNamespace` | `""` | 设置 `csi.storage.k8s.io/node-publish-secret-namespace`，用于 kubelet 下发 LUKS2 口令 |
| `iopsLimit` / `readIopsLimit` / `writeIopsLimit` | `0` | cgroup v2 `io.max` IOPS 上限（未单独覆盖时 `iopsLimit` 同时作用于读写） |
| `bpsLimit` / `readBpsLimit` / `writeBpsLimit` | `"0"` | cgroup v2 `io.max` 带宽上限（支持纯数字字节或 `K`/`M`/`G`/`Ki`/`Mi`/`Gi` 后缀） |
| `reclaimPolicy` | `Delete` | Kubernetes StorageClass `reclaimPolicy`（`Delete` 或 `Retain`） |
| `isDefaultClass` | `false` | 将该 StorageClass 设为集群默认类 |

### SnapshotClass 参数（`snapshotClasses[]`）

`snapshotClasses` 为列表结构（默认 `[]`，不配置则不创建 `VolumeSnapshotClass`），与 `storageClasses` 保持对称。每项支持：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 必填 | `VolumeSnapshotClass` 名称 |
| `strategy` | `auto` | `auto`（优先 `FICLONE` reflink，回退稀疏拷贝）、`reflink`、`copy` 或 `cephfs-snapdir` |
| `allowLiveCopy` | `false` | 允许对正在读写挂载的卷创建快照（控制器自动协调宿主机侧 `FIFREEZE`/`FITHAW`） |
| `deletionPolicy` | `Delete` | Kubernetes VolumeSnapshotClass `deletionPolicy`（`Delete` 或 `Retain`） |
| `isDefaultClass` | `false` | 设置 `snapshot.storage.k8s.io/is-default-class` 注解 |

### 控制器高可用、节点 DaemonSet、运行时调优与可观测性

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `controller.replicas` | `2` | 控制器 Deployment 副本数（`> 1` 时策略默认 `RollingUpdate`，为 `1` 时默认 `Recreate`） |
| `controller.strategy` | `{}` | 可选的 Deployment `strategy` 覆盖 |
| `controller.pdb` | `{enabled: true, minAvailable: 1}` | 当 `enabled` 且 `controller.replicas > 1` 时渲染 `PodDisruptionBudget` |
| `controller.affinity` | `{}` | 为空时默认配置按 `kubernetes.io/hostname` 的软性 `podAntiAffinity` |
| `node.updateStrategy` | `RollingUpdate (maxUnavailable: 1)` | 节点 DaemonSet 更新策略 |
| `node.affinity` | `{}` | 可选的节点 DaemonSet Pod 亲和性 |
| `sidecars.resources.defaults` | `{requests: {cpu: 10m, memory: 32Mi}}` | 应用于所有 CSI sidecar 的默认资源 requests/limits |
| `sidecars.resources.<container-name>` | `{}` | 按容器名深度合并覆盖 `defaults`；可用键为：`csi-provisioner`、`csi-resizer`、`csi-snapshotter`、`liveness-probe`（控制器与节点）、`node-driver-registrar` |
| `leaseInterval` / `leaseTTL` | `10s` / `45s` | 节点租约续期间隔（每节点每池一次写入）以及节点租约停止后判定声明失效的 TTL |
| `freezeTimeout` / `freezeWait` / `freezePollInterval` | `30s` / `5s` / `100ms` | 控制器冻结持有超时（`--freeze-timeout`）、等待 ack 超时（`--freeze-wait`）与节点轮询周期（`--freeze-poll-interval`） |
| `copyBandwidthLimit` | `"0"` | 控制器 `--copy-bandwidth-limit` 拷贝限速（`"0"` 表示不限速） |
| `orphanCleanupInterval` / `orphanMinAge` | `1h` / `1h` | 控制器 `--orphan-cleanup-interval` 与 `--orphan-min-age`，清理过期临时文件（扫描 `.staging/` 与旧版位置，仅 `.gc.lock` 持有者执行） |
| `orphanEphemeralGrace` | `1h` | 控制器 `--orphan-ephemeral-grace`：失联节点的 CSI 临时卷（无锁且声明与节点租约均过期）超过该宽限期后自动删除；负值禁用 |
| `imageTemplates` | `true` | 控制器 `--image-templates`：通过克隆按文件系统/容量/mkfs 参数缓存的每池模板（`<pool>/.templates/`）快速创建空卷 |
| `legacyFreezeWindow` | `10m` | 节点 `--legacy-freeze-window`：启动后在此时间窗口内同时轮询旧版按卷存放的 `freeze.req`（用于从旧版滚动升级）；负值禁用 |
| `maxVolumesPerNode` | `0` | 节点 `--max-volumes-per-node` 发布数量上限；`0` 表示不限制（也是二进制默认值） |
| `maxConcurrentTrims` | `2` | 节点 `--max-concurrent-trims` `FITRIM` 并发上限 |
| `operationTimeout` | `600s` | 传递给 `csi-provisioner`、`csi-resizer` 与 `csi-snapshotter` 的操作超时时间 |
| `healthPort` | `9808` | `livenessprobe` sidecar 暴露的 HTTP `/healthz` 端口 |
| `metrics.enabled` / `metrics.port` | `true` / `9809` | 二进制 `--metrics-addr` 默认为 `""`（关闭）；开启时 Chart 会传入 `--metrics-addr=:<port>`（`:9809`）并创建 `<release>-controller-metrics` 与 `<release>-node-metrics` `ClusterIP` Service |
| `metrics.serviceMonitor` | `{enabled: false, interval: 30s, labels: {}}` | 当 `metrics.enabled` 与 `metrics.serviceMonitor.enabled` 均为 `true` 时创建 `monitoring.coreos.com/v1` `ServiceMonitor` |
| `logLevel` | `info` | 驱动日志级别（`debug`、`info`、`warn`、`error`） |

## 从旧版升级

存储池布局支持原地兼容读取：已有卷、快照与临时卷留在原位，仅新创建的对象写入分片目录 `volumes/`、`snapshots/` 与 `ephemeral/`。滚动升级期间新旧控制器与节点插件可互通协作：新版节点会在 `legacyFreezeWindow` 内继续轮询旧版 `freeze.req`，新版控制器仅在目标节点拥有活跃节点租约时才使用节点信箱。

执行 `helm upgrade` 前请注意迁移以下已调整的 Chart 配置项：

| 旧版配置 | 当前配置 |
| --- | --- |
| `snapshotClass: {create, name, strategy, allowLiveCopy, deletionPolicy}`（默认创建 `loop-csi-snapclass`） | `snapshotClasses: [{name, strategy, allowLiveCopy, deletionPolicy, isDefaultClass}]`（默认为空列表；如需保留原快照类，请在列表中显式添加，否则升级会删除它） |
| 快照类上的 `create` 字段 | 已移除：列表中的每一项都会被创建 |
| `controller.sidecarResources.*`、`sidecarResources.*` | `sidecars.resources.defaults` 与 `sidecars.resources.<container-name>` |
| `maxVolumesPerNode: 128`（默认值） | 默认改为 `0`（不限制）；如需限制请显式设置 |
| 文档中误标 `reservedBlocksPercentage` 默认为 `5` | 默认为 `0`（与实际行为一致） |

## 原始块卷

配置 `volumeMode: block` 的 StorageClass 会创建未格式化的 `disk.img`（不执行 `mkfs`，`fsType`/`mountOptions`/ext4 参数不生效），且仅接受 `spec.volumeMode: Block` 的 PVC；在该类上创建 `Filesystem` PVC 会返回 `InvalidArgument`。默认的 `volumeMode: filesystem` 类会拒绝 `spec.volumeMode: Block` 的 PVC（除非显式配置 `allowBlockMode: true`），且禁止在克隆或快照恢复时发生 `Block <-> Filesystem` 或 `加密 <-> 非加密` 跨模式转换。Pod 通过 `volumeDevices` 使用：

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
# 在 Pod spec 中
containers:
  - name: app
    volumeDevices:
      - name: data
        devicePath: /dev/xvda
volumes:
  - name: data
    persistentVolumeClaim: {claimName: data-blk}
```

节点插件会将 loop 设备本身作为块设备发布，单写隔离与在线扩容同样适用。

## 控制器 RBAC

控制器 `ClusterRole` 始终仅授予 sidecar 操作 PV、PVC、Event、StorageClass、CSINode、VolumeAttributesClass 与 VolumeSnapshot/Content 所需的最小权限，其余权限按功能开关按需授予：

| 权限 | 作用域 | 授予条件 |
| --- | --- | --- |
| `nodes` get/list/watch | ClusterRole | `enableTopology: true` 或 `storageCapacity: true` |
| `csistoragecapacities` get/list/watch/create/update/patch/delete | Role（Release 命名空间） | `storageCapacity: true` |
| `pods` get、`apps` `replicasets`/`deployments`/`statefulsets` get（供 `--capacity-ownerref-level=2` 查询属主） | Role（Release 命名空间） | `storageCapacity: true` |
| `coordination.k8s.io` `leases`（sidecar 选主） | Role（Release 命名空间） | 始终授予 |

`csi-resizer` 以 `--handle-volume-inuse-error=false` 运行（驱动原生支持在线扩容），因此无需全集群 `pods` 读取权限。

## 安全与行为说明

- **控制器安全加固**：所有控制器容器（驱动与 sidecar）均以 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true` 及 `capabilities.drop: [ALL]` 运行。驱动进程保留 UID 0 以匹配 root 属主的存储池目录文件权限，但从不挂载文件系统或打开块设备。仅节点 DaemonSet 的驱动容器以特权模式运行。
- **控制器零 Secret RBAC**：控制器 `ClusterRole` 永不授予访问 Kubernetes `secrets` 的权限。启用 `encrypted: true` 时，由 kubelet 读取 `csi.storage.k8s.io/node-publish-secret-name` / `node-publish-secret-namespace` 并将口令直接传递给 `NodePublishVolume`。
- 只读发布（`mount` 与 `raw`）不会阻塞快照或克隆操作；仅读写挂载（或其他节点的有效租约）会阻塞。
- 只要存在任何发布状态（`F_WRLCK`、`F_RDLCK` 或有效租约），`DeleteVolume` 均会被拒绝。
