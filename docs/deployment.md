# 部署、配置、监控指标与生产运维指南

本文档覆盖 **loop-csi** 的 Helm OCI 安装与全场景 `values.yaml` 模板、StorageClass / SnapshotClass 与运行时调优参数规范、原始块卷与日常巡检运维、控制器最小权限 RBAC 与安全边界、Prometheus 监控指标字典，以及从旧版升级的迁移注意事项。

---

## 1. Helm 安装与官方制品

官方正式制品发布至 GitHub Container Registry（`ghcr.io`）：

* **Helm Chart (OCI)**：`oci://ghcr.io/scclabs/charts/loop-csi`（可通过 `--version <version>` 锁定版本）
* **容器镜像**：`ghcr.io/scclabs/loop-csi:<version>`（默认支持 `linux/amd64`、`linux/arm64`）

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  -f values.yaml
```

> **IBM Storage Scale (GPFS) 部署建议**：
> * **推荐高性能配置**：在已加载内核 `nbd` 模块的节点上，开启 `node.hostNetwork: true` 并在 StorageClass 中设置 `ioBackend: nbd`（或 `auto`）与 `directIO: required`，安全启用多连接用户态 NBD + `O_DIRECT` + 4 MiB GPFS 写合并器，4K 并发随机读提升 **12–29×**，同时支持无上限 `/dev/nbdN`、在线扩容与节点插件滚动升级零中断重连。
> * **保守内核 Loop 模式**：若宿主机未加载 `nbd` 模块而使用默认 `ioBackend: loop`，请将 `directIO` 设为 `"off"`（或 `preferred`），并确认宿主机内核不受 IBM APAR `IJ60020` 影响。

---

## 2. `values.yaml` 全场景配置模板

```yaml
pools:
  # 方式 1（纯 K8s RWX PVC 底座，免宿主机手工挂载）：
  # Controller 直接挂载底座 PVC；独立的 pool-mounter 锚点 DaemonSet 将 PVC
  # bind-mount 至宿主机 /var/lib/loop-csi/pools/<name>，使 loop-csi-node 升级或重启
  # 与底层 PVC 生命周期完全解耦（要求底层 StorageClass 为内核态 GPFS/NFS/CephFS/Lustre CSI）
  - name: gpfs
    pvc:
      storageClassName: shared-gpfs
      size: 10Ti
      # existingClaim: ""        # 可选：复用 release 命名空间内已有 RWX PVC
      # keepOnUninstall: true    # 默认 true，为 Chart 创建的 PVC 加上 helm.sh/resource-policy: keep
      # nodeSelector: {}         # 可选：按节点标签控制该池的 pool-mounter 调度范围
  # 方式 2（宿主机已预先挂载的共享目录，可与方式 1 混用）：
  - name: vast
    path: /mnt/vast/loop-csi

# 使用 ioBackend: nbd / auto 时强烈建议开启，以访问宿主机 Linux Generic Netlink "nbd" 家族
# （启用动态无限 /dev/nbdN、在线扩容与节点重启零中断重连；为 false 时回退至 /dev/nbd0..15 ioctl）
node:
  hostNetwork: true

storageClasses:
  # 1. GPFS 高性能 RWO 卷（多连接 NBD + O_DIRECT + 4 MiB 写合并器）
  - name: shared-loop-gpfs-nbd
    pool: gpfs
    volumeBindingMode: WaitForFirstConsumer
    ioBackend: nbd
    directIO: required
    fsType: ext4
    trimOnUnmount: true
    mmp: true
    allowLiveClone: true
    cloneStrategy: auto

  # 2. VAST NFS 通用 RWO 卷（内核 loop + O_DIRECT + cgroup v2 QoS）
  - name: shared-loop-vast
    pool: vast
    volumeBindingMode: WaitForFirstConsumer
    ioBackend: loop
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

  # 3. 使用 kubelet 下发 Secret 口令的 XFS + LUKS2 加密卷（控制器零 Secret RBAC）
  - name: encrypted-xfs-vast
    pool: vast
    fsType: xfs
    directIO: required
    encrypted: true
    nodePublishSecretName: loop-csi-luks-key
    nodePublishSecretNamespace: loop-csi-system

  # 4. 只读原始镜像读取类（readOnlyMode: raw 允许非特权备份/巡检任务单文件只读 disk.img）
  - name: loop-vast-raw
    pool: vast
    directIO: required
    readOnlyMode: raw
    trimOnUnmount: true
    mmp: true

  # 5. 原始块卷（未格式化的 disk.img 直接作为块设备暴露给 Pod volumeDevices）
  - name: loop-gpfs-block
    pool: gpfs
    ioBackend: nbd
    directIO: required
    volumeMode: block

snapshotClasses:
  - name: loop-csi-snapclass
    strategy: auto
    # 读写挂载卷的拷贝快照默认等待卸载后执行
    allowLiveCopy: false
    deletionPolicy: Delete
    isDefaultClass: true
  # 开启 allowLiveCopy 后，控制器经节点信箱自动协调宿主机侧 FIFREEZE/FITHAW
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

---

## 3. 核心 Helm 配置参数规范

完整默认值与注释请参见 [charts/loop-csi/values.yaml](../charts/loop-csi/values.yaml)。

### 3.1 核心、拓扑、容量与生命周期

| 参数名 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `pools` | `[]` | **必填**。共享存储池列表（底层须为内核态 `nfs`、`gpfs`、`ceph`、`lustre`）。每项二选一配置 `path`（宿主机预挂载路径，控制器与所有节点路径一致）或 `pvc`（`{storageClassName, size}` / `{existingClaim}`，由 Chart 创建或复用 RWX PVC，Controller 直挂，节点经独立 `pool-mounter` 锚点 DaemonSet bind-mount 至 `<poolMounter.hostRoot>/<name>`） |
| `allowUnsharedPools` | `false` | 允许在本地文件系统上配置存储池（仅用于测试或单节点集群） |
| `fsGroupPolicy` | `File` | `CSIDriver.spec.fsGroupPolicy`；`File` 会将 Pod 的 `fsGroup` 应用至读写卷 |
| `podInfoOnMount` | `true` | `CSIDriver.spec.podInfoOnMount`；向 `NodePublishVolume` 传递 Pod 元数据（cgroup v2 QoS 与内联临时卷必需） |
| `storageCapacity` | `true` | `CSIDriver.spec.storageCapacity`；启用 `csi-provisioner --enable-capacity` 及按需 RBAC（见 [第 5 节](#5-控制器最小权限-rbac-与安全边界)） |
| `volumeLifecycleModes` | `[Persistent]` | `CSIDriver.spec.volumeLifecycleModes`；默认仅启用 PVC 持久卷（防非特权 Pod 绕过 `ResourceQuota`），如需内联临时卷可设为 `[Persistent, Ephemeral]` |
| `maxEphemeralVolumeSize` | `"10Gi"` | 节点 `--max-ephemeral-volume-size`；开启 `Ephemeral` 时单卷允许的最大内联临时卷容量 |
| `enableTopology` | `true` | 传入 `--enable-topology`；声明 `VOLUME_ACCESSIBILITY_CONSTRAINTS` 与 `<driverName>/pool-<pool>` 拓扑 |
| `volumeAttributesClass.enabled` | `false` | 向 `csi-resizer` 传入 `--feature-gates=VolumeAttributesClass=true`（仅作用于建卷后的在线属性修改，支持 9 个可变参数：`trimOnUnmount`、`trimMinLength`、`trimInterval`、`iopsLimit`、`readIopsLimit`、`writeIopsLimit`、`bpsLimit`、`readBpsLimit`、`writeBpsLimit`） |
| `poolReservePercent` | `0` | 控制器与节点 `--pool-reserve-percent`；从上报可用容量扣除的预留百分比，同时作为建卷/扩容/临时卷水位保护 |
| `overprovisionRatio` | `1.0` | 控制器 `--overprovision-ratio`；向调度器与容量追踪上报的容量超售系数 |

### 3.2 StorageClass 参数（`storageClasses[]`）

| 参数名 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `name` | **必填** | `StorageClass` 名称 |
| `pool` | 单池可省略 | 存储池名称（配置多个池时必填） |
| `volumeBindingMode` | `Immediate` | Kubernetes StorageClass 绑定模式（`Immediate` 或 `WaitForFirstConsumer`） |
| `mountOptions` | `[]` | 挂载选项列表（按 `fsType` 执行 `ValidateMountFlags` 严格白名单校验） |
| `fsType` | `ext4` | `disk.img` 内部格式化文件系统：`ext4` 或 `xfs` |
| `volumeMode` | `filesystem` | `filesystem` 或 `block`（详见 [第 4 节](#4-原始块卷与日常运维命令)） |
| `allowBlockMode` | `false` | 在 `volumeMode: filesystem` 类上是否允许同时供应 `spec.volumeMode: Block` 的 PVC |
| `ioBackend` | `loop` | 块设备数据面后端：`loop`（内核 loop）、`nbd`（多连接用户态 NBD + `O_DIRECT` + GPFS 4 MiB 写合并器）或 `auto`（GPFS 自动选 `nbd`，其余用 `loop`） |
| `writeCoalesce` | `auto` | NBD 写合并模式：`auto`（默认，4 MiB GPFS 顺序写合并）、`sync`（组提交且等待 `pwrite` 落盘后再 ACK，零未落盘窗口）或 `"off"`（关闭合并，严格直通 `O_DIRECT`） |
| `preallocate` | `false` | 建卷与扩容时是否通过 `fallocate` 预分配完整底层物理块（防稀疏超售引发后端存储池 `ENOSPC`） |
| `directIO` | `required` | `required \| preferred \| "off"`（GPFS 上 `ioBackend: loop` 会拦截 `required` 防崩溃；`ioBackend: nbd` 可安全启用 `required`） |
| `readOnlyMode` | `mount` | `mount`（`ext4`: `ro,noload,noatime`；`xfs`: `ro,norecovery,nouuid,noatime`）或 `raw`（`F_RDLCK` 下经私有隔离目录单文件只读 bind-mount `disk.img`） |
| `trimOnUnmount` | `true` | 卸载前执行分批 `FITRIM` 打洞返还底层空闲块 |
| `trimMinLength` | `"1048576"` | 传递给 `FITRIM` 的最小连续空闲块长度（字节） |
| `trimInterval` | `""` | 后台周期性 `FITRIM` 间隔（非零时至少 `1m`，如 `6h`；为空或 `0` 关闭） |
| `mmp` | `true` | 开启 `ext4` 多挂载保护（`mmp`） |
| `bytesPerInode` | `0` | `ext4` `-i` 每 Inode 字节数（`0` 为 `mkfs.ext4` 默认值，或 `4096`..`67108864`） |
| `reservedBlocksPercentage` | `0` | `ext4` `-m` 预留块百分比（`0`..`50`，默认 `0` 不为 root 预留） |
| `allowLiveClone` | `false` | 允许经控制器协调 `FIFREEZE`/`FITHAW` 对正在读写挂载的卷执行 PVC 克隆 |
| `allowUnfrozenLiveCopy` | `false` | 显式放行：在线克隆冻结超时或源卷为原始块卷且无 reflink 时允许回退为非冻结崩溃一致性拷贝（默认 `false` 采取 fail-closed 保护） |
| `cloneStrategy` | `auto` | 克隆拷贝策略：`auto`、`reflink` 或 `copy` |
| `encrypted` | `false` | 通过 `cryptsetup` 将 `disk.img` 格式化并解锁为 LUKS2 加密卷 |
| `nodePublishSecretName` / `Namespace` | `""` | 渲染为 `csi.storage.k8s.io/node-publish-secret-*`，由 kubelet 直接向节点下发 LUKS2 口令（Secret 须包含 `passphrase` 或 `encryptionKey` 键） |
| `iopsLimit` / `readIopsLimit` / `writeIopsLimit` | `0` | cgroup v2 `io.max` IOPS 上限（未单独覆盖时 `iopsLimit` 同时作用于读写） |
| `bpsLimit` / `readBpsLimit` / `writeBpsLimit` | `"0"` | cgroup v2 `io.max` 带宽上限（支持纯数字字节或 `K`/`M`/`G`/`Ki`/`Mi`/`Gi` 后缀） |
| `reclaimPolicy` / `isDefaultClass` | `Delete` / `false` | Kubernetes StorageClass 回收策略与默认类标记 |

### 3.3 SnapshotClass 参数（`snapshotClasses[]`）

`snapshotClasses` 默认为空列表 `[]`（不配置则不创建 `VolumeSnapshotClass`），每项支持：

| 参数名 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `name` | **必填** | `VolumeSnapshotClass` 名称 |
| `strategy` | `auto` | `auto`（优先 `FICLONE` reflink，回退稀疏拷贝）、`reflink`、`copy` 或 `cephfs-snapdir` |
| `allowLiveCopy` | `false` | 允许对正在读写挂载的卷创建快照（控制器自动经信箱协调宿主机侧 `FIFREEZE`/`FITHAW`） |
| `allowUnfrozenLiveCopy` | `false` | 显式放行：在线快照冻结超时或源卷为原始块卷且无 reflink 时允许回退为非冻结崩溃一致性拷贝（默认 `false` 采取 fail-closed 保护） |
| `deletionPolicy` | `Delete` | Kubernetes `VolumeSnapshotClass` `deletionPolicy`（`Delete` 或 `Retain`） |
| `isDefaultClass` | `false` | 设置 `snapshot.storage.k8s.io/is-default-class` 注解 |

### 3.4 控制器高可用、节点 DaemonSet、运行时调优与可观测性

| 参数名 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `controller.replicas` | `2` | 控制器 Deployment 副本数（`> 1` 默认 `RollingUpdate`，`1` 默认 `Recreate`） |
| `controller.terminationGracePeriodSeconds` | `60` | 控制器 Pod 优雅退出宽限期（秒） |
| `controller.strategy` / `controller.affinity` / `controller.topologySpreadConstraints` | `{}` / `[]` | 可选策略、亲和性与跨故障域拓扑分散约束（`affinity` 为空时默认按 `kubernetes.io/hostname` 软性 `podAntiAffinity`） |
| `controller.pdb` | `{enabled: true, minAvailable: 1}` | 当 `enabled` 且 `controller.replicas > 1` 时渲染 `PodDisruptionBudget` |
| `node.terminationGracePeriodSeconds` | `90` | 节点 Pod 优雅退出宽限期（秒），确保升级时并行 NBD 写合并器刷盘与在途 socket 排空完成而不被 `SIGKILL` |
| `node.hostNetwork` | `false` | 使用 `ioBackend: nbd` / `auto` 时建议设为 `true`，以访问宿主机 Generic Netlink `nbd` 家族；为 `false` 时自动回退 `/dev/nbd0..15` ioctl 模式。开启时会在宿主机监听探针与指标端口，如与集群内其他 `hostNetwork` CSI 驱动端口冲突可通过 `node.healthPort` / `node.metricsPort` 覆盖；高 IOPS / 多卷 NBD 并发场景建议提高 `node.resources.limits.cpu`（例如 `4`–`16` 核，避免 CFS 限流压制并发随机读）与 `node.resources.limits.memory`（默认 `1Gi`，多卷突发写建议 `2Gi`） |
| `node.udevRules.enabled` | `true` | 启动时自动向宿主机 `/run/udev/rules.d/` 写入 `ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"` 规则（匹配本驱动管理的 NBD/loop 卷），防止 `udisksd` + `dumpe2fs`（ext4 MMP）与 `systemd-udevd` watch 形成无限事件/刷盘风暴 |
| `controller.extraEnv` / `node.extraEnv` | `[]` | 可选追加环境变量（如覆盖 `GOMEMLIMIT`/`GOGC`；未显式设置 `GOMEMLIMIT` 时进程自动按 cgroup 内存上限的 80% 配置） |
| `nbd.deadConnTimeout` / `nbd.requestTimeout` | `""`（自动：`min(60s, 2/3 × leaseTTL)`） / `30s` | 内核 NBD 断连重连宽限期（默认随 `leaseTTL=90s` 自动取 `60s`，旧版 `leaseTTL=45s` 自动降为 `30s` 防止脑裂与升级冲突；显式配置时必须严格小于 `leaseTTL`）与单次 NBD 请求超时（应小于自隔离阈值，避免崩溃重启后旧 socket 在途写阻塞至自隔离） |
| `nbd.coalesceMemoryLimit` / `nbd.requireNetlink` | `128Mi` / `false` | 节点级 NBD 写合并器脏条带与在途请求缓冲内存预算上限；`requireNetlink: true`（要求 `node.hostNetwork: true`）拒绝降级为传统 ioctl 模式 |
| `selfFence` | `true` | 节点 `--self-fence`：当某存储池聚合租约持续续期失败逼近失效阈值时，自动阻塞该池活跃 NBD 写/Flush 或将 Loop 读写挂载降为只读，防止脑裂 |
| `trashRetention` | `"0"` | 控制器 `--trash-retention`：`DeleteVolume` 软删除进入 `<pool>/.trash/` 的保留时长（如 `24h`）；`"0"` 表示立即物理删除 |
| `node.healthPort` / `node.metricsPort` | `""`（继承顶层） | 节点 DaemonSet 独立的健康检查与指标端口覆盖，避免 `node.hostNetwork: true` 下与宿主机 9808/9809 端口冲突 |
| `node.poolWaitTimeout` | `""`（有 PVC 池默认 `30s`，否则关闭） | 节点启动时等待存储池就绪的最长时间（`--pool-wait-timeout`），避免冷启动节点在 `pool-mounter` 完成 bind-mount 前丢失初始 CSI 拓扑上报 |
| `poolMounter.*` | `hostRoot: /var/lib/loop-csi/pools`、`healthPort: 9810`、`maxUnavailable: 0, maxSurge: 1` | PVC 底座池的独立锚点 DaemonSet 配置（仅在至少一个池配置 `pools[].pvc` 时渲染）；可通过 `poolMounter.image.tag` 固定锚点镜像版本，使常规升级 `loop-csi` 时锚点 Pod 零重建 |
| `node.updateStrategy` / `node.affinity` | `RollingUpdate (maxUnavailable: 1)` / `{}` | 节点 DaemonSet 更新策略与可选亲和性 |
| `sidecars.resources.defaults` / `<container>` | `{requests: {cpu: 10m, memory: 32Mi}}` | 所有 CSI sidecar 默认资源配额，支持按容器名深度合并覆盖（`csi-provisioner`、`csi-resizer`、`csi-snapshotter`、`liveness-probe`、`node-driver-registrar`） |
| `leaseInterval` / `leaseTTL` | `10s` / `90s` | 节点聚合租约续期间隔（每节点每池一次小写入）与失效判定 TTL（须严格大于 `nbd.deadConnTimeout`） |
| `freezeTimeout` / `freezeWait` / `freezePollInterval` | `30s` / `5s` / `100ms` | 在线冻结持有超时、等待 `freeze.ack` 超时与节点信箱轮询周期 |
| `copyBandwidthLimit` | `"0"` | 控制器 `--copy-bandwidth-limit` 拷贝限速（`"0"` 不限速） |
| `orphanCleanupInterval` / `orphanMinAge` | `1h` / `1h` | 控制器周期孤儿临时文件/孤儿临时卷 GC 间隔与过期阈值（仅扫描 `.staging/` 与旧版位置，由 `.gc.lock` 持有者执行；设为 `0` 仅禁用孤儿清理，若配置了 `trashRetention > 0` 仍会自动按周期清理过期 `.trash`） |
| `orphanEphemeralGrace` | `1h` | 失联节点的 CSI 临时卷自动回收宽限期；负 Go 时长（如 `"-1s"`）禁用 |
| `imageTemplates` | `true` | 控制器 `--image-templates`：缓存预格式化模板（`<pool>/.templates/`）加速建卷 |
| `legacyFreezeWindow` | `10m` | 节点启动后兼容轮询旧版按卷 `freeze.req` 的滚动升级过渡窗口；负 Go 时长（如 `"-1s"`）禁用 |
| `maxVolumesPerNode` | `0` | 节点 `--max-volumes-per-node` 上限；`0` 表示不限制 |
| `maxConcurrentTrims` | `2` | 节点 `--max-concurrent-trims` `FITRIM` 并发上限 |
| `operationTimeout` / `healthPort` | `600s` / `9808` | CSI sidecar 操作超时与 `livenessprobe` `/healthz` 端口 |
| `metrics.enabled` / `metrics.port` | `true` / `9809` | 开启时传入 `--metrics-addr=:<port>` 并创建 `<fullname>-{controller,node}-metrics` Service |
| `metrics.serviceMonitor` | `{enabled: false, interval: 30s, labels: {}}` | 创建 `monitoring.coreos.com/v1` `ServiceMonitor` |
| `metrics.prometheusRule` | `{enabled: false, labels: {}, poolLowSpaceThresholdPercent: 15, leaseAgeThresholdSeconds: 30}` | 创建 `monitoring.coreos.com/v1` `PrometheusRule`（含自隔离、文件系统强制 shutdown、租约超期、存储池不可用/低空间、fsck 失败等告警） |
| `logLevel` | `info` | 日志级别：`debug`、`info`、`warn`、`error` |

---

## 4. 原始块卷与日常运维命令

### 4.1 原始块卷（Raw Block）

配置 `volumeMode: block` 的 StorageClass 会创建未格式化的 `disk.img`（不执行 `mkfs`，`fsType`/`mountOptions`/ext4 参数不生效），且仅接受 `spec.volumeMode: Block` 的 PVC（创建 `Filesystem` PVC 返回 `InvalidArgument`）。默认 `volumeMode: filesystem` 类会拒绝 `Block` PVC（除非设置 `allowBlockMode: true`），且禁止克隆或快照恢复时跨 `Block <-> Filesystem` 或 `加密 <-> 非加密` 转换。Pod 通过 `volumeDevices` 使用，单写隔离、在线扩容与 QoS 同样生效：

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data-blk}
spec:
  storageClassName: loop-gpfs-block
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 10Gi}}
---
# 在 Pod spec 中通过 volumeDevices 挂载
containers:
  - name: app
    volumeDevices:
      - name: data
        devicePath: /dev/xvda
volumes:
  - name: data
    persistentVolumeClaim: {claimName: data-blk}
```

### 4.2 日常巡检与维护（`loop-csi inspect`）

```bash
# 查看存储池容量、卷列表、OFD 锁与节点租约健康状态（支持 --json、--lease-ttl、--allow-unshared-pools）
kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --json

# 深度扫描卷/快照/临时卷目录并清理超过 --min-age（默认 1h）的孤儿临时文件
kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --clean-temp

# 从删除回收站（.trash/）恢复指定卷条目（需开启 trashRetention）
kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --restore-trash <trash-entry-name>
```

---

## 5. 控制器最小权限 RBAC 与安全边界

控制器 `ClusterRole` 始终仅授予 sidecar 操作 PV、PVC、Event、StorageClass、CSINode 与 VolumeSnapshot/Content 所需的最小权限，其余权限按开关条件授予：

| 权限 | 作用域 | 授予条件 |
| :--- | :---: | :--- |
| `nodes` (`get/list/watch`) | ClusterRole | `enableTopology: true` 或 `storageCapacity: true` |
| `volumeattributesclasses` (`get/list/watch`) | ClusterRole | `volumeAttributesClass.enabled: true` |
| `csistoragecapacities` (`get/list/watch/create/update/patch/delete`) | Role（Release 命名空间） | `storageCapacity: true` |
| `pods` (`get`)、`apps` `replicasets`/`deployments`/`statefulsets` (`get`) | Role（Release 命名空间） | `storageCapacity: true`（供 `--capacity-ownerref-level=2` 查询属主） |
| `coordination.k8s.io` `leases`（sidecar 选主） | Role（Release 命名空间） | 始终授予 |

* **控制器安全加固**：所有控制器容器均运行在 `seccompProfile: RuntimeDefault`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true` 及 `capabilities.drop: [ALL]` 下；驱动进程保留 UID 0 以匹配 root 属主存储池文件权限，但从不挂载文件系统或打开块设备。仅节点 DaemonSet 驱动容器需要特权模式。
* **控制器零 Secret RBAC**：控制器 `ClusterRole` 永不授予任何 Kubernetes `secrets` 读取权限；开启 LUKS2 时由 kubelet 直接读取 `node-publish-secret-*` 并将口令传给 `NodePublishVolume`。
* **隔离与删除保护**：只读发布（`mount` 与 `raw`）不阻塞快照或克隆；只要存在任何活跃锁（`F_WRLCK` / `F_RDLCK`）或有效租约，`DeleteVolume` 均会被安全拒绝。
* **`csi-resizer` 零全集群 `pods` 权限**：以 `--handle-volume-inuse-error=false` 运行（驱动原生支持在线扩容）。

---

## Prometheus 监控指标字典

当开启 `metrics.enabled: true`（默认 `:9809`）时，控制器与节点驱动通过独立 `prometheus.Registry` 暴露 `/metrics` 与 `/healthz`：

| 指标名称 | 标签维度 (Labels) | 类型 | 监控含义与运维价值 |
| :--- | :--- | :---: | :--- |
| `loop_csi_rpc_requests_total` | `method`, `code` | Counter | CSI gRPC 请求计数（按方法与 gRPC 状态码拆分） |
| `loop_csi_rpc_duration_seconds` | `method`, `code` | Histogram | CSI gRPC 请求耗时分布 |
| `loop_csi_pool_bytes_total` | `pool` | Gauge | 存储池底层文件系统总容量（字节） |
| `loop_csi_pool_bytes_available` | `pool` | Gauge | 存储池底层文件系统可用容量（字节） |
| `loop_csi_pool_usable` | `pool` | Gauge | 存储池当前是否可用（`1` 可用 / `0` 共享挂载丢失或不可用） |
| `loop_csi_node_published_volumes` | `mode` | Gauge | 当前节点已发布卷数量（按 `rw` / `ro` / `block` / `raw` 拆分） |
| `loop_csi_node_abnormal_volumes` | `reason` | Gauge | 当前节点异常卷数量（`remount_ro`、`lease_expired`、`nbd_disconnected`、`self_fenced`、`fs_shutdown`） |
| `loop_csi_node_lease_max_age_seconds` | — | Gauge | 节点读写卷距上次成功续期的最大秒数（核心健康度指标） |
| `loop_csi_lease_renewal_failures_total` | — | Counter | 节点聚合租约续期失败累计次数 |
| `loop_csi_lock_conflicts_total` | `role` | Counter | 控制器/节点遇到的 OFD 锁或租约冲突累计次数 |
| `loop_csi_fsck_runs_total` | `result` | Counter | 发布前 `e2fsck` 修复执行次数 |
| `loop_csi_trim_runs_total` | `trigger`, `result` | Counter | 卸载/周期 `FITRIM` 执行次数 |
| `loop_csi_trim_reclaimed_bytes_total` | — | Counter | `FITRIM` 累计回收的后端存储空间（字节） |
| `loop_csi_trim_duration_seconds` | — | Histogram | 单次 `FITRIM` 执行耗时分布 |
| `loop_csi_snapshot_operations_total` | `method`, `live`, `result` | Counter | 快照/克隆操作计数（按策略与是否在线拆分） |
| `loop_csi_snapshot_duration_seconds` | `method` | Histogram | 快照/克隆拷贝耗时分布 |
| `loop_csi_freeze_operations_total` | `result` | Counter | 在线快照/克隆宿主机 `FIFREEZE`/`FITHAW` 协调计数 |
| `loop_csi_freeze_duration_seconds` | — | Histogram | 文件系统冻结持续时间分布 |
| `loop_csi_orphan_files_cleaned_total` | — | Counter | 后台 GC 清理的孤儿临时文件累计数量 |
| `loop_csi_gc_orphan_ephemeral_deleted_total` | — | Counter | 后台 GC 回收的失联节点孤儿临时卷累计数量 |

---

## 6. 从旧版升级迁移

存储池目录布局支持原地零迁移升级：已有卷、快照与临时卷保留在原位，新建对象一律写入 `volumes/`、`snapshots/` 与 `ephemeral/` 分片目录。滚动升级期间新旧节点与控制器可互通协作（新版节点在 `legacyFreezeWindow` 内继续兼容轮询旧版 `freeze.req`，新版控制器仅在目标节点存在活跃节点租约时使用信箱）。

执行 `helm upgrade` 前请注意以下已调整的 Chart 配置键：

| 旧版配置 | 当前配置 |
| :--- | :--- |
| `snapshotClass: {create, name, strategy, allowLiveCopy, deletionPolicy}` | `snapshotClasses: [{name, strategy, allowLiveCopy, deletionPolicy, isDefaultClass}]`（默认空列表；如需保留原快照类请显式配置） |
| 快照类上的 `create` 字段 | 已移除：列表中每一项都会创建 |
| `controller.sidecarResources.*` / `sidecarResources.*` | `sidecars.resources.defaults` 与 `sidecars.resources.<container-name>` |
| `maxVolumesPerNode: 128`（旧默认值） | 默认改为 `0`（不限制）；如需限制请显式设置 |
| 文档旧标 `reservedBlocksPercentage` 默认为 `5` | 实际默认为 `0` |

> **Kubernetes 不可变字段升级提示**：
> * `CSIDriver.spec.volumeLifecycleModes` 在 Kubernetes 中为不可变字段。若旧版发布已安装 `[Persistent, Ephemeral]`，直接 `helm upgrade` 到新默认值 `[Persistent]` 会因字段不可变失败；请保持 `volumeLifecycleModes: [Persistent, Ephemeral]` 或在业务窗口先删除旧 `CSIDriver` 对象再升级。
> * `StorageClass.parameters` 同样不可变：为既有集群切换 `ioBackend: nbd` 或修改其他存储类参数时，应新增独立的 StorageClass 名称而非原地修改已有类。
