# 核心能力与特性

`loop-csi` 将共享并行文件系统（IBM Storage Scale / GPFS、VAST Data NFS、CephFS）上的目录转换为标准的 Kubernetes `ReadWriteOnce` CSI 存储服务。以下为驱动提供的核心能力概览；底层实现细节请参见 [架构与存储后端指南](architecture.md)，配置参数请参见 [部署与配置指南](deployment.md)。

## 数据安全与多节点隔离

- **三层单写隔离（Fencing）**：
  1. 绑定到 loop 设备文件描述符的内核 `F_OFD_SETLK`（`F_WRLCK` / `F_RDLCK`），在节点 DaemonSet 重启期间依然保持有效；
  2. 静态卷归属声明（`disk.img.lease`），由单节点每池唯一的节点租约（`<pool>/.nodes/<node>.lease`，默认每 10s 续期、45s 过期）维持存活；
  3. `ext4` 多挂载保护（Multi-Mount Protection，`mmp`）。
- **Direct I/O 与 GPFS 安全保护**：强制 4 KiB 逻辑块大小并回读校验 `LO_FLAGS_DIRECT_IO`（支持 `directIO: required | preferred | "off"`），同时通过 `statfs(0x47504653)` 检测拦截 GPFS 上的 Direct I/O，避免触发 `mmfs26` `dioRdWr` 内核崩溃。
- **LUKS2 卷级加密**：支持按卷开启 LUKS2 加密（`encrypted: true`），通过 kubelet `node-publish-secret-*` 机制将密钥直接传递给 `NodePublishVolume`，控制器 `ClusterRole` 无需任何 `secrets` 权限。

## 存储形态与文件系统

- **多文件系统与参数调优**：支持 `ext4`（默认，可配置 `bytesPerInode` 与 `reservedBlocksPercentage`）与 `xfs`（通过 `fsType` 指定），并对 `mountOptions` 进行严格的白名单校验。
- **原始块卷（Raw Block）**：支持 `volumeMode: block`（或在 `allowBlockMode: true` 的文件系统类上使用 `spec.volumeMode: Block` 的 PVC），将未格式化的 `disk.img` 直接作为块设备暴露给 Pod（`volumeDevices`），同样享有单写隔离与在线扩容能力。
- **只读发布模式（`readOnlyMode`）**：支持 `mount`（只读 loop 挂载）与 `raw`（在 `F_RDLCK` 保护下通过私有隔离目录单文件只读 bind-mount `disk.img`，供非特权用户态文件系统/镜像读取器使用，如离线备份、镜像层提取或完整性扫描）。
- **CSI 内联临时卷**：支持按需开启 `Ephemeral` `volumeLifecycleModes`（默认仅启用 `Persistent`；配合 `podInfoOnMount: true` 与 `--max-ephemeral-volume-size` 容量上限），临时卷存放于 `<pool>/ephemeral/<h0>/<h1>`，并在节点失联后自动执行孤儿回收。

## 性能、快照与资源治理

- **单卷 cgroup v2 QoS 与动态调参**：通过宿主机 `/sys/fs/cgroup` 的 `io.max` 实施 `iopsLimit` / `bpsLimit`（支持读写分别限速），并支持通过 `VolumeAttributesClass` 动态调整 QoS 与 trim 配置（持久化至 `attrs.json`）。
- **在线快照、克隆与空间回收**：
  - 支持 `auto`（优先 `FICLONE` reflink，不支持时回退稀疏拷贝）、`reflink`、`copy`、`cephfs-snapdir` 策略；
  - 开启 `allowLiveCopy` / `allowLiveClone` 时，由控制器自动协调持有节点执行宿主机侧 `FIFREEZE` / `FITHAW`；
  - 支持 `--copy-bandwidth-limit` 拷贝限速，以及卸载时或按 `trimInterval` 周期执行受控并发的 `FITRIM` 空间回收。

## 高可用、调度与可观测性

- **高可用控制器、拓扑感知与容量调度**：默认运行 2 个控制器副本，配合 sidecar 选主、`PodDisruptionBudget` 与软性 `podAntiAffinity`；支持 `CSIStorageCapacity`（`storageCapacity: true`）、存储池拓扑标签（`<driverName>/pool-<pool>`）、预留比例与超售比配置，以及孤儿临时文件垃圾回收。
- **可观测性**：控制器与节点 Pod 均暴露 Prometheus `/metrics`（Helm 默认 `:9809`）与 `/healthz` 接口，提供 ClusterIP Service 与可选的 `ServiceMonitor`。
