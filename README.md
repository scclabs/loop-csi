# loop-csi

**loop-csi** 是一款**纯 Kubernetes 原生、零外部数据库（Zero-DB）的高性能共享文件系统转 RWO 块/文件系统 CSI 驱动（`loop.csi.scclabs.dev`）**。

当 Kubernetes 集群已经拥有大容量共享并行文件系统（**IBM Storage Scale / GPFS**、**VAST Data NFS**、**CephFS**、**Lustre**），但缺少独立分布式块存储（或受限于单节点块设备挂载数上限）时，`loop-csi` 将共享目录上的稀疏磁盘镜像（`disk.img`）封装为标准的 Kubernetes `ReadWriteOnce` 文件系统（`ext4` / `xfs`）与原始块（`Block`）卷。在保持业务 Pod 完全非特权运行的同时，提供 **6–80× 小文件元数据加速**、完整的本地 POSIX / `overlayfs` 语义、硬容量与 Inode 隔离、三层单写隔离、在线扩容与快照克隆、LUKS2 加密、cgroup v2 QoS，以及面向 GPFS 的**多连接用户态 NBD + `O_DIRECT` + 4 MiB 写合并器**加速引擎。

---

## 为什么选择 loop-csi？

| 维度 | 直接使用共享并行文件系统 CSI | 独立部署分布式块存储（Ceph RBD 等） | `loop-csi` (`loop.csi.scclabs.dev`) |
| :--- | :--- | :--- | :--- |
| **小文件元数据性能** | 每次 `create / stat / unlink` 往返远程 MDS，构建缓存、容器沙箱与依赖安装瓶颈显著 | 本地 `ext4`/`xfs` 元数据性能优异，但需要额外存储硬件与运维 | **本地 `ext4`/`xfs` 零 MDS 往返**：2 万小文件创建快 **6–25×**、删除快 **24–101×**，整卷删除 O(1) |
| **POSIX 与容器语义** | 常缺失 `RENAME_WHITEOUT`、`trusted.*` xattr 等语义，无法直接充当 `overlayfs upperdir` 或嵌入式数据库盘 | 完整块设备 + 本地文件系统语义 | **100% 原生 `ext4`/`xfs` 与 Raw Block 语义**，同时业务 Pod 零特权、不可见宿主机块设备 |
| **GPFS 并发随机读与吞吐** | 原生并发高，但 1M 首次稀疏写受 4 MiB 块 RMW 惩罚（仅 ~165.6 MiB/s） | 全闪 NVMe 集群随机 IOPS 高，但需独立采购与扩容 | **`ioBackend: nbd` 多连接 NBD + `O_DIRECT` + 4 MiB 写合并器**：4K 并发随机读达 **49,835 IOPS**（原生 GPFS **1.24×**，Raw Block **28.6×** 缓冲 loop），顺序覆写达原生 **1.53×** |
| **容量、Inode 与安全隔离** | 缺乏独立文件系统级硬配额与 Inode 隔离，单目录易打爆集群 MDS | 独立块设备隔离，但受限于外部存储集群与单节点挂载上限 | **每卷独立镜像文件**：硬容量与 Inode 配额、LUKS2 卷级加密（控制器零 Secret RBAC）、cgroup v2 `io.max` QoS |
| **部署架构与资源开销** | 依赖外部并行存储服务 | 需部署并运维完整 OSD / Mon / Mgr 集群，硬件与运维成本高 | **零外部数据库、零新增硬件**：单一轻量 Go 二进制（Controller HA + Node DaemonSet），256×256 分片目录支撑百万卷 |

---

## 总体架构概览

`loop-csi` 编译为单一轻量 Go 二进制（`--mode=controller` 与 `--mode=node`），直接复用已在控制器与所有节点挂载到相同路径的共享文件系统存储池（`--pool=<name>=<path>`）：

```mermaid
flowchart TB
    subgraph BizNS["业务 Namespace (非特权 Pod)"]
        POD1["业务 Pod A (Filesystem PVC: ext4 / xfs)\n硬容量与 Inode 隔离 · cgroup v2 io.max QoS"]
        POD2["业务 Pod B (Raw Block / LUKS2 / ReadOnly Raw)\n原始块设备 · 卷级加密 · 只读隔离镜像读取"]
    end

    subgraph SysNS["loop-csi-system Namespace (单一轻量二进制 loop-csi)"]
        CTRL["loop-csi-controller (Deployment, 2 副本 HA + PDB)\n零 Secret RBAC · 16 并发分片扫描 + 无锁 Singleflight 索引\n模板镜像快速建卷 · 信箱协调 FIFREEZE 在线快照 · OFD 选主 GC"]
        NODE["loop-csi-node (DaemonSet, 特权节点插件)\n双数据面后端: 内核 loop / 多连接用户态 NBD (O_DIRECT + 4MiB 合并器)\n单节点聚合租约 + 信箱轮询 · 事件驱动挂载表缓存 · 卸载/周期 FITRIM"]
    end

    subgraph Pool["现有共享并行文件系统存储池 (GPFS / VAST NFS / CephFS / Lustre)"]
        IMG["256x256 分片目录 (volumes / snapshots / ephemeral) + .templates 模板缓存\ndisk.img (F_OFD_SETLK 锁) · disk.img.lease · volume.json · attrs.json\n.nodes/node.lease (每节点每池单一心跳) · .nodes/node/inbox/"]
    end

    POD1 & POD2 <==>|"bind-mount / 块设备直通 (业务 Pod 零特权)"| NODE
    CTRL <-.->|"通过 .nodes/node/inbox/ 协调 freeze 与 attrs"| NODE
    CTRL & NODE <==>|"openat2 防符号链接穿越 + 标准 POSIX / O_DIRECT"| IMG
```

---

## 核心特性一览

* **双数据面后端（内核 `loop` + 多连接用户态 `nbd`）**：
  * **内核 `loop`（默认）**：强制 4 KiB 逻辑块大小并回读校验 `LO_FLAGS_DIRECT_IO`，通过 `statfs(0x47504653)` 保护拦截 GPFS 内核 `loop` `O_DIRECT` 防 `mmfs26 dioRdWr` 崩溃，并对读写 loop 自动应用块队列调优（`nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`）；
  * **多连接用户态 `nbd`（`ioBackend: nbd` / `auto`，GPFS 强烈推荐）**：在用户态进程内以 **8 条 `AF_UNIX` socket × 16 workers** 安全执行 `O_DIRECT` I/O，内置 **4 MiB GPFS 对齐写合并器**（支持 `writeCoalesce: auto | sync | off`；全局节点脏内存预算上限默认 `128Mi`，写失败锁存防陈旧读，临时错误自动重试，遇 `ESTALE` 自动透明重开句柄）；配合 `node.hostNetwork: true` 使用 Linux Generic Netlink，支持**无上限动态 `/dev/nbdN`**、**在线扩容不中断 socket** 与**节点插件并行优雅刷盘 + 3–4 ms 零中断重连**（可配置 `--nbd-require-netlink` 禁止静默降级）。
* **三层单写隔离（Fencing）与主动自隔离（Self-Fencing）**：
  1. 绑定到设备 fd 的内核分布式 **`F_OFD_SETLK`** 锁（跨 DaemonSet 重启持续生效）；
  2. 静态卷声明 `disk.img.lease` + **每节点每池唯一聚合租约**（`.nodes/<node>.lease`，默认 `leaseTTL: 90s > nbd.deadConnTimeout: 60s`，基于共享文件系统服务端时钟比对消除节点 NTP 漂移，持续续期失败时自动触发主动自隔离阻止脑裂写）；
  3. `ext4` 多挂载保护（`mmp`）。
* **全形态卷能力与数据安全加固**：
  * 支持 `ext4`（`bytesPerInode` / `reservedBlocksPercentage` / 进程内 ~1ms UUID+MMP 重写）、`xfs`（支持强制 shutdown 异常检测）、原始 `Block` 卷、预分配厚置备（`preallocate: true`，防超售 `ENOSPC`）、`readOnlyMode: mount | raw`（单文件隔离只读 `disk.img` 供离线备份/巡检）与可选 CSI 内联临时卷；
  * 支持 **LUKS2 卷级加密**（口令由 kubelet `node-publish-secret-*` 直传节点，控制器 `ClusterRole` **零 `secrets` RBAC**；`.fs.initialized` 标记严防超级块损坏时误格式化）、`mountOptions` 严格白名单（禁止 `barrier=0`/`nobarrier`/`data=writeback`）与 `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)` 路径安全防护。
* **在线运维、快照克隆、回收站与空间回收**：
  * 支持 `auto`（优先 `FICLONE` reflink，回退 16 MiB 分块稀疏拷贝）/ `reflink` / `copy` / `cephfs-snapdir` 快照与克隆；开启 `allowLiveCopy` / `allowLiveClone` 时由控制器经节点信箱自动协调 `FIFREEZE` / `FITHAW`（冻结超时默认 fail-closed 保护数据一致性，原始块卷无 reflink 时默认拒绝在线拷贝，均可通过 `allowUnfrozenLiveCopy: true` 显式放行）；
  * 支持可选删除回收站（`--trash-retention` / `loop-csi inspect --restore-trash` 防误删）、卸载时及按 `trimInterval` 周期执行受控并发 `FITRIM`（`FALLOC_FL_PUNCH_HOLE` 归还后端稀疏块）、模板镜像池快速建卷、cgroup v2 `io.max` QoS 及 `VolumeAttributesClass` 动态调参。
* **百万卷规模架构与高可用可观测性**：
  * 256×256 两级分片布局（原地兼容旧版扁平池）、16 并发分片遍历 + 无锁 Singleflight 内存索引（百万卷翻页约 `1.55 µs`）、事件驱动零分配挂载表缓存与 `MountState` 快路径；
  * 默认 2 副本高可用控制器 + `PodDisruptionBudget` + 控制器 `livenessProbe`/`readinessProbe` 与节点 `startupProbe`/`livenessProbe`/`readinessProbe` + 拓扑/容量调度（`CSIStorageCapacity`），内置 Prometheus `/metrics`、`ServiceMonitor` 与可选 `PrometheusRule` 告警规则。

---

## 快速上手预览

### 1. 部署 `loop-csi`

官方正式制品发布至 GitHub Container Registry（`ghcr.io`）：

* **Helm Chart (OCI)**：`oci://ghcr.io/scclabs/charts/loop-csi`
* **容器镜像**：`ghcr.io/scclabs/loop-csi:<version>`

```bash
# 场景 A：纯 K8s RWX PVC 底座部署（免宿主机手工挂载，推荐在已有共享文件 CSI 的集群使用）
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  --set pools[0].name=gpfs \
  --set pools[0].pvc.storageClassName=shared-gpfs \
  --set pools[0].pvc.size=10Ti \
  --set node.hostNetwork=true \
  --set storageClasses[0].name=shared-loop-gpfs-nbd \
  --set storageClasses[0].pool=gpfs \
  --set storageClasses[0].ioBackend=nbd \
  --set storageClasses[0].directIO=required

# 场景 B：宿主机已预挂载共享目录（IBM Storage Scale / GPFS，推荐开启 node.hostNetwork + ioBackend: nbd）
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  --set pools[0].name=gpfs \
  --set pools[0].path=/fs1/loop-csi \
  --set node.hostNetwork=true \
  --set storageClasses[0].name=shared-loop-gpfs-nbd \
  --set storageClasses[0].pool=gpfs \
  --set storageClasses[0].ioBackend=nbd \
  --set storageClasses[0].directIO=required

# 场景 C：宿主机已预挂载 VAST Data NFS / CephFS（默认内核 loop + O_DIRECT）
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  --set pools[0].name=vast \
  --set pools[0].path=/mnt/vast/loop-csi \
  --set storageClasses[0].name=shared-loop-vast \
  --set storageClasses[0].pool=vast \
  --set storageClasses[0].directIO=required
```

> 完整的 `values.yaml` 示例（含原始块卷、LUKS2 加密、`readOnlyMode: raw`、在线快照类、QoS 与 `ServiceMonitor`）及参数说明请参见 [docs/deployment.md](docs/deployment.md)。

### 2. 创建 StorageClass 与业务 PVC

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: shared-loop-gpfs-nbd
provisioner: loop.csi.scclabs.dev
allowVolumeExpansion: true
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
parameters:
  pool: gpfs
  ioBackend: nbd             # 多连接用户态 NBD + O_DIRECT + GPFS 4 MiB 写合并器
  directIO: required         # 用户态 NBD 在 GPFS 上可安全启用 O_DIRECT
  fsType: ext4
  trimOnUnmount: "true"      # 卸载时 FITRIM 打洞返还 GPFS 空间
  mmp: "true"                # ext4 多挂载保护
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: build-cache-pvc
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: shared-loop-gpfs-nbd
  resources:
    requests:
      storage: 100Gi
```

### 3. 常用运维与在线操作

```bash
# 在线扩容 PVC（支持 Filesystem 与 Raw Block 卷；NBD 模式在线扩容不中断活跃 socket）
kubectl patch pvc build-cache-pvc -p '{"spec":{"resources":{"requests":{"storage":"200Gi"}}}}'

# 巡检存储池健康状态、卷列表、回收站、锁/租约与孤儿临时文件清理
kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --json

kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --clean-temp

# 从删除回收站恢复误删卷（需开启 trashRetention）
kubectl -n loop-csi-system exec deploy/loop-csi-controller -c driver -- \
  loop-csi inspect --pool gpfs=/fs1/loop-csi --restore-trash <trash-entry-name>
```

---

## 实测性能对比（2026-12-20 复测：原生 GPFS vs loop-csi Loop/NBD vs Ceph RBD 全闪 vs VAST Block）

在 `bz1-dev1` 集群同节点（`gn-10-243-145-106`，Kubernetes `1.32.5`，Linux `5.15.0-94-generic`，128 vCPU）上，对 12 块 20 GiB 卷进行**全预填充**（消除稀疏空洞读失真）同台复测；同时验证 `pools[].pvc` + `pool-mounter` 锚点挂载与宿主机 `hostPath` 零性能损耗（完整 PVC vs `hostPath` A/B 对照、QD1/p99 尾延迟、节点 CPU 限流影响、VAST NFSv3 95–101× 元数据加速及 Go 控制面微基准详见 [docs/testing.md](docs/testing.md)）：

| 场景 / 指标 | 原生 GPFS (`shared-gpfs`) | loop-csi 优化 Loop (`loop`, `directIO: off`) | **loop-csi 优化 NBD (`ioBackend: nbd`, PVC 底座)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **FS 4K 随机读** (`4×QD32`) | 40,327 IOPS *(p99 8.8ms)* | 249,288 IOPS\* *(命中宿主缓存)* | **49,835 IOPS *(p99 11.9ms)*** *(1.24× 同轮原生)* | 75,681 IOPS *(p99 3.9ms)* | 158,840 IOPS *(p99 3.9ms)* |
| **FS 4K 混合 70R/30W** (`4×QD32`) | 28,319 IOPS | 10,471 IOPS | **36,791 IOPS** *(3.51× Loop · 1.30× 原生)* | 62,888 IOPS | 49,179 IOPS |
| **FS 4K 随机写** (`4×QD32`) | 22,588 IOPS *(p99 100.1ms)* | 8,773 IOPS *(p99 191.9ms)* | **19,935 IOPS *(p99 50.6ms)*** *(2.27× Loop · p99 减半)* | 58,593 IOPS *(p99 4.9ms)* | 43,024 IOPS *(p99 10.3ms)* |
| **FS 1M 顺序覆写** (已分配 2G, QD16) | 903.4 MiB/s | 599.4 MiB/s | **1,384.7 MiB/s** *(2.31× Loop · 1.53× 原生 · 超 RBD)* | 1,225.6 MiB/s | 1,990.3 MiB/s |
| **FS 1M 首次稀疏写** (4G, QD16) | 165.6 MiB/s | 513.0 MiB/s | **488.4 MiB/s** *(2.95× 原生 GPFS)* | 1,369.9 MiB/s | 2,239.5 MiB/s |
| **2 万小文件创建 / 删除** (含 `sync`) | 697 / 1,761 /s | 32,834 / 37,202 /s | **16,735 / 43,909 /s** *(24.0× / 24.9× 原生 · 领先 VAST)* | 18,477 / 56,910 /s | 7,856 / 39,776 /s |
| **Raw Block 4K 随机读** (`4×QD32`) | — | 1,233 IOPS *(p99 143.7ms)* | **35,276 IOPS *(p99 16.1ms)*** *(**28.6× Loop · p99 -89%**)* | 76,855 IOPS *(p99 3.3ms)* | 160,997 IOPS *(p99 2.7ms)* |
| **Raw Block 4K 混合 70R/30W** (`4×QD32`) | — | 914 IOPS | **23,878 IOPS** *(**26.1× Loop**)* | 66,723 IOPS | 47,095 IOPS |
| **Raw Block 1M 顺序写** (已分配 4G, QD16) | — | 1,243.9 MiB/s | **1,447.9 MiB/s** *(1.16× Loop · 超 RBD)* | 1,430.2 MiB/s | 2,537.8 MiB/s |

> 对比结论：`ioBackend: nbd` 配合 `pools[].pvc` 锚点底座与宿主机 `hostPath` 底座性能持平（首次稀疏写同为 `488.4 MiB/s`，并发 4K 随机读达 `49,835` vs `44,833 IOPS`），彻底消除了 GPFS 上缓冲 `loop` 的单线程冷读瓶颈（Raw Block 4K 随机读 **28.6×**、混合读写 **26.1×**），已分配 1M 顺序覆写超越原生 GPFS 与 Ceph RBD `block-nvme`，并完整保留对原生 GPFS **24–25×**（以及 VAST NFSv3 **95–101×**）的小文件元数据优势。\* 注：缓冲 `loop` 2G 预填充后立即读会命中宿主机 GPFS 页缓存，真实冷读见 Raw Block `1,233 IOPS`。

---

## 文档索引

| 文档 | 内容摘要 |
| :--- | :--- |
| [docs/features.md](docs/features.md) | **核心能力与特性概览**：双数据面后端（Loop / 多连接 NBD）、三层单写隔离、多文件系统与原始块卷、LUKS2 加密、只读模式、在线快照/克隆/QoS 与高可用可观测性 |
| [docs/architecture.md](docs/architecture.md) | **核心引擎与存储后端架构设计**：设计公理、256×256 分片存储池布局、三层单写隔离、双数据面 `ioBackend`（Loop / NBD + 4 MiB 写合并器）、在线冻结与 NBD 零中断升级时序、控制/节点内部优化与后端兼容性矩阵 |
| [docs/deployment.md](docs/deployment.md) | **部署、配置、监控指标与运维指南**：Helm OCI 安装、`values.yaml` 全场景模板、StorageClass / SnapshotClass / 运行时参数表、原始块卷、最小 RBAC、Prometheus 指标字典、`inspect` 巡检与旧版升级迁移 |
| [docs/testing.md](docs/testing.md) | **测试验证与多存储性能基准报告**：测试分层矩阵、多存储后端同节点全预填充对比（GPFS / `loop-csi` 优化前后 / Ceph RBD 全闪 / VAST Block）、瓶颈根因与优化总结、NBD 真实集群生命周期 E2E 与控制面微基准 |
| [docs/development.md](docs/development.md) | **开发、构建与发布指南**：本地 `make` 命令、运行时镜像与内核 E2E 依赖、CI 门禁与多架构镜像/Chart 发布流程 |
| [docs/implementation-plan.md](docs/implementation-plan.md) | **架构重构与规模演进方案**：历史架构解耦、百万卷规模性能演进、安全加固与缺陷修复实施清单 |

---

## License

Apache License 2.0，详见 [LICENSE](LICENSE)。
