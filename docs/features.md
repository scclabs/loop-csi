# loop-csi 核心能力与特性全景

**loop-csi** 将共享并行文件系统（IBM Storage Scale / GPFS、VAST Data NFS、CephFS、Lustre）上的目录封装为标准 Kubernetes `ReadWriteOnce` 块/文件系统 CSI 服务。以下为全量特性概览；底层架构请参见 [架构与存储后端设计](architecture.md)，配置参数与指标请参见 [部署与运维指南](deployment.md)，实测性能请参见 [基准与验证报告](testing.md)。

---

## 1. 高性能双数据面后端（Loop / 多连接用户态 NBD）

* **内核 `loop` 后端（默认，适用于 NFS / CephFS）**：强制 4 KiB 逻辑块大小并回读校验 `LO_FLAGS_DIRECT_IO`（支持 `directIO: required | preferred | "off"`）；内置 `statfs(0x47504653)` 检测拦截 GPFS 内核 `loop` `O_DIRECT` 避免 `mmfs26 dioRdWr` 崩溃；自动应用块队列调优（`nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`）。
* **多连接用户态 NBD 后端（`ioBackend: nbd` / `auto`，GPFS 强烈推荐）**：
  * 在节点进程内通过 **8 条 `AF_UNIX` socket × 16 workers** 安全执行用户态 `O_DIRECT`（`current->mm != NULL`），将 GPFS Raw Block 4K 随机读提升 **42.0×**、Filesystem 4K 随机读达原生 GPFS **98.0%**；
  * 内置 **GPFS 4 MiB 对齐顺序写合并器**（单卷上限 `32 MiB`，小块随机 I/O 无锁旁路，写后读/FUA/Flush/Trim 强一致），消除 4 MiB 未写入区段 RMW 惩罚；
  * 配合 `node.hostNetwork: true` 使用 Linux Generic Netlink，支持**无上限动态 `/dev/nbdN`**、**在线扩容不中断 socket** 与**节点插件重启 3–4 ms 零中断重连**；未开启 `hostNetwork` 时自动降级至 `/dev/nbd0..15` ioctl 模式。

---

## 2. 数据安全与三层单写隔离（Fencing）

* **三层独立单写隔离**：
  1. 绑定至设备 fd 的内核分布式 **`F_OFD_SETLK`** 锁（`F_WRLCK` / `F_RDLCK`），跨插件重启持续生效；
  2. 静态卷归属声明（`disk.img.lease`）+ 每节点每池唯一聚合租约（`.nodes/<node>.lease`，默认 10s 续期 / 45s 过期）；
  3. `ext4` 多挂载保护（Multi-Mount Protection，`mmp`）。
* **LUKS2 卷级加密与零 Secret RBAC**：按卷支持 `encrypted: true` 启用 LUKS2，口令由 kubelet `node-publish-secret-*` 直接传递至 `NodePublishVolume`，控制器 `ClusterRole` 拥有**零 `secrets` 权限**。
* **内核级路径与命令安全**：所有存储池文件打开使用 Linux `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)` 防符号链接穿越；`mountOptions` 严格按文件系统白名单校验；业务 Pod 零特权、不可见宿主机块设备。

---

## 3. 全形态存储与文件系统支持

| 卷形态 / 特性 | 配置方式 | 核心能力说明 |
| :--- | :--- | :--- |
| **`ext4` / `xfs` 文件系统卷** | `fsType: ext4 \| xfs` | `ext4` 支持 `bytesPerInode`、`reservedBlocksPercentage`、进程内 ~1ms UUID+MMP 重写与在线 `resize2fs`；`xfs` 支持在线 `xfs_growfs` 与 `uuid.pending` 脏日志重放后重置 UUID |
| **原始块卷（Raw Block）** | `volumeMode: block` 或 `allowBlockMode: true` | 将未格式化的 `disk.img` 直接作为块设备暴露给 Pod `volumeDevices`，完整享有三层隔离、在线扩容与 QoS |
| **只读挂载与只读原始镜像** | `readOnlyMode: mount \| raw` | `mount` 执行只读挂载；`raw` 在 `F_RDLCK` 保护下经私有隔离目录单文件只读 bind-mount `disk.img`（隐藏同级元数据），供非特权备份/扫描器直接读取 |
| **CSI 内联临时卷** | `volumeLifecycleModes: [Persistent, Ephemeral]` | 默认关闭以防绕过 PVC `ResourceQuota`；按需开启时受 `--max-ephemeral-volume-size` 约束并在节点失联后自动 GC 回收 |

---

## 4. 在线快照、克隆、QoS 与空间回收

* **快速模板建卷与在线快照/克隆**：
  * 预格式化模板镜像池（`<pool>/.templates/`）加速同规格空卷创建；
  * 支持 `auto`（优先 `FICLONE` reflink，回退 16 MiB 稀疏拷贝）/ `reflink` / `copy` / `cephfs-snapdir` 策略；
  * 开启 `allowLiveCopy` / `allowLiveClone` 时由控制器经节点信箱自动协调宿主机侧 `FIFREEZE` / `FITHAW` 产出一致性在线副本，并支持 `--copy-bandwidth-limit` 拷贝限速。
* **单卷 cgroup v2 QoS 与动态调参**：基于宿主机 `/sys/fs/cgroup` `io.max` 实施 `iopsLimit` / `bpsLimit`（支持读写独立限速），支持通过 `VolumeAttributesClass` 动态调整 QoS 与 trim 参数（经节点信箱即时生效并持久化至 `attrs.json`）。
* **空间回收（`FITRIM`）**：支持卸载前（`trimOnUnmount`）及后台周期性（`trimInterval`）受控并发 `FITRIM`，在 `loop` 与 `nbd` 模式下均通过 `FALLOC_FL_PUNCH_HOLE` 返还后端共享存储空间。

---

## 5. 百万卷规模架构、高可用与可观测性

* **百万卷规模优化**：256×256 两级分片布局（原地兼容旧版扁平池）、16 并发分片遍历、无锁 Singleflight 内存有序索引与游标分页（百万卷翻页 `1.26 µs`）、事件驱动零分配挂载表缓存与低频节点协程。
* **高可用与容量调度**：默认 2 副本控制器 + sidecar 选主 + `PodDisruptionBudget` + 软 `podAntiAffinity`；支持 `<driverName>/pool-<pool>` 拓扑调度、`CSIStorageCapacity`（预留水位与超售比）及 `.gc.lock` 选主孤儿 GC。
* **可观测性与运维巡检**：控制器与节点均暴露独立注册表的 Prometheus `/metrics`（默认 `:9809`）与 `/healthz`（附 `ServiceMonitor`），内置 `loop-csi inspect --json / --clean-temp` 存储池运维工具。
