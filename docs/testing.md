# 测试与基准验证

## 测试分层

| 层级 | 命令 | 覆盖范围 |
| --- | --- | --- |
| 单元测试 | `make test`（`go test -race ./...`） | 基于模拟宿主机与模拟 loop 设备测试控制器与节点逻辑（三层隔离、幂等性、插件重启恢复、心跳停止顺序、读写冲突、存储池校验、拓扑、容量、QoS、LUKS2、监控指标、卷统计、分片布局与旧版回退、游标分页、节点租约与信箱、GC 选主、孤儿临时卷回收、模板镜像、进程内 ext4 UUID/MMP 重写）。模糊测试：`FuzzParseVolumeID`、`FuzzParseMountInfo`、`FuzzReadFSUUID`、`FuzzBuildResizedDMTable`。 |
| 内核 E2E | `make test-e2e-linux` | 在特权容器中验证真实 Linux loop 设备、`ext4`/`xfs`、`metadata_csum_seed` + MMP、`FIFREEZE`/`FITRIM`、OFD 锁、原始块卷（`KeepBound`）、LUKS2（`cryptsetup` + `dmsetup` 扩容）、挂载选项/`bytesPerInode`、周期在线 `FITRIM`、冻结提前过期、在线快照 UUID 重置（ext4 进程内重写并通过 `e2fsck -fn` 校验；XFS 脏日志通过 `uuid.pending` 处理）、模板卷唯一 UUID、事件驱动挂载表缓存、`openat2` 符号链接拦截以及 `inspect --clean-temp`。 |
| 集群验证 | `hack/loop-csi-cluster-verify.sh` | 在真实共享文件系统双节点集群上运行功能、隔离与安全端到端测试（见下文）。 |
| 规模压测 | `go test -run Scale -bench Scale ./internal/driver` | $10^6$ 卷规模 `ListVolumes` 分页与索引插入、$10^4$ 卷节点代理周期心跳、$10^4$ 行挂载表解析，以及验证续期仅写入单一节点租约。 |
| 性能基准 | `hack/loop-csi-bench.sh` | 在同节点对比 `loop-csi` 与底层文件系统原生 CSI 驱动的 fio 及小文件元数据性能。 |

## 集群端到端验证

`hack/loop-csi-cluster-verify.sh` 会在临时命名空间部署 Helm Chart 并执行以下测试套件：

- **基础功能**：T1 建卷、T2 写入、T3 在线扩容、T5 快照与恢复（含内容摘要校验）、T6 跨节点故障接管、T7 卸载触发 trim。
- **单写隔离**：T4 拒绝第二个写入者、S3 写入者存在时拒绝只读发布、R2 存在只读挂载时拒绝写入者、S5/R3 节点插件重启后读写与 raw 锁隔离依然生效、S2 静态卷声明由持续续期的节点租约保活，以及节点控制信箱验证。
- **只读模式**：R1 双节点并发只读挂载、R2 存在只读挂载时允许快照与克隆、R3 `raw` 模式支持用户态（`debugfs`）只读且不可写。
- **安全验证**：S1 业务 Pod 不可见 loop 设备且无法执行挂载、S4 未开启 `allowLiveCopy` 时拒绝已挂载卷快照、S6 拒绝节点本地磁盘存储池与未知 StorageClass 参数、S7 RBAC 校验（控制器无法读取 Secret 或创建 Pod，节点插件无 API 访问权限），全程零容器重启。
- **fsGroup 支持**：验证非特权 Pod 通过 `fsGroup` 正常写入卷。
- **扩展特性**：V1 Prometheus `/metrics` Service 与抓取验证、V2 `bytesPerInode` + 白名单 `mountOptions`（及非法选项拦截）、V3 `CSINode` 容量 + 拓扑 + `CSIStorageCapacity` + `WaitForFirstConsumer`、V4 高可用控制器故障切换 + `PodDisruptionBudget`、V5 周期在线 `FITRIM` 空间回收、V6 `loop-csi inspect --json` 与 `--clean-temp`、V7 在线 `allowLiveClone`、V8 `xfs` + 在线 `xfs_growfs` + 并发读写/`nouuid` 只读克隆、V9 原始 `Block` 卷 + 在线扩容 + 跨节点隔离、V10 CSI 内联临时卷与通用临时卷、V11 LUKS2 加密卷 + 在线扩容 + 跨节点迁移、V12 cgroup v2 `io.max` QoS 与优雅降级。
- **在线恢复与模板克隆**：V13 `ext4` 与 `xfs` 在线快照恢复卷与仍在挂载的源卷同节点并行读写挂载（各自拥有独立 UUID，40 秒内就绪且无 MMP 卡顿）；V14 从缓存模板镜像克隆建卷并各自获得唯一 UUID；整套验证零驱动容器重启。存储池路径采用分片布局，且测试套件支持与已安装的正式 Release 并行运行（通过 `DRIVER`、`POOL_DIR` 隔离）。

双节点测试集群验证结果（Kubernetes 1.32，Ubuntu 22.04，内核 5.15）：

| 存储后端 | `directIO` | 验证结果 |
| --- | --- | --- |
| IBM Storage Scale (GPFS) | `off` | 76/76 全部通过（`ext4` 与 `xfs` 在线快照恢复均在 3 秒内完成，模板克隆、节点租约与信箱全部通过；V12 说明：节点未向 Pod cgroup 委托 cgroup v2 `io` 控制器，已验证优雅降级） |
| VAST NFSv3 (`nconnect=16`) | `required` | 35/35 全部通过（T7 说明：NFSv3 不支持打洞，因此 trim 不会向后端返还空间） |

## 性能基准

测试脚本为 `hack/loop-csi-bench.sh`：单节点、20Gi 卷、Pod 内 fio `libaio` + `direct=1`、4 GiB 顺序读写、4k 随机读写（4 jobs × qd32 持续 30s），以及 100 个目录下共 20,000 个 4 KiB 小文件的创建/stat/删除。

### VAST NFSv3（`directIO: required`）

| 测试项 | loop-csi | VAST CSI | loop / 原生 |
| --- | --- | --- | --- |
| 顺序写 1M | 1,732 MiB/s | 1,614 MiB/s | 1.07x |
| 顺序读 1M | 1,025 MiB/s | 1,764 MiB/s | 0.58x |
| 随机写 4k | 4,901 IOPS | 5,158 IOPS | 0.95x |
| 随机读 4k | 5,161 IOPS | 5,048 IOPS | 1.02x |
| 创建 2 万小文件 | 2,720 files/s | 220 files/s | 12.4x |
| stat 2 万小文件 | 118,160 files/s | 19,298 files/s | 6.1x |
| 删除 2 万小文件 | 35,364 files/s | 447 files/s | 79.2x |

### IBM Storage Scale（`directIO: off`）

| 测试项 | loop-csi | GPFS CSI | loop / 原生 |
| --- | --- | --- | --- |
| 顺序写 1M | 451 MiB/s | 194 MiB/s | 2.33x |
| 顺序读 1M | 2,262 MiB/s | 3,664 MiB/s | 0.62x |
| 随机写 4k | 5,930 IOPS | 13,626 IOPS | 0.44x |
| 随机读 4k | 1,260 IOPS | 47,221 IOPS | 0.03x |
| 创建 2 万小文件 | 5,930 files/s | 521 files/s | 11.4x |
| stat 2 万小文件 | 123,865 files/s | 66,471 files/s | 1.9x |
| 删除 2 万小文件 | 54,901 files/s | 1,387 files/s | 39.6x |

基准结果解读：

- **小文件元数据快 6–80 倍**：在两种文件系统上，文件创建、stat 与删除均为本地 `ext4` 操作，无需往返共享文件系统的元数据服务（MDS）。这正是 `loop-csi` 的核心适用场景（容器根盘、构建目录、包缓存等）。
- **Direct I/O（VAST）**：数据面吞吐与随机 IOPS 接近原生驱动，仅大块顺序读因多了一层 loop 设备转发而略有损耗。
- **IBM Storage Scale（缓冲模式）**：因规避 `mmfs26` `dioRdWr` 崩溃必须关闭 Direct I/O，而缓冲模式 loop 设备串行处理请求，因此随机读受限于底层文件系统的单队列速率（实测裸缓冲 loop 设备在 GPFS 文件上 qd32 为 1,101 IOPS，与 GPFS 自身 qd1 的 1,272 IOPS 一致）。在 Storage Scale 上建议将 `loop-csi` 用于元数据密集型卷，而非高并发随机读密集型数据集。
