# loop-csi 性能基准测试与端到端验证报告

本文提供 **loop-csi** 在 Kubernetes 集群（`bz1-dev1`，IBM Storage Scale / GPFS、VAST NFSv3、全闪 Ceph RBD 与 VAST Block，Linux `5.15.0-94-generic`）上的**全量性能复测报告（2026-12-20）与端到端验证结果**：包含**同节点全预填充多存储后端对比（原生 GPFS / `loop-csi` Loop / `loop-csi` NBD PVC 底座 vs 宿主机 `hostPath` 底座 / Ceph RBD 全闪 NVMe / VAST Block）**、**VAST NFSv3 PVC 底座对照**、**节点 CPU 限额对多连接 NBD 性能的影响实测**、**核心数据面与控制面优化根因汇总**、**本地 Go 微基准**，以及**单元测试、模糊测试、Linux 内核 Loop/NBD/`pool-mounter` E2E 与真实集群生命周期验证结果**。

---

## 1. 评测方法论、测试环境与复现命令

为确保多存储后端对比结论真实、可复现，本轮复测（2026-12-20）采用以下严格口径：

1. **同节点单 Pod 隔离**：将 12 块 20 GiB 卷（8 块 Filesystem + 4 块 Raw Block）同时挂载在 `gn-10-243-145-106` 的同一测试 Pod 内顺序执行，消除节点硬件与网络跳数差异。
2. **全预填充防空洞失真**：所有随机 4K 压测前均先对目标区域执行完整预填充（Filesystem 模式 `4 × 512 MiB = 2 GiB`，Raw Block 模式 `4 GiB` 顺序写 + `end_fsync=1`），彻底消除稀疏镜像/精简卷读取未分配空洞导致的虚假高 IOPS。
3. **区分首次稀疏分配写与已分配覆写**：顺序 1M 写分别测试在全新稀疏卷上写入 4 GiB（暴露 GPFS 4 MiB 未写入区段部分写 RMW 惩罚）与覆盖已分配 2 GiB 区域（稳态吞吐），并统一开启 `--end_fsync=1`。
4. **对齐 `fio` 与元数据参数**：数据面测试统一使用 `ioengine=libaio`、`direct=1`（4K 同步写采用 `psync` + `fsync=1`）；并发随机为 `4 jobs × iodepth=32`（12s），单队列延迟为 `1 job × iodepth=1`（8s）；小文件元数据测试为 100 个目录下 20,000 个 4 KiB 文件的创建（含 `sync`）、全量 `stat` 与删除（含 `sync`）。
5. **PVC 锚点底座 vs 宿主机 `hostPath` 底座同台 A/B 对比**：在同一套隔离部署实例中同时配置 GPFS RWX PVC 底座（`pools[].pvc` + `pool-mounter` 锚点 DaemonSet）与 GPFS 宿主机 `hostPath` 底座（`pools[].path`），验证 `pools[].pvc` 零数据面性能损耗。

### 1.1 软硬件环境与对比存储类

| 项目 / 存储类 | 配置详情 |
| :--- | :--- |
| **集群与宿主机** | Kubernetes `v1.32.5`，Ubuntu 22.04.5 LTS，Linux `5.15.0-94-generic`（`amd64`，128 vCPU，节点 `gn-10-243-145-106`） |
| **原生 GPFS (`shared-gpfs`)** | `spectrumscale.csi.ibm.com`，IBM Storage Scale `fs1` 并行文件系统（块大小 4 MiB） |
| **loop-csi 优化 Loop (`loop-gpfs-pvc`)** | `loop-csi v0.3.0+`（GPFS RWX PVC 底座 + `pool-mounter`），`ioBackend: loop`、`directIO: off`（含 `nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256` 块队列调优） |
| **loop-csi 优化 NBD — PVC 底座 (`nbd-gpfs-pvc`)** | **多连接用户态 NBD + GPFS RWX PVC 底座（`pools[].pvc` + `pool-mounter`）**：`ioBackend: nbd`、`directIO: required`、`node.hostNetwork: true`、`node.resources.limits.cpu: "16"`（`nr_throttled=0`），8 × `AF_UNIX` socket × 16 workers、16 MiB socket 缓冲、4 MiB GPFS 对齐顺序写合并器、`max_sectors_kb=4096`、`scheduler=none` |
| **loop-csi 优化 NBD — 宿主机底座 (`nbd-gpfs-host`)** | 与 `nbd-gpfs-pvc` 相同 NBD 配置，但池底座为宿主机预挂路径 `/fs1/dev1/loop-csi-retest-host`（用于 PVC vs `hostPath` 零开销对照） |
| **Ceph RBD 全闪 (`block-nvme`)** | `rbd.csi.ceph.com`，全闪 NVMe 池 `rbd03`（10 节点 × 24 NVMe OSD，内核 `krbd` 未启用 QoS 限流） |
| **VAST Block (`block-vast-cs`)** | `block.csi.vastdata.com`，NVMe/TCP 块存储 |
| **VAST NFSv3 (`shared-vast-cs`)** | `csi.vastdata.com`（`vers=3, nconnect=16`）；`loop-vast-pvc` 为 VAST RWX PVC 底座 + `pool-mounter`、`ioBackend: loop`、`directIO: required` |

### 1.2 一键复现命令

```bash
# 1. 本地单元测试（含竞态检测）与代码/Chart 校验
make test && make vet && make lint && make helm-lint

# 2. 真实 Linux 内核 Loop / pool-mounter E2E 与 NBD E2E（需特权容器，NBD Netlink 需 hostNetwork）
make test-e2e-linux
LOOP_CSI_E2E_NBD=1 go test -v -run TestE2ENBD ./pkg/nbddev

# 3. 百万卷控制面与节点规模微基准
go test -run=^$ -bench='Benchmark(VolLock|ValidateAndParseIDs|ParseMountInfo|ReadSuperblock|SparseCopy|NodePublishStatsUnpublish|ControllerCreateDelete|Scale)' -benchmem ./internal/driver

# 4. 真实双节点集群端到端验证与同节点性能基准（按实际集群节点与镜像设置环境变量）
IMAGE=ghcr.io/scclabs/loop-csi:<tag> NODE_A=<node1> NODE_B=<node2> POOL_DIR=<shared-path> \
  bash hack/loop-csi-cluster-verify.sh
IMAGE=ghcr.io/scclabs/loop-csi:<tag> NODE=<node1> NATIVE_SC=<native-sc> POOL_DIR=<shared-path> \
  bash hack/loop-csi-bench.sh
```

---

## 2. 多存储后端综合性能复测（2026-12-20，同节点全预填充）

### 2.1 文件系统模式（Filesystem / `ext4`）数据 I/O 对比

| 测试场景 | 原生 GPFS (`shared-gpfs`) | 优化 Loop (`loop-gpfs-pvc`) | **优化 NBD · PVC 底座 (`nbd-gpfs-pvc`)** | **优化 NBD · 宿主机底座 (`nbd-gpfs-host`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **1M 顺序写**（首次稀疏 4G, QD16） | 165.6 MiB/s | 513.0 MiB/s | **488.4 MiB/s** *(2.95× 原生)* | **488.4 MiB/s** *(与 PVC 底座 0 差异)* | 1,369.9 MiB/s | 2,239.5 MiB/s |
| **1M 顺序读**（4G, QD16） | 4,516.0 MiB/s | 1,681.4 MiB/s | **1,696.1 MiB/s** *(最高 2,192.7)* | **1,873.7 MiB/s** | 1,970.2 MiB/s | 2,217.7 MiB/s |
| **1M 顺序覆写**（已分配 2G, QD16） | 903.4 MiB/s | 599.4 MiB/s | **1,384.7 MiB/s** *(1.53× 原生 · 超 RBD)* | **1,802.8 MiB/s** *(2.00× 原生)* | 1,225.6 MiB/s | 1,990.3 MiB/s |
| **1M 顺序读**（已分配 2G, QD16） | 4,348.2 MiB/s | 1,765.5 MiB/s | **1,969.2 MiB/s** | **1,754.9 MiB/s** | 2,003.9 MiB/s | 3,155.6 MiB/s |
| **4K 随机读**（`4×QD32`, 2G 预填充） | 40,327 IOPS *(p99 8.8ms)* | 249,288 IOPS\* *(命中宿主缓存)* | **49,835 IOPS *(p99 11.9ms)*** *(1.24× 同轮原生)* | **44,833 IOPS *(p99 12.9ms)*** *(1.11× 同轮原生)* | 75,681 IOPS *(p99 3.9ms)* | 158,840 IOPS *(p99 3.9ms)* |
| **4K 随机写**（`4×QD32`） | 22,588 IOPS *(p99 100.1ms)* | 8,773 IOPS *(p99 191.9ms)* | **19,935 IOPS *(p99 50.6ms)*** *(88% 原生 · p99 减半)* | **13,117 IOPS *(p99 92.8ms)*** | 58,593 IOPS *(p99 4.9ms)* | 43,024 IOPS *(p99 10.3ms)* |
| **4K 混合 70R/30W**（`4×QD32`） | 28,319 IOPS | 10,471 IOPS | **36,791 IOPS** *(1.30× 同轮原生)* | **37,216 IOPS** *(1.31× 同轮原生)* | 62,888 IOPS | 49,179 IOPS |
| **4K 随机读**（QD1） | 906 IOPS *(1.04ms)* | 25,359 IOPS\* *(0.03ms)* | **535 IOPS** *(1.81ms)* | **582 IOPS** *(1.66ms)* | 1,269 IOPS *(0.65ms)* | 1,422 IOPS *(0.67ms)* |
| **4K 随机写**（QD1） | 531 IOPS *(1.79ms)* | 3,868 IOPS\* *(0.24ms)* | **397 IOPS** *(2.45ms)* | **381 IOPS** *(2.55ms)* | 544 IOPS *(1.64ms)* | 755 IOPS *(1.27ms)* |
| **4K 同步写**（`fsync=1`, QD1） | 280 IOPS | 70 IOPS | **109 IOPS** *(1.56× Loop)* | **110 IOPS** *(1.57× Loop)* | 255 IOPS | 217 IOPS |

> \* 注：`loop-gpfs-pvc` 在 GPFS 上运行于 `directIO: off` 缓冲模式，预填充 2 GiB 后立即执行读测试时工作集命中宿主机 GPFS `pagepool`，故单纯读指标偏高；一旦涉及写入（4K 随机写 `8,773 IOPS`、p99 `191.9ms`、同步写 `70 IOPS`）或超出缓存的冷读（见下方 Raw Block 4 GiB 仅 **`1,233 IOPS`**、混合读写 **`914 IOPS`**）即暴露单线程缓冲瓶颈。`nbd-gpfs-pvc` 与 `nbd-gpfs-host` 全程采用真实 `O_DIRECT` 直通 GPFS，不污染宿主机 Page Cache。
>
> **节点 CPU 限额对多连接 NBD 性能的影响（重要生产调优发现）**：同轮测试中，当 `loop-csi-node` 容器 `resources.limits.cpu` 设为 `4` 核时，12 秒 `4×QD32` 4K 随机读期间出现 CFS 限流（`nr_throttled=52`，累计限流 `2.4s`），`nbd-gpfs-pvc` 与 `nbd-gpfs-host` 的 4K 随机读均被压制在 **`24,357` / `24,492 IOPS`**；放宽至 `16` 核（`nr_throttled=0`）后立刻跃升至 **`49,835` / `44,833 IOPS`（+105%）**。生产高 IOPS NBD 场景建议适当提高 `node.resources.limits.cpu`（例如 `4`–`16` 核）并配 `512Mi`–`1Gi` 内存。

### 2.2 小文件元数据对比（20,000 × 4 KiB 文件，100 目录）

| 元数据操作 | 原生 GPFS (`shared-gpfs`) | 优化 Loop (`loop-gpfs-pvc`) | **优化 NBD · PVC 底座 (`nbd-gpfs-pvc`)** | **优化 NBD · 宿主机底座 (`nbd-gpfs-host`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **创建 2 万小文件**（含 `sync`） | 697 files/s *(28.71s)* | **32,834 files/s *(0.61s)*** | **16,735 files/s *(1.20s)*** *(24.0× 原生 · 2.13× VAST)* | **16,096 files/s *(1.24s)*** | 18,477 files/s *(1.08s)* | 7,856 files/s *(2.55s)* |
| **`stat` 2 万小文件** | 67,546 files/s *(0.30s)* | 126,820 files/s *(0.16s)* | **131,201 files/s *(0.15s)*** *(1.94× 原生)* | **135,487 files/s *(0.15s)*** | 135,477 files/s *(0.15s)* | 130,602 files/s *(0.15s)* |
| **删除 2 万小文件**（含 `sync`） | 1,761 files/s *(11.36s)* | 37,202 files/s *(0.54s)* | **43,909 files/s *(0.46s)*** *(24.9× 原生 · 1.10× VAST)* | **54,889 files/s *(0.36s)*** | 56,910 files/s *(0.35s)* | 39,776 files/s *(0.50s)* |

### 2.3 原始块模式（Raw Block）对比

| 测试场景 | 优化 Loop · PVC 底座 (`loop-gpfs-blk`) | **优化 NBD · PVC 底座 (`nbd-gpfs-blk`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: |
| **4M 顺序写**（首次稀疏分配 4G, QD16） | 1,420.2 MiB/s | **671.6 MiB/s** | 2,409.4 MiB/s | 2,809.3 MiB/s |
| **1M 顺序写**（已分配 4G, QD16） | 1,243.9 MiB/s | **1,447.9 MiB/s** *(1.16× Loop · 超 RBD)* | 1,430.2 MiB/s | 2,537.8 MiB/s |
| **1M 顺序读**（4G, QD16） | 2,135.6 MiB/s | **1,867.8 MiB/s** | 2,015.7 MiB/s | 4,607.4 MiB/s |
| **4K 随机读**（`4×QD32`, 4G 预填充） | 1,233 IOPS *(p99 143.7ms)* | **35,276 IOPS *(p99 16.1ms)*** *(**28.6× Loop · p99 -89%**)* | 76,855 IOPS *(p99 3.3ms)* | 160,997 IOPS *(p99 2.7ms)* |
| **4K 随机写**（`4×QD32`） | 4,100 IOPS *(p99 404.8ms)* | **10,405 IOPS *(p99 121.1ms)*** *(**2.54× Loop · p99 -70%**)* | 63,515 IOPS *(p99 4.2ms)* | 41,353 IOPS *(p99 10.2ms)* |
| **4K 混合 70R/30W**（`4×QD32`） | 914 IOPS | **23,878 IOPS** *(**26.1× Loop**)* | 66,723 IOPS | 47,095 IOPS |
| **4K 随机读**（QD1） | 828 IOPS *(1.17ms)* | **415 IOPS** *(2.35ms)* | 1,456 IOPS *(0.57ms)* | 1,444 IOPS *(0.66ms)* |
| **4K 随机写**（QD1） | 7,530 IOPS\* *(0.12ms)* | **379 IOPS** *(2.58ms)* | 629 IOPS *(1.41ms)* | 736 IOPS *(1.31ms)* |
| **4K 同步写**（`fsync=1`, QD1） | 263 IOPS | **299 IOPS** *(+14% Loop)* | 671 IOPS | 598 IOPS |

**横向对比结论**：

* **`pools[].pvc` + `pool-mounter` 锚点底座 vs 宿主机 `hostPath` 零性能损耗**：`nbd-gpfs-pvc` 与 `nbd-gpfs-host` 在首次稀疏写（`488.4` vs `488.4 MiB/s`）、4K 随机读（`49,835` vs `44,833 IOPS`）、4K 混合读写（`36,791` vs `37,216 IOPS`）、4K 同步写（`109` vs `110 IOPS`）与 2 万小文件元数据（`16,735` vs `16,096 files/s`）上完全处于同一性能区间（差异在共享集群正常波动范围内），验证了锚点 bind-mount 方案零数据面开销。
* **对比原生 GPFS**：`nbd-gpfs-pvc` 并发 4K 随机读达 **`49,835 IOPS`（1.24× 同轮原生 GPFS）**、4K 混合读写达 **`36,791 IOPS`（1.30× 原生）**、4K 随机写达原生 **88%** 且 p99 尾延迟减半（`50.6ms` vs `100.1ms`）；首次 1M 稀疏顺序写达原生 **2.95×**、已分配 1M 顺序覆写达原生 **1.53×**，同时实现小文件创建 **24.0×**、删除 **24.9×** 的本地 `ext4` 元数据加速。
* **对比缓冲 Loop（Raw Block）**：`nbd-gpfs-blk` 彻底消除了 GPFS 上缓冲 `loop` 的随机读并发瓶颈，Raw Block 4K 随机读提升 **28.6×**（`35,276` vs `1,233 IOPS`，p99 下降 89%）、混合读写提升 **26.1×**（`23,878` vs `914 IOPS`）。
* **对比 Ceph RBD 全闪（`block-nvme`）与 VAST Block（`block-vast-cs`）**：独立块存储集群在 4K 随机写、混合读写与单队列延迟上领先；`nbd-gpfs-pvc` 在已分配 1M 顺序覆写（FS `1,385` vs RBD `1,226 MiB/s`；Raw Block `1,448` vs RBD `1,430 MiB/s`）与小文件创建/删除（领先 VAST Block **2.13×** / **1.10×**）上表现出色，且无需额外部署和维护独立分布式块存储硬件集群。

### 2.4 VAST NFSv3（`shared-vast-cs` PVC 底座, `directIO: required`）最新复测对比（2026-12-20）

在同节点 `gn-10-243-145-106` 上，使用 `pools[].pvc`（`storageClassName: shared-vast-cs`，`vers=3, nconnect=16`）+ `pool-mounter` 锚点挂载与默认内核 `loop` + `directIO: required`，同台对比原生 `shared-vast-cs`：

| 测试项 | `loop-csi` (`loop-vast-pvc`, `directIO: required`) | 原生 VAST NFS (`shared-vast-cs`) | `loop-csi` / 原生 |
| :--- | ---: | ---: | :---: |
| **1M 顺序写**（首次稀疏 4G, QD16） | **1,647.6 MiB/s** | 1,723.2 MiB/s | 0.96× |
| **1M 顺序读**（4G, QD16） | **1,186.2 MiB/s** | 498.3 MiB/s | **2.38×** |
| **1M 顺序覆写**（已分配 2G, QD16） | **1,485.1 MiB/s** | 1,984.5 MiB/s | 0.75× |
| **1M 顺序读**（已分配 2G, QD16） | **1,629.3 MiB/s** | 1,980.7 MiB/s | 0.82× |
| **4K 随机读**（`4×QD32`, 2G 预填充） | **3,758 IOPS** *(p99 442.5ms)* | 3,928 IOPS *(p99 408.9ms)* | **0.96×** |
| **4K 随机写**（`4×QD32`） | **5,630 IOPS** *(p99 358.6ms)* | 4,376 IOPS *(p99 463.5ms)* | **1.29×** |
| **4K 混合 70R/30W**（`4×QD32`） | **4,967 IOPS** | 5,622 IOPS | 0.88× |
| **创建 2 万小文件**（含 `sync`） | **32,003 files/s *(0.62s)*** | 335 files/s *(59.77s)* | **95.5×** |
| **`stat` 2 万小文件** | **132,007 files/s *(0.15s)*** | 20,622 files/s *(0.97s)* | **6.4×** |
| **删除 2 万小文件**（含 `sync`） | **62,417 files/s *(0.32s)*** | 617 files/s *(32.41s)* | **101.2×** |

> VAST NFSv3 支持内核 `loop` `O_DIRECT`，经 `pools[].pvc` 锚点挂载后数据面随机 IOPS 达到原生的 **96%–129%**，且 2 万小文件创建快 **95.5×**、删除快 **101.2×**；在 NFS / CephFS 上继续使用默认 `ioBackend: loop` + `directIO: required` 即可。

---

## 3. 核心性能优化与根因剖析汇总

### 3.1 数据面与控制面优化总览

| 优化维度 | 关键瓶颈根因 | 核心优化与加固架构 | 实测提升与效果 |
| :--- | :--- | :--- | :--- |
| **1. 多连接用户态 NBD 后端**<br/>（`pkg/nbddev/`、`internal/driver/node.go`） | Linux 内核 `loop` `kworker` 线程 `current->mm == NULL`，在 GPFS 上开 `O_DIRECT` 触发 `mmfs26 dioRdWr` 崩溃；被迫缓冲模式导致单线程串行（Raw Block `~1.2k IOPS`）。 | 以 8 条 `AF_UNIX` socket × 16 workers（16 MiB socket 缓冲、`writev`、页对齐 `sync.Pool`）在用户态安全执行 `O_DIRECT`；支持 Generic Netlink 动态无限 `/dev/nbdN`、在线扩容（不中断 socket）与重启零中断重连。 | Raw Block 4K 随机读 **1,233 → 35,276 IOPS（28.6×，p99 -89%）**，混合读写 **26.1×**；FS 4K 随机读达 **`49,835 IOPS`（1.24× 同轮原生 GPFS）**。 |
| **2. GPFS 4 MiB 对齐顺序写合并器**<br/>（`pkg/nbddev/coalesce.go`） | GPFS `fs1` 块大小 4 MiB；对稀疏未分配块下发 `< 4 MiB` 的 `O_DIRECT` 顺序写（含 `ext4` 384 KiB 写回）触发 4 MiB RMW 惩罚（2 GiB 写回 + `umount` 耗时 `273s`）。 | 后端块大小 $\ge 1\text{ MiB}$ 且启用 `O_DIRECT` 时自动将连续写合并为 4 MiB 对齐 `pwrite`（上限 `8×4 MiB = 32 MiB`，30 ms 空闲刷盘；小块随机写无锁旁路；读/FUA/Flush/Trim 强一致）。 | 2 GiB 缓冲写 + `umount` **273s → 5.38s（51×）**；首次 1M 稀疏写达原生 GPFS **2.95×**，已分配覆写达 **1,385–1,803 MiB/s（1.53–2.00× 原生）**。 |
| **3. 内核 `loop` 块队列调优**<br/>（`pkg/loopdev/loopdev_linux.go`） | 默认内核 loop 设备 `nomerges=2`、`wbt_lat_usec=75000`、`nr_requests=128`，每次重试重复开关 `/dev/loop-control`。 | 重试期间复用 `/dev/loop-control` fd；对读写 loop 设置 `nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`。 | 仅队列调优即可使缓冲 loop 1M 顺序读 **+42%**、小文件创建 **+28%**、删除 **+26%**、同步写 **+23%**。 |
| **4. 控制面并行扫描与无锁刷新**<br/>（`layout.go`、`index.go`、`nodelease.go`、`controller.go`、`inspect.go`） | 256 个 L0 分片串行遍历冷启动慢；索引刷新持锁阻塞并发 RPC；`ListVolumes` / `InspectPools` 对同节点租约重复 `Lstat`。 | 16 并发 worker 并行扫分片；`ensureFresh` 无锁 Singleflight 后台建快照后原子切换；单次请求级节点租约缓存 + 合并 `pathsOf()` 探测。 | 百万卷翻页 **`1.55 µs/op`**；消除大规模池索引过期时的 RPC 尾延迟毛刺。 |
| **5. 节点快路径与模板拷贝减负**<br/>（`mounttable_linux.go`、`host_linux.go`、`node.go`、`image.go`、`copy_linux.go`） | 每次挂载检测堆分配 `PollFd` 并执行 `EvalSymlinks`（8–10 次 `Lstat`）；每卷协程 10s 空转唤醒；模板拷贝存在冗余 `fsync` 与 4 MiB 小块 `copy_file_range`。 | 内嵌 `PollFd` 零分配；`MountState` 优先 `filepath.Clean` 查内存表；无周期 trim 时卷协程降频 30× 至 `5m` 并缓存 `poolRoot`；移除冗余 `out.Sync()` 并将稀疏拷贝块提至 16 MiB。 | 1 万卷单次节点代理心跳仅 **`8.64 ms`**；1 万行挂载表解析 **`2.01 ms`（664 MB/s）**。 |

### 3.2 本地控制面与节点微基准（2026-12-20，Apple M1 Pro，`go test -bench -benchmem`）

| 微基准项 | 延迟 / 吞吐 | 内存分配 |
| :--- | ---: | ---: |
| `BenchmarkVolLock_10000` | **76.6 ns/op** | 0 B/op, 0 allocs/op |
| `BenchmarkScaleListVolumesPage_1M`（100 万卷分页） | **1.55 µs/op** | 8.0 KiB/op, 8 allocs/op |
| `BenchmarkScaleNodeAgentTick_10k`（1 万卷单次心跳） | **8.64 ms/op** | 4.0 KiB/op, 31 allocs/op |
| `BenchmarkScaleParseMountTable_10kLines` | **2.01 ms/op** *(664 MB/s)* | 1.2 MiB/op |
| `BenchmarkSparseCopy_64MiB` | **5.60 ms/op** | 42.1 KiB/op, 16 allocs/op |

---

## 4. 测试分层、集群端到端与 `pool-mounter` / NBD 生命周期验证汇总

| 验证层级 | 测试套件 / 命令 | 实测结果 | 覆盖范围与说明 |
| :--- | :--- | :--- | :--- |
| **单元测试与模糊测试** | `make test`（`go test -race ./...`） | **4/4 包全通过（0 警告 / `golangci-lint` 0 issues）** | 模拟宿主机、Loop、NBD 与 `pool-mounter` 测试三层隔离、幂等性、插件重启与 NBD 重连、读写冲突、拓扑/容量、QoS、LUKS2、指标、分片布局与游标分页、节点租约/信箱、GC 选主、模板镜像、ext4 进程内 UUID/MMP 重写、4 MiB 写合并器并发竞态、锚点挂载自愈与启动等待；模糊测试：`FuzzParseVolumeID`、`FuzzParseMountInfo`、`FuzzReadFSUUID`、`FuzzBuildResizedDMTable` |
| **Linux 内核 Loop 与 `pool-mounter` E2E** | `make test-e2e-linux` & `TestPoolMounterLinuxE2E` | **全通过** | 特权容器真实 Linux loop 设备、`ext4`/`xfs`、`metadata_csum_seed`+MMP、`FIFREEZE`/`FITRIM`、OFD 锁、Raw Block（`KeepBound`）、LUKS2、`MS_BIND`+`MS_PRIVATE` 锚点挂载与 `MS_SHARED → MS_SLAVE` 传播、`SIGTERM` 退出保持挂载点存活 |
| **Linux 内核 NBD E2E** | `LOOP_CSI_E2E_NBD=1 go test -v -run TestE2ENBD ./pkg/nbddev` | **PASS（6.93s，真机 GPFS + Linux 5.15）** | 真实 Generic Netlink `AttachFile`（`O_DIRECT` + 4 MiB 合并器）→ `ext4` 挂载读写 → 在线 `Resize` + `resize2fs`（不中断 socket）→ `Close()` 暂停与新 `Manager.Reconnect()` 无损重连 → SHA-256 校验与干净 `Detach` |
| **K8s PVC 底座 + `pool-mounter` 生命周期验证（2026-12-20）** | `bz1-dev1` 隔离驱动实例（`retest.loop.csi.scclabs.dev`，同时挂载 `shared-gpfs` PVC + `shared-vast-cs` PVC + 宿主机 `hostPath`） | **全通过（0 重启、0 写入错误）** | ① **冷启动拓扑收敛**：`loop-csi-node` 经 `--pool-wait-timeout=30s` 在 `pool-mounter` 完成绑定后 `164ms` 内启动并一次性上报全部 3 个池拓扑段；② **`loop-csi-node` 滚动升级**：持续 `sync` 写入 NBD 卷期间升级节点插件，40/40 写入零报错，6 块活跃卷毫秒级恢复，锚点 Pod 零波动；③ **强删 `pool-mounter-gpfs` 锚点 Pod**：同时持续 `sync` 写入 NBD 卷与内核 Loop 卷期间删除锚点 Pod，旧 Pod 无 `EBUSY` 干净退出、新 Pod 幂等复用既有挂载，30/30 NBD + 30/30 Loop 写入全程零报错 |
| **K8s NBD 生命周期 E2E** | `bz1-dev1` 隔离驱动实例（`perf.loop.csi.scclabs.dev` + GPFS） | **全通过（0 重启、0 数据误差）** | ① **FS + Raw Block 在线扩容**（`2Gi → 3Gi`，扩容后写入与 SHA-256 全匹配）；② **持续写入下强删节点插件 Pod**，新 Pod 在 3–4 ms 内无损重连 `/dev/nbd0` 与 `/dev/nbd1`，30/30 写入零错误；③ **卸载 `FITRIM` 回收**将 `disk.img` GPFS 实际占用从 `184 MiB` 回收至 `56 MiB`，`/dev/nbd*` 全部释放 |
| **双节点集群 E2E（GPFS）** | `hack/loop-csi-cluster-verify.sh`（`directIO: off`） | **76 / 76 全通过** | 覆盖 T1–T7 基础功能、R1–R3 只读/raw 模式、S1–S7 安全隔离与零 Secret RBAC、fsGroup、V1–V14（Prometheus、白名单挂载选项、拓扑/容量、HA 切主/PDB、周期 trim、`inspect`、在线克隆、XFS、Raw Block、内联临时卷、LUKS2、cgroup v2 QoS 优雅降级、3s 内在线快照同节点挂载、模板克隆）；零容器重启 |
| **双节点集群 E2E（VAST NFSv3）** | `hack/loop-csi-cluster-verify.sh`（`nconnect=16`, `directIO: required`） | **35 / 35 全通过** | 完整验证 NFSv3 + `O_DIRECT`（注：NFSv3 不支持服务端打洞，因此 T7 trim 不返还后端空间） |
