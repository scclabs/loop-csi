# loop-csi 性能基准测试与端到端验证报告

本文提供 **loop-csi** 在 Kubernetes 集群（`bz1-dev1`，IBM Storage Scale / GPFS、VAST NFSv3、全闪 Ceph RBD 与 VAST Block，Linux `5.15.0-94-generic`）上的**全量性能对比基准与功能验证报告**：包含**同节点全预填充多存储后端对比（原生 GPFS / `loop-csi` 基线缓冲 Loop / 优化 Loop / 优化多连接 NBD / Ceph RBD 全闪 NVMe / VAST Block）**、**核心数据面与控制面优化根因汇总**、**本地 Go 微基准**，以及**单元测试、模糊测试、Linux 内核 Loop/NBD E2E 与双节点集群端到端验证结果**。

---

## 1. 评测方法论、测试环境与复现命令

为确保多存储后端对比结论真实、可复现，本轮基准套件采用以下严格口径：

1. **同节点单 Pod 隔离**：将 10 块 20 GiB 卷（6 块 Filesystem + 4 块 Raw Block）同时挂载在 `gn-10-243-145-106` 的同一测试 Pod 内顺序执行，消除节点硬件与网络跳数差异。
2. **全预填充防空洞失真**：所有随机 4K 压测前均先对目标区域执行完整预填充（Filesystem 模式 `4 × 512 MiB = 2 GiB`，Raw Block 模式 `4 GiB` 顺序写 + `end_fsync=1`），彻底消除稀疏镜像/精简卷读取未分配空洞导致的虚假高 IOPS。
3. **区分首次稀疏分配写与已分配覆写**：顺序 1M 写分别测试新建 4 GiB 文件（暴露 GPFS 4 MiB 未写入区段部分写 RMW 惩罚）与覆盖已分配 2 GiB 区域（稳态吞吐），并统一开启 `--end_fsync=1`。
4. **对齐 `fio` 与元数据参数**：数据面测试统一使用 `ioengine=libaio`、`direct=1`（4K 同步写采用 `psync` + `fsync=1`）；并发随机为 `4 jobs × iodepth=32`（12s），单队列延迟为 `1 job × iodepth=1`（8s）；小文件元数据测试为 100 个目录下 20,000 个 4 KiB 文件的创建（含 `sync`）、全量 `stat` 与删除（含 `sync`）。

### 1.1 软硬件环境与对比存储类

| 项目 / 存储类 | 配置详情 |
| :--- | :--- |
| **集群与宿主机** | Kubernetes `v1.32.5`，Ubuntu 22.04.5 LTS，Linux `5.15.0-94-generic`（`amd64`，128 vCPU，节点 `gn-10-243-145-106`） |
| **原生 GPFS (`shared-gpfs`)** | `spectrumscale.csi.ibm.com`，IBM Storage Scale `fs1` 并行文件系统（块大小 4 MiB） |
| **loop-csi 基线 (`loop-gpfs`)** | `loop-csi` v0.2.2，GPFS 池，`ioBackend: loop`、`directIO: off`（缓冲模式） |
| **loop-csi 优化 Loop (`opt-loop-gpfs`)** | 仅启用内核 `loop` 块队列调优（`nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`、`directIO: off`） |
| **loop-csi 优化 NBD (`opt-nbd-gpfs`)** | **多连接用户态 NBD 后端**：`ioBackend: nbd`、`directIO: required`、`node.hostNetwork: true`，8 × `AF_UNIX` socket × 16 workers、16 MiB socket 缓冲、4 MiB GPFS 对齐顺序写合并器、`max_sectors_kb=4096`、`scheduler=none` |
| **Ceph RBD 全闪 (`block-nvme`)** | `rbd.csi.ceph.com`，全闪 NVMe 池 `rbd03`（10 节点 × 24 NVMe OSD，内核 `krbd` 未启用 QoS 限流） |
| **VAST Block (`block-vast-cs`)** | `block.csi.vastdata.com`，NVMe/TCP 块存储 |

### 1.2 一键复现命令

```bash
# 1. 本地单元测试（含竞态检测）与代码/Chart 校验
make test && make vet && make lint && make helm-lint

# 2. 真实 Linux 内核 Loop E2E 与 NBD E2E（需特权容器，NBD Netlink 需 hostNetwork）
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

## 2. 多存储后端综合性能对比（同节点全预填充）

### 2.1 文件系统模式（Filesystem / `ext4`）数据 I/O 对比

| 测试场景 | 原生 GPFS (`shared-gpfs`) | loop-csi 基线 (`loop-gpfs-fs`) | 优化 Loop (`opt-loop-gpfs-fs`) | **优化 NBD (`opt-nbd-gpfs-fs`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **1M 顺序写**（首次稀疏 4G, QD16） | 150.8 MiB/s | 488.5 MiB/s | 481.8 MiB/s | **466.1 MiB/s** *(3.09× 原生)* | 1,319.2 MiB/s | 2,022.7 MiB/s |
| **1M 顺序读**（4G, QD16） | 4,227.0 MiB/s | 1,105.5 MiB/s | 1,573.0 MiB/s *(+42%)* | **1,706.7 MiB/s** *(+54% 基线)* | 1,990.3 MiB/s | 2,905.0 MiB/s |
| **1M 顺序覆写**（已分配 2G, QD16） | 870.7 MiB/s | 685.6 MiB/s | 619.5 MiB/s | **1,363.5 MiB/s** *(1.99× 基线 · 1.57× 原生 · 超 RBD)* | 1,205.4 MiB/s | 2,039.8 MiB/s |
| **1M 顺序读**（已分配 2G, QD16） | 4,404.3 MiB/s | 1,390.4 MiB/s | 1,436.2 MiB/s | **1,669.1 MiB/s** *(+20% 基线)* | 1,941.2 MiB/s | 3,112.5 MiB/s |
| **4K 随机读**（`4×QD32`, 2G 预填充） | 51,213 IOPS *(p99 9.8ms)* | 4,304 IOPS *(p99 71.8ms)* | 2,590 IOPS *(p99 87.6ms)* | **50,179 IOPS *(p99 7.4ms)*** *(11.7× 基线 · 98% 原生)* | 73,802 IOPS *(p99 3.5ms)* | 155,828 IOPS *(p99 2.4ms)* |
| **4K 随机写**（`4×QD32`） | 36,693 IOPS *(p99 27.1ms)* | 6,062 IOPS *(p99 223.3ms)* | 6,243 IOPS *(p99 225.4ms)* | **12,496 IOPS *(p99 70.8ms)*** *(2.06× 基线)* | 63,671 IOPS *(p99 4.4ms)* | 36,351 IOPS *(p99 11.9ms)* |
| **4K 混合 70R/30W**（`4×QD32`） | 38,298 IOPS | 7,414 IOPS | 7,212 IOPS | **30,366 IOPS** *(4.10× 基线 · 79% 原生)* | 62,866 IOPS | 49,920 IOPS |
| **4K 随机读**（QD1） | 720 IOPS *(1.32ms)* | 4,934 IOPS\* *(0.19ms)* | 3,775 IOPS\* *(0.25ms)* | **534 IOPS** *(1.82ms)* | 1,284 IOPS *(0.65ms)* | 1,375 IOPS *(0.69ms)* |
| **4K 随机写**（QD1） | 481 IOPS *(1.99ms)* | 1,969 IOPS\* *(0.37ms)* | 2,719 IOPS\* *(0.32ms)* | **322 IOPS** *(3.02ms)* | 578 IOPS *(1.53ms)* | 753 IOPS *(1.27ms)* |
| **4K 同步写**（`fsync=1`, QD1） | 213 IOPS | 57 IOPS | 70 IOPS *(+23%)* | **82 IOPS** *(+44% 基线)* | 229 IOPS | 170 IOPS |

> \* 注：`loop-gpfs-fs` 与 `opt-loop-gpfs-fs` 运行在 `directIO: off` 缓冲模式，512 MiB 单文件 `QD1` 读写部分命中宿主机 GPFS Page Cache，故显示较低延迟；一旦并发度或工作集上升（`4×QD32` / Raw Block 4 GiB）即退化至 `1,084–4,304 IOPS`。`opt-nbd-gpfs-fs` 全程真实 `O_DIRECT` 直通 GPFS，不污染宿主机 Page Cache。

### 2.2 小文件元数据对比（20,000 × 4 KiB 文件，100 目录）

| 元数据操作 | 原生 GPFS (`shared-gpfs`) | loop-csi 基线 (`loop-gpfs-fs`) | 优化 Loop (`opt-loop-gpfs-fs`) | **优化 NBD (`opt-nbd-gpfs-fs`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **创建 2 万小文件**（含 `sync`） | 637 files/s *(31.39s)* | 7,151 files/s *(2.80s)* | **9,188 files/s *(2.18s)*** | **7,265 files/s *(2.75s)*** *(11.4× 原生 · 1.50× VAST)* | 8,186 files/s *(2.44s)* | 4,859 files/s *(4.12s)* |
| **`stat` 2 万小文件** | 126,117 files/s *(0.16s)* | 160,597 files/s *(0.12s)* | 164,298 files/s *(0.12s)* | **163,846 files/s *(0.12s)*** *(1.30× 原生)* | 169,657 files/s *(0.12s)* | 161,522 files/s *(0.12s)* |
| **删除 2 万小文件**（含 `sync`） | 1,556 files/s *(12.86s)* | 43,831 files/s *(0.46s)* | **55,044 files/s *(0.36s)*** | **35,528 files/s *(0.56s)*** *(22.8× 原生 · 1.14× VAST)* | 51,698 files/s *(0.39s)* | 31,247 files/s *(0.64s)* |

### 2.3 原始块模式（Raw Block）对比

| 测试场景 | loop-csi 基线 (`loop-gpfs-blk`) | **优化 NBD (`opt-nbd-gpfs-blk`)** | Ceph RBD 全闪 (`block-nvme`) | VAST Block (`block-vast-cs`) |
| :--- | ---: | ---: | ---: | ---: |
| **4M 顺序写**（首次稀疏分配 4G, QD16） | 989.6 MiB/s | **620.3 MiB/s** | 2,159.2 MiB/s | 3,014.0 MiB/s |
| **1M 顺序写**（已分配 4G, QD16） | 1,628.6 MiB/s | **1,635.8 MiB/s** *(1.26× RBD · 1.81× VAST)* | 1,295.8 MiB/s | 903.0 MiB/s |
| **1M 顺序读**（4G, QD16） | 2,371.7 MiB/s | **1,680.8 MiB/s** *(≈ VAST)* | 2,014.8 MiB/s | 1,678.7 MiB/s |
| **4K 随机读**（`4×QD32`, 4G 预填充） | 1,084 IOPS *(p99 164.6ms)* | **45,497 IOPS *(p99 11.3ms)*** *(**42.0× 基线**)* | 78,783 IOPS *(p99 3.4ms)* | 144,599 IOPS *(p99 4.0ms)* |
| **4K 随机写**（`4×QD32`） | 3,521 IOPS *(p99 283.1ms)* | **10,781 IOPS *(p99 97.0ms)*** *(**3.06× 基线**)* | 60,207 IOPS *(p99 4.4ms)* | 37,850 IOPS *(p99 11.6ms)* |
| **4K 混合 70R/30W**（`4×QD32`） | 780 IOPS | **19,955 IOPS** *(**25.6× 基线**)* | 70,904 IOPS | 45,664 IOPS |
| **4K 随机读**（QD1） | 567 IOPS *(1.72ms)* | **467 IOPS** *(2.09ms)* | 1,391 IOPS *(0.60ms)* | 1,213 IOPS *(0.79ms)* |
| **4K 随机写**（QD1） | 2,702 IOPS\* *(0.36ms)* | **321 IOPS** *(3.05ms)* | 578 IOPS *(1.54ms)* | 742 IOPS *(1.30ms)* |
| **4K 同步写**（`fsync=1`, QD1） | 201 IOPS | **256 IOPS** *(+27% 基线)* | 621 IOPS | 581 IOPS |

**横向对比结论**：

* **对比原生 GPFS**：`opt-nbd-gpfs` 将并发 4K 随机读拉回原生 GPFS 的 **98.0%**（`50,179` vs `51,213 IOPS`，且 `p99 7.4ms` 优于原生的 `9.8ms`），首次 1M 稀疏顺序写达原生 **3.09×**、已分配 1M 顺序覆写达原生 **1.57×**，同时保持小文件创建 **11.4×**、删除 **22.8×** 的本地 `ext4` 元数据加速。
* **对比 VAST Block（NVMe/TCP）**：VAST Block 在纯顺序大块吞吐（2–3 GiB/s）与 4K 纯随机读（145–156k IOPS）处于第一梯队；`opt-nbd-gpfs` 则在 Raw Block 已分配 1M 顺序写（`1,636` vs `903 MiB/s`）与小文件创建/删除（`7,265` vs `4,859 files/s`、`35,528` vs `31,247 files/s`）领先。
* **对比 Ceph RBD 全闪 NVMe（`block-nvme`）**：`block-nvme`（10 节点 × 24 NVMe OSD）在 4K 随机写（60–64k IOPS）、混合读写（63–71k IOPS）与 4K 同步写领先；`opt-nbd-gpfs` 在已分配 1M 顺序覆写高于 `block-nvme`（FS `1,364` vs `1,205 MiB/s`，Raw Block `1,636` vs `1,296 MiB/s`），且无需额外部署和维护独立块存储集群。

### 2.4 VAST NFSv3（`directIO: required`）与 GPFS 历史 `hack/loop-csi-bench.sh` 参考

使用 `hack/loop-csi-bench.sh`（单节点、20Gi 卷、`libaio` + `direct=1`、4 GiB 顺序读写、4K 随机 `4×QD32` 持续 30s 及 20,000 小文件）在 **VAST NFSv3 (`nconnect=16`)** 上的历史基线结果：

| 测试项 | `loop-csi` (`loop`, `directIO: required`) | VAST NFS CSI | `loop` / 原生 |
| :--- | ---: | ---: | :---: |
| 顺序写 1M | **1,732 MiB/s** | 1,614 MiB/s | **1.07×** |
| 顺序读 1M | 1,025 MiB/s | 1,764 MiB/s | 0.58× |
| 随机写 4K | 4,901 IOPS | 5,158 IOPS | 0.95× |
| 随机读 4K | **5,161 IOPS** | 5,048 IOPS | **1.02×** |
| 创建 2 万小文件 | **2,720 files/s** | 220 files/s | **12.4×** |
| `stat` 2 万小文件 | **118,160 files/s** | 19,298 files/s | **6.1×** |
| 删除 2 万小文件 | **35,364 files/s** | 447 files/s | **79.2×** |

> VAST NFSv3 支持内核 `loop` `O_DIRECT`，数据面吞吐与随机 IOPS 接近原生驱动，且小文件创建快 12.4×、删除快 79.2×；在 NFS / CephFS 上继续使用默认 `ioBackend: loop` + `directIO: required` 即可。

---

## 3. 核心性能优化与根因剖析汇总

### 3.1 数据面与控制面优化总览

| 优化维度 | 关键瓶颈根因 | 核心优化与加固架构 | 实测提升与效果 |
| :--- | :--- | :--- | :--- |
| **1. 多连接用户态 NBD 后端**<br/>（`pkg/nbddev/`、`internal/driver/node.go`） | Linux 内核 `loop` `kworker` 线程 `current->mm == NULL`，在 GPFS 上开 `O_DIRECT` 触发 `mmfs26 dioRdWr` 崩溃；被迫缓冲模式导致单线程串行（`1,084 IOPS`）。 | 以 8 条 `AF_UNIX` socket × 16 workers（16 MiB socket 缓冲、`writev`、页对齐 `sync.Pool`）在用户态安全执行 `O_DIRECT`；支持 Generic Netlink 动态无限 `/dev/nbdN`、在线扩容（不中断 socket）与重启零中断重连。 | Raw Block 4K 随机读 **1,084 → 45,497 IOPS（42.0×，p99 -93%）**，混合读写 **25.6×**；FS 4K 随机读达原生 GPFS **98.0%**（p99 更优）。 |
| **2. GPFS 4 MiB 对齐顺序写合并器**<br/>（`pkg/nbddev/coalesce.go`） | GPFS `fs1` 块大小 4 MiB；对稀疏未分配块下发 `< 4 MiB` 的 `O_DIRECT` 顺序写（含 `ext4` 384 KiB 写回）触发 4 MiB RMW 惩罚（2 GiB 写回 + `umount` 耗时 `273s`）。 | 后端块大小 $\ge 1\text{ MiB}$ 且启用 `O_DIRECT` 时自动将连续写合并为 4 MiB 对齐 `pwrite`（上限 `8×4 MiB = 32 MiB`，30 ms 空闲刷盘；小块随机写无锁旁路；读/FUA/Flush/Trim 强一致）。 | 2 GiB 缓冲写 + `umount` **273s → 5.38s（51×）**；首次 1M 稀疏写达原生 GPFS **3.09×**，已分配覆写达 **1,364 MiB/s（1.99× 基线 / 1.57× 原生）**。 |
| **3. 内核 `loop` 块队列调优**<br/>（`pkg/loopdev/loopdev_linux.go`） | 默认内核 loop 设备 `nomerges=2`、`wbt_lat_usec=75000`、`nr_requests=128`，每次重试重复开关 `/dev/loop-control`。 | 重试期间复用 `/dev/loop-control` fd；对读写 loop 设置 `nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`。 | 仅队列调优即可使缓冲 loop 1M 顺序读 **+42%**、小文件创建 **+28%**、删除 **+26%**、同步写 **+23%**。 |
| **4. 控制面并行扫描与无锁刷新**<br/>（`layout.go`、`index.go`、`nodelease.go`、`controller.go`、`inspect.go`） | 256 个 L0 分片串行遍历冷启动慢；索引刷新持锁阻塞并发 RPC；`ListVolumes` / `InspectPools` 对同节点租约重复 `Lstat`。 | 16 并发 worker 并行扫分片；`ensureFresh` 无锁 Singleflight 后台建快照后原子切换；单次请求级节点租约缓存 + 合并 `pathsOf()` 探测。 | 百万卷翻页 **`1.26 µs/op`**；消除大规模池索引过期时的 RPC 尾延迟毛刺。 |
| **5. 节点快路径与模板拷贝减负**<br/>（`mounttable_linux.go`、`host_linux.go`、`node.go`、`image.go`、`copy_linux.go`） | 每次挂载检测堆分配 `PollFd` 并执行 `EvalSymlinks`（8–10 次 `Lstat`）；每卷协程 10s 空转唤醒；模板拷贝存在冗余 `fsync` 与 4 MiB 小块 `copy_file_range`。 | 内嵌 `PollFd` 零分配；`MountState` 优先 `filepath.Clean` 查内存表；无周期 trim 时卷协程降频 30× 至 `5m` 并缓存 `poolRoot`；移除冗余 `out.Sync()` 并将稀疏拷贝块提至 16 MiB。 | 1 万卷单次节点代理心跳仅 **`7.31 ms`**；1 万行挂载表解析 **`1.84 ms`（723 MB/s）**。 |

### 3.2 本地控制面与节点微基准（Apple M1 Pro，`go test -bench -benchmem`）

| 微基准项 | 延迟 / 吞吐 | 内存分配 |
| :--- | ---: | ---: |
| `BenchmarkVolLock_10000` | 82.0 ns/op | 0 B/op, 0 allocs/op |
| `BenchmarkScaleListVolumesPage_1M`（100 万卷分页） | **1.26 µs/op** | 7.5 KiB/op, 8 allocs/op |
| `BenchmarkScaleNodeAgentTick_10k`（1 万卷单次心跳） | **7.31 ms/op** | 2.8 KiB/op, 23 allocs/op |
| `BenchmarkScaleParseMountTable_10kLines` | **1.84 ms/op** *(723 MB/s)* | 1.2 MiB/op |
| `BenchmarkSparseCopy_64MiB` | 6.05 ms/op | 109 KiB/op, 16 allocs/op |

---

## 4. 测试分层、集群端到端与 NBD 生命周期验证汇总

| 验证层级 | 测试套件 / 命令 | 实测结果 | 覆盖范围与说明 |
| :--- | :--- | :--- | :--- |
| **单元测试与模糊测试** | `make test`（`go test -race ./...`） | **4/4 包全通过（0 警告 / `golangci-lint` 0 issues）** | 模拟宿主机、Loop 与 NBD 设备测试三层隔离、幂等性、插件重启与 NBD 重连、读写冲突、拓扑/容量、QoS、LUKS2、指标、分片布局与游标分页、节点租约/信箱、GC 选主、模板镜像、ext4 进程内 UUID/MMP 重写、4 MiB 写合并器并发竞态；模糊测试：`FuzzParseVolumeID`、`FuzzParseMountInfo`、`FuzzReadFSUUID`、`FuzzBuildResizedDMTable` |
| **Linux 内核 Loop E2E** | `make test-e2e-linux` | **全通过** | 特权容器真实 Linux loop 设备、`ext4`/`xfs`、`metadata_csum_seed`+MMP、`FIFREEZE`/`FITRIM`、OFD 锁、Raw Block（`KeepBound`）、LUKS2（`cryptsetup`+`dmsetup` 扩容）、挂载选项白名单、在线快照 UUID 重置（`e2fsck -fn` 校验 & XFS `uuid.pending`）、模板卷唯一 UUID、事件驱动挂载表缓存、`openat2` 符号链接拦截与 `inspect --clean-temp` |
| **Linux 内核 NBD E2E** | `LOOP_CSI_E2E_NBD=1 go test -v -run TestE2ENBD ./pkg/nbddev` | **PASS（6.93s，真机 GPFS + Linux 5.15）** | 真实 Generic Netlink `AttachFile`（`O_DIRECT` + 4 MiB 合并器）→ `ext4` 挂载读写 → 在线 `Resize` + `resize2fs`（不中断 socket）→ `Close()` 暂停与新 `Manager.Reconnect()` 无损重连 → SHA-256 校验与干净 `Detach` |
| **K8s NBD 生命周期 E2E** | `bz1-dev1` 隔离驱动实例（`perf.loop.csi.scclabs.dev` + GPFS） | **全通过（0 重启、0 数据误差）** | ① **FS + Raw Block 在线扩容**（`2Gi → 3Gi`，扩容后写入与 SHA-256 全匹配）；② **持续写入下强删节点插件 Pod**，新 Pod 在 3–4 ms 内无损重连 `/dev/nbd0` 与 `/dev/nbd1`，30/30 写入零错误；③ **卸载 `FITRIM` 回收**将 `disk.img` GPFS 实际占用从 `184 MiB` 回收至 `56 MiB`，`/dev/nbd*` 全部释放 |
| **双节点集群 E2E（GPFS）** | `hack/loop-csi-cluster-verify.sh`（`directIO: off`） | **76 / 76 全通过** | 覆盖 T1–T7 基础功能、R1–R3 只读/raw 模式、S1–S7 安全隔离与零 Secret RBAC、fsGroup、V1–V14（Prometheus、白名单挂载选项、拓扑/容量、HA 切主/PDB、周期 trim、`inspect`、在线克隆、XFS、Raw Block、内联临时卷、LUKS2、cgroup v2 QoS 优雅降级、3s 内在线快照同节点挂载、模板克隆）；零容器重启 |
| **双节点集群 E2E（VAST NFSv3）** | `hack/loop-csi-cluster-verify.sh`（`nconnect=16`, `directIO: required`） | **35 / 35 全通过** | 完整验证 NFSv3 + `O_DIRECT`（注：NFSv3 不支持服务端打洞，因此 T7 trim 不返还后端空间） |
