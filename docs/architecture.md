# loop-csi 核心引擎与存储后端架构设计

本文档详细阐述 **loop-csi**（CSI 驱动名称 `loop.csi.scclabs.dev`）如何在 Kubernetes 集群内零外部数据库（Zero-DB）将共享并行文件系统（**IBM Storage Scale / GPFS**、**VAST Data NFS**、**CephFS**、**Lustre**）上的目录转换为标准的 `ReadWriteOnce` 块/文件系统 CSI 服务，覆盖百万卷分片存储池布局、三层单写隔离（Fencing）、双数据面后端（内核 `loop` + 多连接用户态 `nbd` 与 GPFS 4 MiB 顺序写合并器）、无中断升级与在线冻结协同协议、安全边界及存储后端兼容性矩阵。

---

## 1. 设计背景与四大核心公理

### 1.1 为什么不直接在业务 Pod 中挂载共享并行文件系统？

在已部署 GPFS / VAST NFS / CephFS 的智算与研发集群中，容器根盘（`overlayfs upperdir`）、CI/CD 构建缓存、代码仓与嵌入式数据库等 RWO 有状态工作负载直接落盘在共享并行文件系统上存在三大瓶颈：

1. **远程 MDS 小文件往返开销**：数万个小文件的 `create / stat / unlink` 每次都需跨网往返元数据服务，吞吐比本地文件系统低 1–2 个数量级。
2. **POSIX 与容器语义缺失**：共享文件系统往往不支持 `RENAME_WHITEOUT`、`trusted.*` xattr 或独立文件系统级容量/Inode 硬隔离，无法直接作为非特权容器沙箱底层卷。
3. **GPFS 内核 `loop` `O_DIRECT` 崩溃陷阱**：传统 loop 镜像方案在 GPFS 上为规避 `mmfs26 dioRdWr` 空指针崩溃（`kworker` 线程 `current->mm == NULL`）被迫关闭 Direct I/O，退化为单线程缓冲串行（4K 随机读跌至 ~1k IOPS）。

### 1.2 `loop-csi` 的四大设计公理

1. **共享文件系统即唯一持久化底座（Zero-DB）**：不依赖 etcd 以外的任何外部数据库；所有卷镜像、元数据、锁与节点信箱按 `256×256` 两级 SHA-256 分片存放在共享存储池中，天然支撑百万卷规模且单叶目录不超过数十个条目。
2. **数据面与控制面双模解耦（`ioBackend: loop | nbd | auto`）**：NFS / CephFS 等支持内核 `loop` `O_DIRECT` 的后端继续走零拷贝内核 `loop` + 块队列调优；GPFS 等大块并行文件系统通过**多连接用户态 NBD + `O_DIRECT` + 4 MiB 对齐写合并器**绕开内核 `kworker` 限制，兼得 50k 级并发随机读与本地 `ext4`/`xfs` 元数据极速。
3. **三层独立单写隔离（Defense-in-Depth Fencing）**：通过内核 `F_OFD_SETLK` 锁、静态卷声明 + 每节点每池唯一聚合租约，以及 `ext4` MMP 保护，确保在 `ReadWriteMany` 底座上严格实现跨节点单写互斥，且跨节点插件重启不丢锁。
4. **最小权限与内核级路径安全**：业务 Pod 零特权、不可见任何宿主机块设备；控制器 `ClusterRole` 零 `secrets` RBAC（LUKS2 口令由 kubelet 直传节点）；所有存储池文件打开统一使用 Linux `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)` 根除符号链接 TOCTOU 穿越。

---

## 2. 存储池磁盘布局（百万卷分片架构）

每个配置的存储池（`--pool=<name>=<path>`）在控制器 Pod 与所有节点 DaemonSet 中映射至**完全相同的路径**，支持两种接入模式（可在同一集群内混用）：

* **宿主机预挂载模式（`pools[].path`）**：由宿主机运维层提前挂载共享文件系统至固定路径，Controller 与 Node 均通过 `hostPath`（`HostToContainer`）接入。
* **K8s RWX PVC 锚点挂载模式（`pools[].pvc`，免宿主机手工配置）**：由 Helm Chart 基于集群现有内核共享文件系统 StorageClass（GPFS / NFS / `ceph.ko` / Lustre）创建或复用 RWX 底座 PVC；Controller（非特权无块设备）直接挂载该 PVC 至 `<poolMounter.hostRoot>/<pool>`，节点侧由独立的轻量锚点 DaemonSet（`<fullname>-pool-mounter-<pool>`，运行 `loop-csi pool-mounter`，默认 `maxUnavailable: 0, maxSurge: 1`，退出时不卸载宿主机挂载点）挂载该 PVC 并以 `MS_BIND` + `MS_PRIVATE` 绑定到宿主机 `<poolMounter.hostRoot>/<pool>`。`loop-csi-node` 仅以 `HostToContainer` 挂载父目录 `<poolMounter.hostRoot>`，从而彻底解耦 `loop-csi-node` 升级/崩溃与底层 PVC 卸载生命周期，100% 保留内核 `loop`、`nbd` 毫秒级重连、`readOnlyMode: raw` 与多池按节点拓扑自动发现能力。

对象按名称 SHA-256 的前两个字节（十六进制 `<h0>/<h1>`）分散到两级 256 分片目录中：

```text
<pool_root>/                                       # 共享并行文件系统目录（GPFS / NFS / CephFS / Lustre）
├── volumes/<h0>/<h1>/<volume>/                    # 活跃持久卷（10^6 卷时单叶目录仍 <= 数十条目）
│   ├── disk.img                                   # 稀疏或 preallocate 预分配镜像，F_OFD_SETLK 锁目标
│   ├── disk.img.lease                             # 静态读写归属声明（node、bootID、volumeID、device、acquired），仅发布写入一次
│   ├── volume.json                                # 创建元数据（capacity、copyMethod、source、VolumeParams）
│   ├── attrs.json                                 # 可选可变参数覆盖（trim 配置、cgroup v2 QoS 限速）
│   ├── .meta.lock                                 # OFD 锁，串行化扩容与属性修改对 volume.json/attrs.json 的并发写
│   ├── .fs.initialized                            # 加密文件系统首格式化标记，防止后续超级块受损时误触发 mkfs
│   ├── uuid.pending                               # 临时标记：XFS 在线快照脏日志待首次读写发布时重放并重置 UUID
│   └── .snap/<snap>/                              # （仅 cephfs-snapdir 策略）CephFS 原生快照视图
├── snapshots/<h0>/<h1>/<snap>/{disk.img,meta.json}# reflink / 稀疏拷贝快照存储区（恢复时加共享锁、删除时加互斥锁）
├── ephemeral/<h0>/<h1>/<volume>/                  # CSI 内联临时卷（仅开启 Ephemeral 生命周期时使用）
├── .nodes/
│   ├── <node>.lease                               # 节点聚合租约：每节点每存储池唯一心跳文件（默认 10s 续期 / 90s 过期）
│   └── <node>/inbox/                              # 控制器 -> 节点控制信箱：<volume>.freeze、<volume>.attrs
├── .staging/                                      # 大体积镜像临时文件（格式化/拷贝重命名前暂存区，GC 定点扫描）
├── .templates/                                    # 预格式化模板镜像缓存（按 fsType/容量/mkfs 参数键控，每池上限 64 个）
├── .trash/                                        # 删除回收站（开启 --trash-retention 时暂存软删除卷，到期由 GC 清理）
└── .gc.lock                                       # OFD 锁，多副本控制器选举唯一执行后台 GC 的 Leader 副本
```

* **原地兼容旧版扁平布局**：使用旧版路径（`<pool>/<volume>`、`<pool>/.snapshots/<snap>`、`<pool>/.ephemeral/<volume>`）创建的存量卷无需迁移；查找时优先访问分片路径，不存在时自动回退旧版路径，新建对象一律写入分片目录。
* **O(1) 孤儿 GC 与失联临时卷回收**：大镜像临时文件统一落于 `.staging/`（遇跨文件系统 `EXDEV` 时自动回退目标同级目录）；小元数据临时文件（`.*.tmp-*`）保留在目标同级目录以保证单目录原子 `rename`。周期 GC（`--orphan-cleanup-interval`、`--orphan-min-age`）仅扫描 `.staging/` 与旧版遗留目录，开销不随总卷数增长；同时回收失联节点的 CSI 临时卷（无 OFD 锁且卷声明与节点租约过期超过 `--orphan-ephemeral-grace`）。多副本控制器仅持有 `.gc.lock` 的副本执行 GC；`loop-csi inspect --clean-temp` 则执行全量深度清理。

---

## 3. 三层单写隔离（Fencing）

由于底层存储池天然是 `ReadWriteMany` 共享文件系统，`loop-csi` 在三个独立层次强制保障单写互斥：

1. **内核分布式 OFD 锁（`F_OFD_SETLK`）**：`NodePublishVolume` 在打开 `disk.img` 的文件描述（open file description）上获取 `F_WRLCK`（只读挂载为 `F_RDLCK`），并将该持锁 fd 直接交给内核 `loop` 驱动（`LOOP_CONFIGURE`）或由用户态 NBD 会话复制持有（`F_DUPFD_CLOEXEC`）。由于 OFD 锁绑定在内核 `struct file` 而非进程 PID，`loop` 模式下跨节点锁在 DaemonSet 重启期间持续生效并在卸载时随 `LO_FLAGS_AUTOCLEAR` 自动释放；`nbd` 模式下节点重启期间由内核 `NBD_ATTR_DEAD_CONN_TIMEOUT`（默认 `60s`）暂停设备等待新进程重取锁并无损重连。只读 `raw` 发布不挂载文件系统，其只读 loop 设备关闭 autoclear 并在 unpublish 时显式解绑。
2. **静态卷声明、每节点聚合租约与主动自隔离（Self-Fencing）**：读写发布仅写入一次 `disk.img.lease`。存活性由 `<pool>/.nodes/<node>.lease` 统一维持——每节点代理为每个活跃存储池独立异步续期（每 `leaseInterval` 默认 `10s` 写入一次，单池挂起不阻塞健康池）。`leaseTTL` 默认 **`90s`**（启动强校验严格大于 `nbdDeadConnTimeout`），消除 NBD 重启窗口内被其他节点提前抢占的风险；控制器与节点在判断租约活性时通过共享文件系统服务端探测时间（`poolServerNow`）与 `mtime` 比对，避免跨节点 NTP 漂移导致误判。同时开启 `--self-fence=true`（默认）时，独立本地单调时钟看门狗在某存储池连续续期失败逼近租约失效阈值前主动自隔离该池下所有活跃读写卷（NBD 会话阻塞后续 `WRITE`/`FLUSH`/`TRIM`/`WRITE_ZEROES` 返回 `EROFS` / 线协议 `NBD_EPERM` 并在重启时直接断开；Loop 卷先通过 `BLKROSET` 置块设备只读并对文件系统执行 `MS_REMOUNT|MS_RDONLY`，活跃写句柄报 `EBUSY` 时回退 `FS_IOC_GOINGDOWN` 紧急停机，同时持久化 `selfFenced` 状态防止重启解除隔离），并通过 `NodeGetVolumeStats` 上报 `self_fenced` 异常。
3. **`ext4` 多挂载保护（`mmp`）**：`ext4` 卷默认启用（可通过 `mmp: "false"` 关闭），在文件系统超级块层提供第三道防双写保险。

所有原子元数据与镜像重命名操作（`writeFileAtomic`、`createSparseTempIn`、`copyImageIn`）在 `os.Rename` 后均同步执行父目录 `fsync`（`syncDir`），防止宿主机或存储节点骤停导致目录项丢失。

---

## 4. 双数据面后端（`ioBackend`）与发布通路

`NodeGetCapabilities` 有意省略 `STAGE_UNSTAGE_VOLUME`（因为 kubelet 不向 `NodeStageVolume` 传递 `readonly` 标志），由 `NodePublishVolume` 根据 `ioBackend`、访问模式、加密与卷形态统一路由：

```mermaid
flowchart LR
    PUB["NodePublishVolume\n校验存储池共享类型 + openat2 安全打开"] --> LOCK["获取 F_OFD_SETLK 锁\n读写 F_WRLCK / 只读 F_RDLCK + 校验租约"]
    LOCK --> MODE{"发布模式"}

    MODE -->|"readOnlyMode: raw"| RAW["只读缓冲 loop (无 autoclear)\n私有隔离目录单文件 bind-mount disk.img"]
    MODE -->|"RW / RO FS / Raw Block"| BACK{"解析 ioBackend\nloop / nbd / auto"}

    BACK -->|"loop (默认 / NFS / CephFS)"| LOOP["内核 loop 设备 (4KiB 块)\nLOOP_CONFIGURE + 回读验证 DIO\n队列调优: nomerges=0, wbt=0, nr_req=256"]
    BACK -->|"nbd (或 GPFS 上的 auto)"| NBD["多连接用户态 NBD (8x16 AF_UNIX)\n用户态 O_DIRECT (绕开 GPFS kworker 崩溃)\n4 MiB 对齐顺序写合并器 + Generic Netlink"]

    LOOP & NBD --> CRYPT{"encrypted?"}
    CRYPT -->|"是"| LUKS["cryptsetup LUKS2 打开\n/dev/mapper/loop-csi-hash"]
    CRYPT -->|"否"| EXP["裸块设备直通"]

    LUKS & EXP --> TARGET{"volumeMode"}
    TARGET -->|"filesystem"| FS["挂载 ext4 / xfs (白名单 mountOptions)\n按需在线扩容 + cgroup v2 io.max + bind-mount"]
    TARGET -->|"block"| BLK["块设备单文件 bind-mount\n+ cgroup v2 io.max"]
```

### 4.1 `ioBackend: loop`（默认内核后端与队列调优）

* 使用 `LOOP_CONFIGURE` 原子绑定 4096 逻辑块大小的 loop 设备，设置 `LO_FLAGS_AUTOCLEAR` 并通过 `LOOP_GET_STATUS64` 回读校验 `LO_FLAGS_DIRECT_IO` 真实生效状态。
* 针对 GPFS（`statfs` magic `0x47504653`）内置崩溃保护拦截器，拒绝在内核 `loop` 上启用 `O_DIRECT`（防止 `kworker` `current->mm == NULL` 触发 `mmfs26 dioRdWr` 内核崩溃）；`directIO: preferred` 在 GPFS 上自动降级为缓冲模式。
* `pkg/loopdev/loopdev_linux.go` 在重试绑定期间复用 `/dev/loop-control` fd，并对读写 loop 自动施加块队列调优（`nomerges=0`、`wbt_lat_usec=0`、`nr_requests=256`）。

### 4.2 `ioBackend: nbd` / `auto`（面向 GPFS 的多连接用户态 NBD 引擎）

`pkg/nbddev` 在 `loop-csi-node` 进程内以纯 Go 实现高性能多连接 NBD 服务端，彻底突破 GPFS 上缓冲 `loop` 的性能天花板：

* **安全开启 GPFS `O_DIRECT` + `blk-mq` 多队列并发**：每个 NBD 设备默认建立 **8 条 `AF_UNIX` socket × 16 workers**（`SO_SNDBUFFORCE`/`SO_RCVBUFFORCE` 16 MiB、`writev` 合并响应头与载荷、页对齐 `sync.Pool` 缓冲、sysfs 调优 `max_sectors_kb=4096` / `read_ahead_kb=4096` / `scheduler=none` / `nomerges=0` / `wbt_lat_usec=0`）。所有 `pread`/`pwrite` 均在具备完整地址空间（`current->mm != NULL`）的用户态进程中执行，在 GPFS 上开启 `O_DIRECT` **100% 安全**，实测将 Raw Block 4K 随机读由 `1,233` 提升至 **`35,276 IOPS`（28.6×）**，Filesystem 4K 随机读提升至 **`49,835 IOPS`（原生 GPFS 的 1.24×）**。
* **GPFS 4 MiB 对齐写合并器与零丢数模式（`pkg/nbddev/coalesce.go`）**：当 `O_DIRECT` 生效且底层文件系统块大小 $\ge 1\text{ MiB}$（如 GPFS 4 MiB 块）时，支持三种模式（`writeCoalesce: auto | sync | off`）：
  * `auto`（默认）：将连续小于 4 MiB 的顺序写聚合成 4 MiB 整块对齐 `pwrite` 后下发，消除未写入区段的 4 MiB RMW 惩罚；单卷脏条带槽位上限 `8 × 4 MiB = 32 MiB`，空闲 `30 ms` 自动刷盘；
  * `sync`（零未落盘 ACK 组提交模式）：同条带并发写仍合并为 4 MiB 整块写入，但每个写请求均等待对应 `pwrite` 真正落盘完成后才向内核返回 ACK，兼顾大块写入聚合与严格 RPO=0；
  * `off`：关闭合并器，严格直通 `O_DIRECT` `pwrite`；
  * **全局内存预算与故障安全**：节点级共享内存上限（`--nbd-coalesce-memory-limit`，默认 `128Mi`）同时约束写合并器脏条带与在途 NBD 请求缓冲（超限时在 socket 读侧反压），配合启动时按 cgroup 限额 80% 自动配置 `GOMEMLIMIT` 避免突发写引发 OOM；底层瞬时错误（`EINTR`/`EAGAIN`/`ESTALE`）自动重试最多 3 次而不丢弃脏缓冲；写失败条带会被锁存（`failedBlks`），在显式 `FLUSH` 报告错误前阻止读请求读到过期旧数据；
  * **句柄失效透明自愈（`ESTALE` Reopen）**：当底层 NFS/GPFS 发生句柄失效返回 `ESTALE` 时，NBD 会话在引用计数保护下通过回调复检自隔离、路径安全与租约状态后自动重开 `disk.img` 并重取 `F_OFD_SETLK` 锁，单次透明重试 I/O，不中断上层业务。
* **Generic Netlink 无上限设备、在线扩容与零中断重启重连**：
  * 开启 `node.hostNetwork: true` 时，`pkg/nbddev` 直接访问宿主机 Linux Generic Netlink `nbd` 家族，支持**突破 `nbds_max=16` 动态分配任意 `/dev/nbdN`**；可通过 `--nbd-require-netlink=true` 禁止静默降级至 `/dev/nbd0..15` ioctl 模式。
  * **请求超时宽限**：单次 NBD 请求超时默认为 `30s`（`--nbd-request-timeout`，低于默认 `66s` 自隔离阈值），既可平滑吸收 GPFS/NFS 瞬时 failover 抖动，又确保异常重启后滞留在旧死 socket 上的在途写 I/O 能及时重发到新重连 socket 而不触发误自隔离。
  * **宿主机 udev 规则防风暴**：节点启动时默认向 `/run/udev/rules.d/99-loop-csi.rules` 写入针对所管理存储池的 `ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"` 规则，防止 Ubuntu/systemd 宿主机上 `udisksd`（`dumpe2fs -h` 读 ext4 MMP 块时 `O_RDWR|O_DIRECT` 打开/关闭）与 `systemd-udevd` `IN_CLOSE_WRITE` watch 形成死循环。
  * **在线扩容**：`Manager.Resize` 仅通过 `NBD_CMD_RECONFIGURE` 原地更新 `NBD_ATTR_SIZE_BYTES`（不替换活跃 socket），配合 `resize2fs` / `xfs_growfs` 实现零断流在线扩容。
  * **并行零中断插件重启恢复**：节点插件收到 `SIGTERM` 时立即标记停止态（跳过长耗时周期 `FITRIM` 等待），对全部 NBD 会话**并行**执行优雅半关闭（先 `SHUT_RD` 等待最多 5s 让在途回复写完，再全量刷盘与 `fdatasync`，不发送 `NBD_CMD_DISCONNECT`），配合默认 `terminationGracePeriodSeconds: 90` 彻底避免 kubelet `SIGKILL`；内核在 `NBD_ATTR_DEAD_CONN_TIMEOUT=60s`（严格小于 `leaseTTL=90s`）宽限期内保持挂载并暂停 I/O；新节点 Pod 启动后并发恢复（优先重连 NBD 卷，单次重连失败自动后台指数退避重试直至超时）并在 `readinessProbe` / `startupProbe` 通过后放行滚动升级下一节点：

```mermaid
sequenceDiagram
    participant POD as 业务 Pod (持续读写 ext4 / Raw Block)
    participant KERN as Linux Kernel (nbd.ko · dead_conn_timeout=60s)
    participant OLD as 旧版 loop-csi-node Pod
    participant NEW as 新版 loop-csi-node Pod

    OLD->>KERN: 1. 收到 SIGTERM，先关闭用户态 AF_UNIX socket 并等待在途 worker 排空 (不发送 NBD_CMD_DISCONNECT)
    OLD->>OLD: 2. Flush 4 MiB 写合并器全部脏条带并执行 fdatasync(fileFD)
    Note over POD,KERN: 内核标记 socket 为 dead，保持 /dev/nbdN 挂载并暂停在途 I/O (不返回 EIO)
    OLD-->>OLD: 3. 优雅退出，保留节点状态文件与静态卷声明
    NEW->>NEW: 4. 启动 recover()，重新打开 disk.img 并获取 F_OFD_SETLK 锁
    NEW->>KERN: 5. 发送 NBD_CMD_RECONFIGURE (匹配 backend_id + 8 条新 socket)
    KERN-->>POD: 6. 替换死 socket 并唤醒挂起 I/O (实测重连 3-4 ms，业务 0 报错)
```

* **`ioBackend: auto`**：节点在发布时自动检测存储池文件系统类型，在 GPFS 上自动选用 `nbd`（宿主机缺失 `nbd` 模块时回退 `loop`），其余文件系统使用 `loop`。

### 4.3 四种 CSI 发布模式

* **读写文件系统模式（`ModeReadWrite`）**：取 `F_WRLCK` → 校验租约 → 超级块置 `Errors` 时先执行 `fsck` → 绑定 `loop`/`nbd` →（可选解锁 LUKS2）→ 挂载 `ext4`/`xfs`（白名单 `mountOptions`）→ 若镜像已扩容则在线扩展文件系统 → 应用 cgroup v2 `io.max` QoS → bind-mount 到目标路径。
* **只读挂载模式（`readOnlyMode: mount`，默认）**：取 `F_RDLCK` → 校验租约 → 绑定只读设备 → 挂载 `ext4`（`ro,noload,noatime`）或 `xfs`（`ro,norecovery,nouuid,noatime`）→ 只读 bind-mount 到目标路径。
* **原始块模式（`ModeBlock`）**：未格式化 `disk.img` 经 `loop`/`nbd`（可选 LUKS2）直接作为块设备单文件 bind-mount 至 Pod `volumeDevices`，完整支持单写隔离、在线扩容与 QoS。
* **只读原始镜像模式（`readOnlyMode: raw`）**：取 `F_RDLCK` → 校验租约 → 绑定无 autoclear 只读缓冲 loop 设备持有内核锁 → 将节点私有空目录只读 bind-mount 至目标路径，并仅将 `disk.img` 单文件只读 bind-mount 至 `<target>/disk.img`（完全隐藏 `volume.json`、`attrs.json`、`disk.img.lease`、`.snap/*`），供非特权备份/巡检读取器使用。

> 超级块仅在获取文件锁之后读取；每次新发布前节点均复检存储池是否仍位于共享文件系统上。节点侧对未知 `volumeContext` 键采取宽容忽略以兼容滚动升级期间的新版控制器，控制器则严格拒绝未知 StorageClass 参数。

---

## 5. 文件系统、模板克隆、加密与单卷 QoS

* **文件系统与进程内 ~1ms UUID 重置**：
  * `ext4`（默认）：`mkfs.ext4 -F -q -b 4096 -m <reservedBlocksPercentage, 默认 0> [-i <bytesPerInode>] -O ^orphan_file,metadata_csum_seed[,mmp] -E lazy_itable_init=1,lazy_journal_init=1,nodiscard[,mmp_update_interval=5]`，配合 `e2fsck -p` 与 `resize2fs`。对于启用 `metadata_csum_seed` 的 `ext4` 镜像，驱动在**进程内直接重写主备超级块 UUID 并将 MMP 块置为干净态**（耗时约 `1 ms`，无需调用 `tune2fs` 且无 MMP 等待），使在线快照恢复卷与源卷可在同节点 3 秒内并发挂载；其余镜像回退 `tune2fs -U random`。
  * `xfs`：`mkfs.xfs -f -b size=4096 -s size=4096`，配合 `xfs_growfs` 与 `xfs_admin`。针对在线拷贝产生脏日志时 `xfs_admin -U generate` 退出码 0 却未改 UUID 的边界，驱动回读校验超级块，若未变则写 `uuid.pending` 标记，由节点在首次读写发布前通过 `nouuid` 挂载/卸载重放日志后再完成 UUID 重置。
* **模板镜像池（`--image-templates`，默认开启）**：按文件系统、容量与 mkfs 参数组合缓存预格式化模板于 `<pool>/.templates/`（每池上限 64 个）；后续同规格建卷直接克隆模板（支持 reflink 用 `FICLONE`，否则按 **16 MiB 分块**执行 `SEEK_DATA`/`SEEK_HOLE` 稀疏拷贝，已移除 `postCopy` 前冗余 `fsync`）并重置 UUID，异常时自动回退直接格式化。
* **挂载选项白名单**：挂载前按 `fsType` 执行 `ValidateMountFlags` 严格白名单校验，拒绝空值、逗号、空白、NUL、未知选项以及会破坏写持久化保证的不安全选项（`barrier=0`、`nobarrier`、`data=writeback`）。
* **预分配厚置备（`preallocate: "true"`）**：建卷与扩容时通过 `fallocate(2)` 预先分配完整后端物理块并落盘，彻底避免稀疏镜像超售导致的底层存储池 `ENOSPC` 写失败与文件系统强制只读。
* **LUKS2 卷级加密（`encrypted: "true"`）与防误格式化保护**：通过 `cryptsetup --type luks2 --key-file -` 经 stdin 传递口令（绝不落盘或出现在命令行/日志），映射设备名为 `loop-csi-<sha256[:16]>`。口令由 kubelet 通过 `NodePublishVolumeRequest.Secrets` 直传节点，控制器 `ClusterRole` **零 `secrets` RBAC 权限**。加密文件系统首次格式化后会写入 `.fs.initialized` 哨兵标记，后续若因底层异常导致主超级块暂时不可读，节点直接返回 `DataLoss` 拒绝重新 `mkfs`，防止数据被覆盖清空。
* **单卷 cgroup v2 QoS**：启用 `podInfoOnMount: true` 且挂载 `/sys/fs/cgroup` 时，节点解析 Pod cgroup v2 目录（兼容 cgroupfs 与 systemd slice，缓存路径并限制回退遍历深度为 5 层），向 `io.max` 写入 `<major>:<minor> rbps=... wbps=... riops=... wiops=...`（LUKS2 卷同时作用于 `dm-crypt` 与底层设备）。通过 `VolumeAttributesClass` 下发的变更持久化至 `attrs.json` 并经信箱即时生效。

---

## 6. 控制器高可用、在线冻结与控制面规模优化

* **高可用与拓扑容量调度**：默认 2 副本控制器（`RollingUpdate` + 软 `podAntiAffinity` + `PodDisruptionBudget(minAvailable: 1)`），sidecar 启用 K8s 选主。启用 `--enable-topology=true`（默认）时声明 `<driverName>/pool-<pool>` 拓扑键兼容 `WaitForFirstConsumer`；启用 `storageCapacity: true` 时结合 `--pool-reserve-percent` 与 `--overprovision-ratio` 上报 `CSIStorageCapacity`。
* **宿主机侧自动在线冻结（`allowLiveCopy` / `allowLiveClone`）与 Fail-Closed 一致性保护**：对读写挂载中的卷创建快照/克隆默认拒绝，除非开启 `allowLiveCopy` / `allowLiveClone` 或适用原子 `reflink` / `cephfs-snapdir`。开启后控制器经节点信箱自动协调 `FIFREEZE`/`FITHAW`；若持锁节点未在 `freezeWait` 内响应 `freeze.ack`（默认返回 `Aborted` 供 sidecar 重试）或源卷为无法内核冻结的原始块卷（默认返回 `FailedPrecondition`），系统默认 **fail-closed 拒绝降级为非冻结拷贝**，仅在 StorageClass/SnapshotClass 显式设置 `allowUnfrozenLiveCopy: "true"` 时才允许回退为崩溃一致性拷贝。
* **快照并发读/删锁保护、元数据互斥与删除回收站**：从快照恢复卷时对快照 `disk.img` 持有共享 OFD 锁（`F_RDLCK`），`DeleteSnapshot` 则要求独占锁（`F_WRLCK`），避免恢复过程中快照被并发删毁；扩容与 `ControllerModifyVolume` 通过每卷 `.meta.lock` OFD 锁串行化保护 `volume.json`/`attrs.json`；配置 `--trash-retention` 后 `DeleteVolume` 将卷原子移入 `<pool>/.trash/`，到期由 GC 清理，期间可通过 `loop-csi inspect --restore-trash` 完整恢复。

```mermaid
sequenceDiagram
    participant CTRL as loop-csi-controller
    participant POOL as 共享池 (.nodes/node/inbox/)
    participant AGENT as 持锁节点代理 (node_agent)
    participant FS as 挂载点文件系统 (ext4 / xfs)

    CTRL->>POOL: 1. 投递 vol.freeze 请求 (携带 {id, durationMs})
    AGENT->>POOL: 2. 按 freezePollInterval (100ms) stat 信箱目录，检测变更后读取请求
    AGENT->>FS: 3. 执行 ioctl(FIFREEZE) 冻结文件系统并落盘脏页
    AGENT->>POOL: 4. 写入 <volDir>/freeze.ack (携带 {id, node, error?})
    CTRL->>POOL: 5. 在剩余冻结截止时间内执行稀疏拷贝 (受 --copy-bandwidth-limit 限速)
    CTRL->>POOL: 6. 拷贝完成校验 freeze.ack 未过期 (防 ErrFreezeExpired 撕裂)，删除 vol.freeze
    AGENT->>FS: 7. 检测到请求移除 (或到期前)，执行 ioctl(FITHAW) 恢复业务写入
```

> 节点启动后在 `--legacy-freeze-window`（默认 `10m`）内同时兼容轮询旧版按卷存放的 `freeze.req`，确保滚动升级平滑过渡。`ControllerModifyVolume` 同样通过信箱投递 `<volume>.attrs` 使 QoS 与 trim 参数即时生效。

* **控制面大规模性能优化**：
  * **16 并发分片遍历（`internal/driver/layout.go`）**：`enumerateLayout` 使用 16 worker 并行扫描 256 个 L0 分片目录，显著缩短大规模存储池冷启动建索引耗时。
  * **无锁 Singleflight 索引刷新（`internal/driver/index.go`）**：`ListVolumes` / `ListSnapshots` 基于内存有序切片 + 字典序游标（`next_token`）实现无漏项分页（百万卷翻页 `1.55 µs`）；`ensureFresh` 仅在内存中原子切换快照时加锁，不在持锁期间遍历远程存储，消除尾延迟毛刺。
  * **请求级节点租约缓存（`nodelease.go` / `controller.go` / `inspect.go`）**：单次 `ListVolumes` 与 `InspectPools` 按节点缓存租约活性并合并 `pathsOf()` 探测，大幅减少共享文件系统 `Lstat` RPC。
* **控制器校验与命令安全**：`CreateVolume` 仅在容量兼容时保持幂等；存在任何锁、活跃租约或 CephFS 快照时拒绝 `DeleteVolume`；外部命令（`mkfs.*`、`e2fsck`、`resize2fs`、`tune2fs`、`xfs_*`、`cryptsetup`、`dmsetup`）仅从固定 root 属主系统目录解析，使用最小化净空环境、超时控制并以 `--` 终止选项；按卷/快照分段加锁避免全局串行与克隆/快照 AB-BA 死锁。

---

## 7. 节点内部机制与可观测性

* **事件驱动零分配挂载表缓存与 `MountState` 快路径**：`/proc/self/mountinfo` 解析一次后常驻内存映射，通过结构体内置 `pollFD` 零堆分配检测 `POLLPRI` 挂载命名空间变更后才重读；`MountState` 优先使用 `filepath.Clean(path)` 直接命中内存表，避免每次查询触发 8–10 次 `EvalSymlinks`/`Lstat`。
* **30× 低频卷协程**：启用节点聚合租约且未开启周期 `FITRIM` 时，单卷协程按 `attrsResync`（`5m`）而非 `leaseInterval`（`10s`）唤醒，并在内存状态中缓存 `poolRoot`。
* **内核级路径安全（`openat2`）**：存储池与插件状态目录下的所有文件打开统一经单次 `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)` 完成；目录创建/重命名/删除前先逐级执行 `Lstat` 校验（`ensurePoolPathSafe`）。
* **可观测性**：设置 `--metrics-addr`（Helm 默认 `:9809`）时，控制器与节点基于独立 `prometheus.Registry` 暴露 `/metrics` 与 `/healthz`，完整指标字典请参见 [docs/deployment.md](deployment.md#prometheus-监控指标字典)。

---

## 8. 存储后端兼容性矩阵

| 特性 | IBM Storage Scale (GPFS) | VAST Data (NFS) | CephFS (`ceph.ko`) |
| :--- | :--- | :--- | :--- |
| **`ioBackend` 与 `directIO`** | **`ioBackend: nbd` 或 `auto`（推荐）**：安全启用 `directIO: required` + 4 MiB 对齐写合并器；配合 `node.hostNetwork: true` 支持无上限 `/dev/nbdN`、在线扩容与零中断重启重连，并发 4K 随机读提升 **12–29×**。<br>**`ioBackend: loop`（默认）**：必须设为 `"off"`（或 `preferred`），`statfs(0x47504653)` 保护会拦截 `O_DIRECT` 防止 `mmfs26 dioRdWr` 崩溃（需确认宿主机内核不受 IBM APAR `IJ60020` 影响）。 | 推荐 `ioBackend: loop` + `directIO: required`（已在 VAST NFSv3 验证 `DIO=1`；生产建议 `nfsvers=4.1/4.2` + `hard`）。 | 推荐 `ioBackend: loop` + `directIO: required` / `preferred`。 |
| **跨节点 OFD 锁** | 已验证（GPFS 分布式令牌锁 + 90s 节点租约 + 服务端时钟校准 + 主动自隔离）。 | 已验证（切勿使用 `nolock`）。 | MDS 会话锁。 |
| **`FITRIM` 空间回收** | 已验证（`loop` 与 `nbd` 均通过 `FALLOC_FL_PUNCH_HOLE` 实测回收空闲块）。 | NFSv3 / v4.1 不支持回收；NFSv4.2 取决于服务端 `DEALLOCATE` 支持。 | 支持（RADOS 对象打洞回收）。 |
| **快照策略** | `auto` / `copy`（在线卷由控制器经信箱自动协调 `FIFREEZE`/`FITHAW`）。 | `auto`（NFSv4.2 支持 `CLONE` 时使用 `reflink`，否则回退 16 MiB 稀疏拷贝）。 | `cephfs-snapdir`（`.snap/<name>`）。 |

---

## 9. 与设计方案的差异说明

当前实现基于 [docs/implementation-plan.md](implementation-plan.md) 演进落地，以下几点与原方案存在差异：

* **声明文件**：保留按卷存放的 `disk.img.lease` 作为静态声明（每次发布仅写一次，不再续期），未另建 `claim.json`，保证旧版存储池零迁移且新旧节点互通。
* **按卷协程**：仍保留按卷协程处理周期 `FITRIM`、`attrs.json` 同步与冻结期间轮询；在节点聚合租约启用且无周期 trim 时已将唤醒周期放宽至 `5m`（空闲共享存储 I/O 全部收敛至单一节点代理）。
* **信箱通知**：节点代理按 `--freeze-poll-interval` 对信箱目录执行 `stat`，仅在 `mtime` 变更（或至少每秒一次）时重读；未使用 `inotify`，因为 GPFS/NFS 上 `inotify` 无法感知跨节点写入。
* **暂存区**：仅镜像级别大临时文件放入 `.staging/`；小元数据临时文件留在目标同级目录，确保单目录原子重命名。
* **`openat2`**：覆盖存储池与状态目录下所有文件打开；目录创建/重命名/删除仍先逐级 `Lstat` 校验再按路径执行，且存储池根目录按次打开不长期持有 fd，防止共享文件系统重新挂载后旧 fd 失效。
* **内存索引**：每池每种对象采用单一有序切片 + 无锁 Singleflight 按 TTL 刷新（百万卷单页查询约 `1.55 µs`），无需 64 路分片。
* **加密、快照元数据与租约参数**：LUKS2 实际采用 `argon2id` 64 MiB 内存配额并配合全局 2 并发信号量（未使用 `mlock`）；文件快照元数据文件名为 `meta.json`；默认节点租约过期阈值 `leaseTTL` 为 `90s`（严格大于默认 `60s` NBD 断连重连宽限期）。
