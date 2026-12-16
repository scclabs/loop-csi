# loop-csi 架构与存储后端指南

`loop-csi`（CSI 驱动名称 `loop.csi.scclabs.dev`）可将共享并行文件系统（**IBM Storage Scale / GPFS**、**VAST Data NFS**、**CephFS**）上的目录转换为标准的 Kubernetes `ReadWriteOnce` CSI 存储类，底层由稀疏 `ext4` 或 `xfs` 磁盘镜像支撑，同时支持原始 `Block` 卷、CSI 内联临时卷、LUKS2 加密以及单卷 cgroup v2 I/O QoS。

## 1. 存储池磁盘布局

每个配置的存储池（`--pool=<name>=<path>`）必须在所有控制器 Pod 与所有节点 DaemonSet 宿主机上挂载到完全相同的路径。对象按名称 SHA-256 的前两个字节（十六进制 `<h0>/<h1>`）分散到两级 256 分片目录中，即使单池达到 $10^6$ 个卷，单个叶目录也不会超过数十个条目：

```text
<pool_root>/
├── volumes/<h0>/<h1>/<volume>/
│   ├── disk.img          # 稀疏 ext4/xfs（或 LUKS2 封装）镜像（4 KiB 块，F_OFD_SETLK 锁目标）
│   ├── disk.img.lease    # 读写归属声明（node、bootID、volumeID、device、acquired），每次发布写入一次
│   ├── volume.json       # 创建元数据（capacity、copyMethod、source、VolumeParams）
│   ├── attrs.json        # 可选的可变覆盖参数（trim 配置、QoS 限速）
│   ├── uuid.pending      # 临时标记：XFS UUID 待首次读写发布时重置
│   └── .snap/<snap>/     # （仅 cephfs-snapdir 策略）CephFS 快照视图
├── snapshots/<h0>/<h1>/<snap>/{disk.img,meta.json}   # reflink/copy 快照
├── ephemeral/<h0>/<h1>/<volume>/                     # CSI 内联临时卷
├── .nodes/
│   ├── <node>.lease      # 节点租约：每节点每存储池唯一心跳文件
│   └── <node>/inbox/     # 控制器 -> 节点控制请求：<volume>.freeze、<volume>.attrs
├── .staging/             # 大体积临时文件（镜像创建、拷贝）重命名前的暂存目录
├── .templates/           # 预格式化模板镜像，按文件系统/容量/mkfs 参数缓存
└── .gc.lock              # OFD 锁，用于选举唯一执行 GC 的控制器副本
```

使用旧版扁平布局（`<pool>/<volume>`、`<pool>/.snapshots/<snap>`、`<pool>/.ephemeral/<volume>`）创建的存量存储池可原地继续使用：查找时优先访问分片路径，不存在时回退至旧版路径，所有新建对象一律写入分片目录，无需数据迁移。

`.staging/` 用于存放镜像级别的临时文件；当其与目标位于不同文件系统（`EXDEV`）时，拷贝会自动回退到目标同级目录创建临时文件。小体积元数据临时文件（`.*.tmp-*`）直接保留在目标文件同级目录。周期性孤儿 GC（`--orphan-cleanup-interval`、`--orphan-min-age`）仅扫描 `.staging/` 与旧版遗留路径，开销不会随存储池规模增长；`loop-csi inspect --clean-temp` 则执行全量扫描清理。同一 GC 流程还会回收失联节点的 CSI 临时卷（无 OFD 锁，且卷声明与节点租约过期超过 `--orphan-ephemeral-grace`）；多副本控制器场景下仅持有 `.gc.lock` 的副本执行 GC。

## 2. 三层单写隔离（Fencing）

由于底层存储池是 `ReadWriteMany` 共享文件系统，`loop-csi` 在三个独立层次上强制保证单写互斥：

1. **针对 `disk.img` 的内核 OFD 锁（`F_OFD_SETLK`）**：`NodePublishVolume` 在 `disk.img` 的打开文件描述（open file description）上获取 `F_WRLCK`（只读挂载时为 `F_RDLCK`），并将该持锁 fd 直接交给 Linux `loop` 驱动（`LOOP_CONFIGURE`）。由于 OFD 锁绑定在内核 `struct file` 而非进程 PID 上，跨节点锁在 `loop-csi` DaemonSet 重启期间依然保持有效，并在卸载时通过 `LO_FLAGS_AUTOCLEAR` 自动释放。只读 `raw` 发布没有挂载点来保持设备打开，因此其 loop 设备不启用 autoclear，在 unpublish 时显式解绑。
2. **静态卷声明与节点聚合租约**：读写发布仅写入一次卷声明（`disk.img.lease`）。存活性由节点租约 `<pool>/.nodes/<node>.lease` 维持——每个节点上的单一代理协程每 `leaseInterval`（默认 `10s`）为该节点在该存储池中的所有卷统一续期一次。只要声明自身时间戳在 `leaseTTL`（默认 `45s`）内，或持有者的节点租约未过期且 `bootID` 一致（节点重启后不会延续旧声明的存活性），该声明即视为存活。由此，空闲态共享文件系统 I/O 从“每卷一次写入”降为“每节点每池一次小写入”。该机制依赖节点间 NTP/chrony 时钟同步。卸载时会先停止卷协程再删除声明；节点在某存储池中无活跃卷时自动移除对应节点租约。若续期持续失败超过 `leaseTTL`，`NodeGetVolumeStats` 会将该卷标记为异常（abnormal）。
3. **`ext4` 多挂载保护（`mmp`）**：`ext4` 卷默认开启（可通过 `mmp: "false"` 关闭）。

## 3. 文件系统、加密、挂载选项与 QoS

- **文件系统（`fsType`）**：
  - `ext4`（默认）：使用 `mkfs.ext4 -F -q -b 4096 -m <reservedBlocksPercentage, 默认 0> [-i <bytesPerInode>] -O ^orphan_file,metadata_csum_seed[,mmp] -E lazy_itable_init=1,lazy_journal_init=1,nodiscard[,mmp_update_interval=5]` 格式化，配合 `e2fsck -p` 与 `resize2fs`。
  - `xfs`：使用 `mkfs.xfs -f -b size=4096 -s size=4096` 格式化，配合 `xfs_growfs` 与 `xfs_admin`。
  - **UUID 重置**：快照恢复、克隆及模板拷贝出来的卷都会生成新的文件系统 UUID，从而允许副本与源卷在同一节点同时挂载。对于 `ext4`（始终启用 `metadata_csum_seed`），驱动在进程内直接重写主备超级块中的 UUID 并将 MMP 块置为干净状态，耗时约 1 毫秒，无需调用 `tune2fs` 且无 MMP 等待；其余镜像回退使用 `tune2fs -U random`。对于 `xfs`，驱动执行 `xfs_admin -U generate` 并回读超级块校验，因为当日志为脏（在线拷贝）时 `xfs_admin` 会以退出码 0 退出但实际不修改 UUID；此时驱动会写入 `uuid.pending` 标记，由节点在首次读写发布时先通过 `nouuid` 挂载/卸载重放日志，再完成 UUID 重置。
- **模板镜像池（`--image-templates`，默认开启）**：按文件系统、容量与 mkfs 选项组合，首个卷会格式化到 `<pool>/.templates/` 中作为模板；后续同规格卷直接从模板克隆（底层支持 reflink 时使用 `FICLONE`，否则按 4 MiB 分块执行 `SEEK_DATA`/`SEEK_HOLE` 稀疏拷贝）并赋予新 UUID。若模板路径发生异常则回退为直接格式化。每个存储池最多保留 64 个模板。
- **挂载选项（`mountOptions`）**：挂载前按文件系统类型执行严格白名单校验（`ValidateMountFlags`），拒绝空值、逗号、空白字符、NUL 字节及未知选项。
- **LUKS2 加密（`encrypted: "true"`）**：通过 `cryptsetup`（`--type luks2 --key-file -` 经由标准输入传递口令，绝不出现在命令行、临时文件或日志中）格式化并打开已绑定的 loop 设备，映射名称为 `loop-csi-<sha256[:16]>`。口令由 kubelet 通过 `NodePublishVolumeRequest.Secrets`（对应 `csi.storage.k8s.io/node-publish-secret-name` 与 `node-publish-secret-namespace`）直接下发，控制器 `ClusterRole` 拥有**零 `secrets` RBAC 权限**。
- **单卷 cgroup v2 QoS**：在启用 `podInfoOnMount: true` 且挂载宿主机 `/sys/fs/cgroup`（`--cgroup-root=/sys/fs/cgroup`）的前提下，节点插件会解析业务 Pod 的 cgroup v2 目录（兼容 cgroupfs 与 systemd slice 命名），并将 `<major>:<minor> rbps=... wbps=... riops=... wiops=...` 写入 `io.max`。通过 `VolumeAttributesClass`（`volumeAttributesClass.enabled`）进行的动态变更会持久化至存储池中的 `attrs.json`。

## 4. 发布模式（仅 Publish 的 CSI 节点实现）

由于 kubelet 不会向 `NodeStageVolume` 传递 `readonly` 标志，`NodeGetCapabilities` 有意省略了 `STAGE_UNSTAGE_VOLUME`，由 `NodePublishVolume` 统一分流处理：

- **读写模式（`ModeReadWrite`）**：获取 `F_WRLCK` → 校验租约 → 若超级块置有 `Errors` 标志则执行 `fsck` → 绑定 loop 设备（4096 块大小，通过 `LOOP_GET_STATUS64` 回读验证 `LO_FLAGS_DIRECT_IO`，开启 `LO_FLAGS_AUTOCLEAR`）→ 若为加密卷则解锁 LUKS2 映射 → 挂载 `ext4` 或 `xfs`（附带经校验的 `mountOptions`）→ 若镜像已扩容则扩展文件系统 → 应用 cgroup v2 `io.max` QoS → bind-mount 到目标路径。
- **只读挂载模式（`readOnlyMode: mount`，默认）**：获取 `F_RDLCK` → 校验租约 → 绑定只读 loop 设备 → 挂载 `ext4`（`ro,noload,noatime`）或 `xfs` → 只读 bind-mount 到目标路径。
- **只读原始镜像模式（`readOnlyMode: raw`）**：获取 `F_RDLCK` → 校验租约 → 绑定不带 autoclear 的只读缓冲 loop 设备（仅用于持有内核锁，不挂载文件系统）→ 将节点本地私有空目录只读 bind-mount 到目标路径，并仅将 `disk.img` 单文件只读 bind-mount 到 `<target>/disk.img`（隐藏 `volume.json`、`attrs.json`、`disk.img.lease`、`.snap/*` 等同级元数据）。适用于非特权用户态镜像读取器（如 `ext4` 镜像导出或离线备份任务）。

超级块仅在获取文件锁之后读取，且每次新发布前节点都会复检存储池是否仍位于共享文件系统上。节点侧对未知的 volume-context 键采取宽容忽略策略（以兼容滚动升级期间的新版控制器），而控制器仍会严格拒绝未知的 StorageClass 参数。

## 5. 控制器高可用、拓扑、容量与在线冻结

- **控制器高可用**：默认运行 2 个副本（`controller.replicas: 2`），采用 `RollingUpdate` 策略、软性 `podAntiAffinity`、`PodDisruptionBudget`（`minAvailable: 1`），并在 `csi-provisioner`、`csi-resizer` 与 `csi-snapshotter` 中启用选主。
- **拓扑与存储容量**：当 `--enable-topology=true`（默认）时，`IdentityServer` 声明 `VOLUME_ACCESSIBILITY_CONSTRAINTS`，卷与节点使用 `<driverName>/pool-<pool>` 拓扑键（兼容 `volumeBindingMode: WaitForFirstConsumer`）。开启 `storageCapacity: true` 时，`csi-provisioner --enable-capacity` 会结合 `--pool-reserve-percent` 与 `--overprovision-ratio` 发布 `CSIStorageCapacity` 对象。
- **宿主机侧自动在线冻结（`allowLiveCopy` / `allowLiveClone`）**：对正在读写挂载的卷执行快照或克隆默认被拒绝，除非在 `VolumeSnapshotClass` 上开启 `allowLiveCopy: true`、在 `StorageClass` 上开启 `allowLiveClone: true`，或适用原子 `reflink` / `cephfs-snapdir` 策略。开启后，控制器向持有节点信箱（`<pool>/.nodes/<node>/inbox/`）投递 `<volume>.freeze`；节点代理按 `--freeze-poll-interval`（默认 `100ms`，每池仅一次 `stat`，仅在目录变更时重读）检测信箱，执行 `FIFREEZE` 并写入 `freeze.ack`。节点启动后在 `--legacy-freeze-window`（默认 `10m`）内还会同时兼容轮询旧版按卷存放的 `freeze.req`，确保滚动升级期间平滑过渡。`ControllerModifyVolume` 同样向信箱投递 `<volume>.attrs`，使 QoS 与 trim 变更立即生效而无需等待下一次 `attrs.json` 同步。拷贝上下文严格受限于剩余冻结截止时间（`--freeze-timeout`，默认 `30s`）并校验 `freeze.ack` 未过期（`ErrFreezeExpired`），防止停滞拷贝在超时解冻后静默产出撕裂快照。可通过 `--copy-bandwidth-limit` 限制拷贝带宽。
- **控制器校验与安全加固**：
  - `CreateVolume` 仅在容量兼容时保持幂等：若已存在卷小于 `required` 或大于 `limit`，返回 `AlreadyExists`。
  - 只要存在任何锁、有效租约或 CephFS 快照，`DeleteVolume` 均会被拒绝。
  - 每次存储池操作都会复检底层文件系统，若共享存储未挂载则返回 `FailedPrecondition`。预期内的拒绝错误（`FailedPrecondition`、`Aborted`、`AlreadyExists`）以 info 级别记录日志。
  - 存储池路径、卷/快照名称及底层镜像文件均经过路径穿越（`..`）、符号链接（`O_NOFOLLOW`）与非常规文件（FIFO/设备节点）校验；外部命令（`mkfs.ext4`、`e2fsck`、`resize2fs`、`tune2fs`、`mkfs.xfs`、`xfs_growfs`、`xfs_admin`、`cryptsetup`、`dmsetup`）仅从固定的 root 属主系统目录解析，使用最小化净空环境、白名单约束、超时控制并以 `--` 终止选项。按卷/快照分段加锁支持不同卷并发执行，避免全局互斥串行化及克隆/快照 AB-BA 死锁。
- **列表分页**：`ListVolumes` 与 `ListSnapshots` 基于按存储池维护的内存有序名称索引（首次使用或每 30 秒重建一次，本副本的创建/删除会原地更新）与字典序游标（`next_token` 为本页最后一个 ID）实现分页，每次翻页仅需一次二分查找加上该页的元数据读取，并发增删不会导致漏项或重复。

## 6. 节点内部机制

- **挂载表缓存**：`/proc/self/mountinfo` 解析一次后存入内存映射，仅当对其 `poll(2)` 返回挂载命名空间变更事件（`POLLPRI`）时才重新解析，使卷统计与监控指标采集仅需一次内存查表，避免按卷重复解析整张挂载表。
- **路径安全**：在 Linux 上，存储池根目录或插件状态目录下的所有元数据与镜像文件打开操作均通过单次 `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)` 从锚定根目录完成，内核会直接拒绝检查与打开之间被替换为符号链接的组件。存储池根目录之上的符号链接由运维人员自行决定并正常跟随。目录创建、重命名与删除仍先执行逐级 `Lstat` 校验（`ensurePoolPathSafe`）再按路径执行。
- **Pod cgroup 缓存**：QoS 规则对应的 Pod cgroup 路径按 Pod 缓存并在使用时复检；`/sys/fs/cgroup` 回退遍历深度限制为 5 层。

## 7. 可观测性

当设置 `--metrics-addr` 时（二进制默认值为 `""` 即关闭；Helm Chart 默认传入 `--metrics-addr=:9809`），控制器与节点驱动 Pod 会基于独立的 `prometheus.Registry` 暴露 Prometheus `/metrics` 与 `/healthz`，通过 ClusterIP Service（`<release>-controller-metrics`、`<release>-node-metrics`）及可选的 `monitoring.coreos.com/v1` `ServiceMonitor` 对外提供。

主要指标族包括：`loop_csi_rpc_requests_total`、`loop_csi_rpc_duration_seconds`、`loop_csi_pool_bytes_total`、`loop_csi_pool_bytes_available`、`loop_csi_pool_usable`、`loop_csi_node_published_volumes`、`loop_csi_node_abnormal_volumes`、`loop_csi_node_lease_max_age_seconds`、`loop_csi_lease_renewal_failures_total`、`loop_csi_lock_conflicts_total`、`loop_csi_fsck_runs_total`、`loop_csi_trim_runs_total`、`loop_csi_trim_reclaimed_bytes_total`、`loop_csi_trim_duration_seconds`、`loop_csi_snapshot_operations_total`、`loop_csi_snapshot_duration_seconds`、`loop_csi_freeze_operations_total`、`loop_csi_freeze_duration_seconds`、`loop_csi_orphan_files_cleaned_total` 以及 `loop_csi_gc_orphan_ephemeral_deleted_total`。其中 `loop_csi_node_lease_max_age_seconds` 与 `loop_csi_lease_renewal_failures_total` 用于监控节点租约健康度。

## 8. 存储后端兼容性矩阵

| 特性 | IBM Storage Scale (GPFS) | VAST Data (NFS) | CephFS (`ceph.ko`) |
| --- | --- | --- | --- |
| **`directIO`** | **必须设为 `"off"`（或 `preferred`）**：`statfs(0x47504653)` 保护机制会拦截 `O_DIRECT` / `LO_FLAGS_DIRECT_IO`，防止 loop `kworker`（`current->mm == NULL`）发起异步 DIO 时触发 `mmfs26` `dioRdWr` 空指针崩溃。请确认宿主机内核不受 IBM APAR `IJ60020` 影响。 | 支持 `required`（已在 VAST NFSv3 验证 `DIO=1`；生产建议 `nfsvers=4.1/4.2` + `hard`）。 | 内核客户端支持 `required` / `preferred`。 |
| **跨节点 OFD 锁** | 已验证（GPFS 分布式令牌锁 + 45s 节点租约）。 | 已验证（切勿使用 `nolock`）。 | MDS 会话锁。 |
| **`FITRIM` 空间回收** | 已验证（卸载时通过 `FALLOC_FL_PUNCH_HOLE` 回收空闲块）。 | NFSv3 / v4.1 不支持回收；NFSv4.2 取决于服务端 `DEALLOCATE` 支持。 | 支持（RADOS 对象打洞回收）。 |
| **快照策略** | `auto` / `copy`（在线卷由控制器自动协调 `FIFREEZE`/`FITHAW`）。 | `auto`（NFSv4.2 支持 `CLONE` 时使用 `reflink`，否则回退稀疏 `copy`）。 | `cephfs-snapdir`（`.snap/<name>`）。 |

## 9. 与设计方案的差异说明

当前实现基于 [docs/implementation-plan.md](implementation-plan.md) 中的设计落地，以下几点与原方案存在差异：

- **声明文件**：保留按卷存放的 `disk.img.lease` 作为静态声明（每次发布仅写一次，不再续期），未另建 `claim.json`，从而使旧版存储池无需迁移且新旧节点可互通读取声明。
- **按卷协程**：仍保留按卷协程，但仅负责定时器任务（周期 trim、attrs 同步）及冻结期间轮询自身冻结请求；所有空闲态共享文件系统 I/O 均已收敛至单一节点代理。
- **信箱通知**：代理按轮询间隔对各信箱目录执行 `stat`，在 `mtime` 变更（或至少每秒一次）时重读目录；未使用 `inotify`，因为 GPFS/NFS 上 `inotify` 无法感知其他节点的写入。
- **暂存区**：仅镜像级别的大临时文件放入 `.staging/`；小元数据临时文件留在目标同级目录，保证重命名位于单目录内。
- **`openat2`**：锚定无符号链接解析覆盖存储池根目录与状态目录下的所有文件打开操作。目录创建、重命名与删除仍先做逐级校验再按路径执行，且存储池根目录按次打开而非长期持有 fd，防止共享文件系统重新挂载后旧 fd 失效。
- **内存索引**：每池每种对象使用单一有序切片加互斥锁并按 TTL 刷新，无需 64 路分片（$10^6$ 名称规模下单页查询约 2 µs）。
