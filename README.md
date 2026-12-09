# loop-csi

`loop-csi`（CSI 驱动名称 `loop.csi.scclabs.dev`）是基于共享文件系统（**IBM Storage Scale / GPFS**、**VAST Data NFS**、**CephFS**）中稀疏磁盘镜像（`disk.img`）的 Kubernetes **ReadWriteOnce** CSI 存储驱动，支持 `ext4`、`xfs` 文件系统卷以及原始块（`Block`）卷。

## 概述

在配备了共享并行文件系统但缺少分布式块存储（或受限于单节点块设备挂载数量上限）的集群中，容器沙箱（overlayfs `upperdir`）、CI/CD 构建缓存、嵌入式数据库等有状态工作负载往往会受到远程元数据服务（MDS）小文件开销的影响，或缺失完整的 POSIX、`RENAME_WHITEOUT` 及 `trusted.*` xattr 语义。

`loop-csi` 通过运行在宿主机上的特权节点 DaemonSet，使用 Linux loop 设备挂载每个 `disk.img`，在保持业务 Pod 非特权运行的同时，提供本地 `ext4`/`xfs` 语义、硬容量与 inode 隔离、在线扩容、快照与克隆、可选 LUKS2 加密、单卷 cgroup v2 QoS 以及 O(1) 快速删除能力。

详细特性清单请参见 [docs/features.md](docs/features.md)。

## 快速开始

```bash
helm upgrade --install loop-csi oci://ghcr.io/scclabs/charts/loop-csi \
  --namespace loop-csi-system --create-namespace \
  --set pools[0].name=vast \
  --set pools[0].path=/mnt/vast/loop-csi \
  --set storageClasses[0].name=shared-loop-vast \
  --set storageClasses[0].pool=vast
```

完整的 `values.yaml` 配置示例、StorageClass/SnapshotClass 参数说明以及 IBM Storage Scale（GPFS）注意事项，请参见 [docs/deployment.md](docs/deployment.md)。

## 文档导航

| 文档 | 内容说明 |
| --- | --- |
| [docs/features.md](docs/features.md) | 核心能力与特性说明：三层单写隔离、多文件系统、Direct I/O、只读模式、临时卷、LUKS2 加密、QoS、高可用与可观测性 |
| [docs/architecture.md](docs/architecture.md) | 存储池目录布局、三层单写隔离、文件系统与加密、发布模式、控制器高可用/拓扑/容量/在线冻结、节点内部实现与后端兼容性矩阵 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、`values.yaml` 示例、配置参数、原始块卷、RBAC 权限、安全说明与旧版升级指南 |
| [docs/testing.md](docs/testing.md) | 单元测试、内核 E2E、多节点集群验证（`hack/loop-csi-cluster-verify.sh`）与性能基准测试结果 |
| [docs/development.md](docs/development.md) | 本地 `make` 命令、运行时与内核 E2E 依赖、CI 检查与发布流程 |
| [docs/implementation-plan.md](docs/implementation-plan.md) | 架构重构与性能优化实施方案：外部解耦、架构简化、契约对齐、规模/性能优化、安全加固与缺陷修复清单 |

## 许可证

Apache License 2.0
