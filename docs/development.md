# 开发与发布指南

## 本地常用命令

```bash
make test             # 运行带 -race 检测的单元测试
make vet              # 宿主机与 GOOS=linux 的 go vet 检查
make lint             # golangci-lint 静态检查
make build            # 构建静态 Linux 二进制文件 -> bin/loop-csi
make helm-lint        # 校验并渲染 charts/loop-csi
make test-e2e-linux   # 在特权 Docker 容器中运行真实 Linux 内核 loop E2E 测试
```

集群端到端验证（`hack/loop-csi-cluster-verify.sh`）与性能基准测试（`hack/loop-csi-bench.sh`）请参见 [docs/testing.md](testing.md)。

## 运行时与内核 E2E 依赖

- **运行时镜像（[Dockerfile](../Dockerfile)）**：基于 `debian:bookworm-slim`，预装 `e2fsprogs`（`mkfs.ext4`、`e2fsck`、`resize2fs`、`tune2fs`）、`xfsprogs`（`mkfs.xfs`、`xfs_growfs`、`xfs_admin`）以及 `cryptsetup-bin` / `dmsetup`（用于 LUKS2 的 `cryptsetup` 与在线扩容的 `dmsetup`）。
- **特权 E2E 容器（[hack/loop-csi-e2e.sh](../hack/loop-csi-e2e.sh)）**：在运行 `E2E|Linux` 测试前校验 `mkfs.ext4`、`debugfs`、`mkfs.xfs` 与 `cryptsetup`（`e2fsprogs`、`xfsprogs`、`cryptsetup-bin`）。
- **Helm Chart 校验**：使用 `helm lint` 与 `helm template` 覆盖默认高可用（`controller.replicas=2`）、单副本（`controller.replicas=1`）、`metrics.serviceMonitor.enabled=true`、`storageCapacity`/`enableTopology` 开关组合（条件 RBAC）、`snapshotClasses`、`sidecars.resources` 覆盖以及各类 StorageClass 参数（`volumeBindingMode`、`mountOptions`、`fsType`、`volumeMode`、`encrypted`、`iopsLimit`）。

## CI 与发布流程

- **持续集成**（[.github/workflows/ci.yml](../.github/workflows/ci.yml)）：执行 `make vet`、`make test`、`make build`、`make helm-lint`、`golangci-lint` 以及特权 Linux 内核 E2E 测试（`make test-e2e-linux`）。
- **版本发布**（[.github/workflows/release.yml](../.github/workflows/release.yml)）：由 `v*` 标签（或 `workflow_dispatch`）触发；构建多架构镜像（`linux/amd64`、`linux/arm64`），以去除前缀 `v` 后的语义化版本号作为镜像标签推送至 `ghcr.io/scclabs/loop-csi`，同时打包并推送对应 `--version` 与 `--app-version` 的 Helm Chart 至 `oci://ghcr.io/scclabs/charts`。
