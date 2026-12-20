# 开发、构建与发布指南

本文档汇总 **loop-csi** 的本地开发命令、运行时与内核 E2E 依赖清单，以及 CI 校验与多架构镜像 / Helm Chart 发布流程。集群验证与多存储性能基准请参见 [docs/testing.md](testing.md)。

---

## 1. 本地常用命令

| 命令 | 说明 |
| :--- | :--- |
| `make test` | 运行带 `-race` 竞态检测的全量 Go 单元测试（覆盖 `cmd/loop-csi`、`internal/driver`、`pkg/loopdev`、`pkg/nbddev`） |
| `make vet` | 同时执行宿主机平台与 `GOOS=linux` 的 `go vet ./...` 静态检查 |
| `make lint` | 执行 `golangci-lint run` 静态代码审查 |
| `make build` | 构建静态 Linux 二进制产物至 `bin/loop-csi` |
| `make helm-lint` | 校验并多组合渲染 `charts/loop-csi` Helm Chart |
| `make test-e2e-linux` | 在特权 Docker 容器中运行真实 Linux 内核 loop E2E 测试套件（[hack/loop-csi-e2e.sh](../hack/loop-csi-e2e.sh)） |

> 在已加载 `nbd` 模块且具备 `hostNetwork` 的特权 Linux 节点/容器上，可直接运行真实内核 NBD 扩容与重启重连测试：
> `LOOP_CSI_E2E_NBD=1 go test -v -run TestE2ENBD ./pkg/nbddev`

---

## 2. 运行时镜像与 E2E 依赖

* **运行时容器镜像（[Dockerfile](../Dockerfile)）**：基于 `debian:bookworm-slim`，预装：
  * `e2fsprogs`：`mkfs.ext4`、`e2fsck`、`resize2fs`、`tune2fs`
  * `xfsprogs`：`mkfs.xfs`、`xfs_growfs`、`xfs_admin`
  * `cryptsetup-bin` / `dmsetup`：LUKS2 加密卷格式化/解锁与在线扩容
* **特权内核 E2E 容器（[hack/loop-csi-e2e.sh](../hack/loop-csi-e2e.sh)）**：执行 `E2E|Linux` 测试前自动校验 `mkfs.ext4`、`debugfs`、`mkfs.xfs`、`cryptsetup` 与 `dmsetup` 可用性，并需要 `/dev/loop-control` 与支持 `O_DIRECT` + `FALLOC_FL_PUNCH_HOLE` 的底层文件系统。
* **Helm Chart 渲染矩阵**：`make helm-lint` 覆盖默认 HA（`controller.replicas=2`）、单副本（`controller.replicas=1`）、`node.hostNetwork`、`metrics.serviceMonitor.enabled=true`、`storageCapacity`/`enableTopology` 条件 RBAC、`snapshotClasses`、`sidecars.resources` 深度合并以及 `ioBackend`、`volumeBindingMode`、`mountOptions`、`fsType`、`volumeMode`、`encrypted`、`iopsLimit` 等 StorageClass 参数组合。

---

## 3. CI 门禁与发布流程

* **持续集成（[.github/workflows/ci.yml](../.github/workflows/ci.yml)）**：自动执行 `make vet`、`make test`、`make build`、`make helm-lint`、`golangci-lint` 及特权 Linux 内核 E2E 测试（`make test-e2e-linux`）。
* **版本发布（[.github/workflows/release.yml](../.github/workflows/release.yml)）**：由 `v*` Git 标签或 `workflow_dispatch` 触发；构建多架构镜像（`linux/amd64`、`linux/arm64`），以去除前缀 `v` 后的语义化版本号推送至 `ghcr.io/scclabs/loop-csi`，同时打包推送对应 `--version` 与 `--app-version` 的 OCI Helm Chart 至 `oci://ghcr.io/scclabs/charts`。
