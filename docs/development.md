# Development & Release

## Local Commands

```bash
make test             # Unit tests with -race
make vet              # Host + GOOS=linux go vet
make lint             # golangci-lint
make build            # Static Linux binary -> bin/loop-csi
make helm-lint        # Lint and template charts/loop-csi
make test-e2e-linux   # Real Linux kernel loop E2E in privileged Docker
```

For cluster verification (`hack/loop-csi-cluster-verify.sh`) and benchmarking (`hack/loop-csi-bench.sh`), see [docs/testing.md](testing.md).

## Runtime & Kernel E2E Dependencies

- **Runtime image ([Dockerfile](../Dockerfile))**: Built on `debian:bookworm-slim` with `e2fsprogs` (`mkfs.ext4`, `e2fsck`, `resize2fs`, `tune2fs`), `xfsprogs` (`mkfs.xfs`, `xfs_growfs`, `xfs_admin`), and `cryptsetup-bin` (`cryptsetup` for LUKS2).
- **Privileged E2E container ([hack/loop-csi-e2e.sh](../hack/loop-csi-e2e.sh))**: Verifies `mkfs.ext4`, `debugfs`, `mkfs.xfs`, and `cryptsetup` (`e2fsprogs`, `xfsprogs`, `cryptsetup-bin`) before running `E2E|Linux` tests.
- **Chart checks**: Validate changes across default HA (`controller.replicas=2`), single-replica (`controller.replicas=1`), `metrics.serviceMonitor.enabled=true`, `storageCapacity`/`enableTopology` on and off (conditional RBAC), `snapshotClasses`, `sidecars.resources` overrides, and StorageClass parameters (`volumeBindingMode`, `mountOptions`, `fsType`, `volumeMode`, `encrypted`, `iopsLimit`) with `helm lint` and `helm template`.

## CI & Release

- **CI** ([.github/workflows/ci.yml](../.github/workflows/ci.yml)): runs `make vet`, `make test`, `make build`, `make helm-lint`, `golangci-lint`, and privileged Linux kernel E2E (`make test-e2e-linux`).
- **Release** ([.github/workflows/release.yml](../.github/workflows/release.yml)): triggered on `v*` tags (or `workflow_dispatch`); builds multi-arch images (`linux/amd64`, `linux/arm64`) tagged without the leading `v` (e.g. `0.2.0`) to `ghcr.io/scclabs/loop-csi` and packages/pushes the Helm chart with matching `--version` and `--app-version` to `oci://ghcr.io/scclabs/charts`.
