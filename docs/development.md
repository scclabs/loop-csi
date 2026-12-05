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

## CI & Release

- **CI** ([.github/workflows/ci.yml](../.github/workflows/ci.yml)): runs `make vet`, `make test`, `make build`, `make helm-lint`, `golangci-lint`, and privileged Linux kernel E2E (`make test-e2e-linux`).
- **Release** ([.github/workflows/release.yml](../.github/workflows/release.yml)): triggered on `v*` tags (or `workflow_dispatch`); builds multi-arch images (`linux/amd64`, `linux/arm64`) tagged without the leading `v` (e.g. `0.1.0`) to `ghcr.io/scclabs/loop-csi` and packages/pushes the Helm chart with matching `--version` and `--app-version` to `oci://ghcr.io/scclabs/charts`.
