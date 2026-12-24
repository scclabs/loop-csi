IMG ?= ghcr.io/scclabs/loop-csi:latest
CONTAINER_TOOL ?= docker
GOARCH ?= $(shell go env GOARCH)
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

.PHONY: test
test: ## Run unit tests with race detector.
	go test -race ./...

.PHONY: vet
vet: ## Run go vet on host and Linux targets.
	go vet ./...
	GOOS=linux go vet ./...

.PHONY: lint
lint: ## Run golangci-lint.
	golangci-lint run

.PHONY: lint-fix
lint-fix: ## Run golangci-lint with --fix.
	golangci-lint run --fix

.PHONY: build
build: ## Build the static loop-csi binary for Linux.
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) \
		go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/loop-csi ./cmd/loop-csi

.PHONY: docker-build
docker-build: ## Build the loop-csi container image.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) \
		--build-arg VERSION=$(VERSION) -t $(IMG) .

.PHONY: docker-push
docker-push: ## Push the loop-csi container image.
	$(CONTAINER_TOOL) push $(IMG)

.PHONY: helm-lint
helm-lint: ## Lint and render charts/loop-csi across configuration matrix.
	helm lint charts/loop-csi --set pools[0].name=shared --set pools[0].path=/mnt/shared/loop-csi
	helm template loop-csi charts/loop-csi \
		--set pools[0].name=shared --set pools[0].path=/mnt/shared/loop-csi \
		--set storageClasses[0].name=shared-loop --set storageClasses[0].pool=shared >/dev/null
	@out=$$(helm template loop-csi charts/loop-csi \
		--set pools[0].name=gpfs --set pools[0].path=/fs1/loop-csi \
		--set controller.replicas=1 \
		--set storageCapacity=false --set enableTopology=false \
		--set volumeAttributesClass.enabled=true \
		--set orphanCleanupInterval=0 --set orphanMinAge=0 \
		--set copyBandwidthLimit=104857600 --set maxVolumesPerNode=1000000 \
		--set maxEphemeralVolumeSize=1073741824 --set maxConcurrentTrims=1000000 \
		--set node.hostNetwork=true --set node.healthPort=19808 --set node.metricsPort=19809 \
		--set trashRetention=24h --set selfFence=true \
		--set nbd.deadConnTimeout=60s --set nbd.requestTimeout=30s \
		--set nbd.coalesceMemoryLimit=256Mi --set nbd.requireNetlink=true \
		--set controller.extraEnv[0].name=GOMEMLIMIT --set controller.extraEnv[0].value=400MiB \
		--set node.extraEnv[0].name=GOMEMLIMIT --set node.extraEnv[0].value=800MiB \
		--set controller.terminationGracePeriodSeconds=75 --set node.terminationGracePeriodSeconds=120 \
		--set controller.topologySpreadConstraints[0].maxSkew=1 \
		--set controller.topologySpreadConstraints[0].topologyKey=topology.kubernetes.io/zone \
		--set controller.topologySpreadConstraints[0].whenUnsatisfiable=ScheduleAnyway \
		--set metrics.serviceMonitor.enabled=true \
		--set metrics.prometheusRule.enabled=true \
		--set sidecars.resources.csi-provisioner.limits.memory=256Mi \
		--set storageClasses[0].name=gpfs-nbd --set storageClasses[0].pool=gpfs \
		--set storageClasses[0].ioBackend=nbd --set storageClasses[0].directIO=required \
		--set storageClasses[0].writeCoalesce=sync --set storageClasses[0].preallocate=true \
		--set storageClasses[0].allowLiveClone=true --set storageClasses[0].allowUnfrozenLiveCopy=true \
		--set storageClasses[0].volumeBindingMode=WaitForFirstConsumer \
		--set storageClasses[0].mountOptions[0]=noatime --set storageClasses[0].fsType=xfs \
		--set storageClasses[0].encrypted=true --set storageClasses[0].bytesPerInode=1048576 \
		--set storageClasses[0].trimMinLength=1048576 --set storageClasses[0].iopsLimit=1000000 \
		--set storageClasses[0].bpsLimit=104857600 \
		--set storageClasses[1].name=gpfs-blk --set storageClasses[1].pool=gpfs \
		--set storageClasses[1].volumeMode=block \
		--set snapshotClasses[0].name=gpfs-snap --set snapshotClasses[0].allowLiveCopy=true \
		--set snapshotClasses[0].allowUnfrozenLiveCopy=true); \
	test -n "$$out" \
		&& printf '%s\n' "$$out" | grep -q 'kind: PrometheusRule' \
		&& printf '%s\n' "$$out" | grep -q -- '--trash-retention=24h' \
		&& printf '%s\n' "$$out" | grep -q -- '--nbd-require-netlink=true' \
		&& printf '%s\n' "$$out" | grep -q -- '--self-fence=true' \
		&& printf '%s\n' "$$out" | grep -q -- '--udev-rules-dir=/run/udev/rules.d' \
		&& printf '%s\n' "$$out" | grep -q 'value: 800MiB' \
		&& printf '%s\n' "$$out" | grep -q 'writeCoalesce: "sync"' \
		&& printf '%s\n' "$$out" | grep -q 'preallocate: "true"' \
		&& printf '%s\n' "$$out" | grep -q 'and (loop_csi_pool_usable == 1)' \
		&& ! printf '%s\n' "$$out" | grep -E 'e\+[0-9]+'
	@out=$$(printf '%s\n' \
		'image: {tag: 0.2}' \
		'pools: [{name: gpfs, path: /fs1/loop-csi}]' \
		'allowUnsharedPools: "false"' \
		'imageTemplates: "false"' \
		'storageCapacity: "false"' \
		'poolReservePercent: ""' \
		'copyBandwidthLimit: 104857600' \
		'maxVolumesPerNode: 1000000' \
		'maxEphemeralVolumeSize: 1073741824' \
		'maxConcurrentTrims: 1000000' \
		'node: {hostNetwork: "false", udevRules: {enabled: "false"}, updateStrategy: {type: OnDelete}}' \
		'storageClasses: [{name: sc-off, pool: gpfs, ioBackend: nbd, writeCoalesce: off}]' \
		| helm template loop-csi charts/loop-csi -f -); \
	test -n "$$out" \
		&& printf '%s\n' "$$out" | grep -q 'writeCoalesce: "off"' \
		&& printf '%s\n' "$$out" | grep -q -- '--udev-rules-dir=$$' \
		&& ! printf '%s\n' "$$out" | grep -q 'name: udev-rules' \
		&& printf '%s\n' "$$out" | grep -q -- '--image-templates=false' \
		&& printf '%s\n' "$$out" | grep -q -- '--pool-reserve-percent=0' \
		&& ! printf '%s\n' "$$out" | grep -q -- '--allow-unshared-pools' \
		&& ! printf '%s\n' "$$out" | grep -q -- '--enable-capacity' \
		&& ! printf '%s\n' "$$out" | grep -q 'hostNetwork: true' \
		&& ! printf '%s\n' "$$out" | grep -E 'e\+[0-9]+|%!s\(' \
		&& ! printf '%s\n' "$$out" | grep -q 'rollingUpdate:'
	helm lint charts/loop-csi \
		--set pools[0].name=gpfs \
		--set pools[0].pvc.storageClassName=shared-gpfs \
		--set pools[0].pvc.size=10Ti
	@out=$$(helm template loop-csi charts/loop-csi \
		--set pools[0].name=gpfs \
		--set pools[0].pvc.storageClassName=shared-gpfs \
		--set pools[0].pvc.size=10Ti \
		--set pools[1].name=vast \
		--set pools[1].pvc.existingClaim=precreated-vast-rwx \
		--set pools[1].pvc.nodeSelector.storage=vast \
		--set pools[2].name=legacy \
		--set pools[2].path=/mnt/legacy/loop-csi \
		--set poolMounter.image.tag=0.3.0 \
		--set storageClasses[0].name=gpfs-nbd --set storageClasses[0].pool=gpfs \
		--set storageClasses[0].ioBackend=nbd); \
	test -n "$$out" \
		&& printf '%s\n' "$$out" | grep -q 'kind: PersistentVolumeClaim' \
		&& printf '%s\n' "$$out" | grep -q 'name: loop-csi-pool-mounter-gpfs' \
		&& printf '%s\n' "$$out" | grep -q 'name: loop-csi-pool-mounter-vast' \
		&& printf '%s\n' "$$out" | grep -q -- '--pool-wait-timeout=30s' \
		&& printf '%s\n' "$$out" | grep -q -- '--wait-pool=gpfs' \
		&& printf '%s\n' "$$out" | grep -q -- '--wait-pool=vast' \
		&& ! printf '%s\n' "$$out" | grep -q -- '--wait-pool=legacy' \
		&& printf '%s\n' "$$out" | grep -q 'helm.sh/resource-policy: keep' \
		&& ! printf '%s\n' "$$out" | grep -E 'e\+[0-9]+|%!s\('

.PHONY: test-e2e-linux
test-e2e-linux: ## Run privileged Linux kernel loop E2E tests in Docker.
	./hack/loop-csi-e2e.sh
