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
helm-lint: ## Lint and render charts/loop-csi.
	helm lint charts/loop-csi --set pools[0].name=shared --set pools[0].path=/mnt/shared/loop-csi
	helm template loop-csi charts/loop-csi \
		--set pools[0].name=shared --set pools[0].path=/mnt/shared/loop-csi \
		--set storageClasses[0].name=shared-loop --set storageClasses[0].pool=shared >/dev/null

.PHONY: test-e2e-linux
test-e2e-linux: ## Run privileged Linux kernel loop E2E tests in Docker.
	./hack/loop-csi-e2e.sh
