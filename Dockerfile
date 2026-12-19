# Build the loop-csi driver (controller and node plugin).
# Override BASE_IMAGE to build from another registry, e.g. docker.io/library/golang:1.26
ARG BASE_IMAGE=golang:1.26
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
	go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o loop-csi ./cmd/loop-csi

# The driver uses userland tools from e2fsprogs (mkfs.ext4, e2fsck, resize2fs,
# tune2fs), xfsprogs (mkfs.xfs, xfs_growfs, xfs_admin; XFS recovers by log
# replay at mount, so xfs_repair is never run), and cryptsetup-bin / dmsetup
# (cryptsetup and dmsetup for LUKS2 encryption and online expansion). Bookworm
# ships e2fsprogs 1.47, which supports disabling orphan_file for older host kernels.
FROM debian:bookworm-slim
RUN apt-get update \
	&& apt-get install -y --no-install-recommends e2fsprogs xfsprogs cryptsetup-bin dmsetup \
	&& rm -rf /var/lib/apt/lists/*
COPY --from=builder /workspace/loop-csi /usr/local/bin/loop-csi
RUN ln -s /usr/local/bin/loop-csi /loop-csi
ENTRYPOINT ["/loop-csi"]
