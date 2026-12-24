/*
Copyright 2026 scclabs.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package nbddev exposes backing image files as Linux NBD block devices served
// in-process over multi-connection AF_UNIX sockets.
//
// On IBM Storage Scale (GPFS), Linux kernel loop devices cannot use O_DIRECT
// (kernel worker threads have current->mm == NULL, triggering a NULL pointer
// dereference in mmfs26 dioRdWr), forcing buffered loop mode which serializes
// I/O to a single per-device kernel worker (QD=1). Serving the same disk.img
// through userspace NBD executes O_DIRECT pread/pwrite in a userspace process
// (current->mm != NULL), unlocking full multi-queue concurrency alongside a
// stripe-aligned write coalescer that avoids GPFS's 4 MiB unwritten-extent
// partial-write penalty.
package nbddev

import (
	"errors"
	"math"
	"os"
	"strconv"
)

const (
	// DefaultBlockSize is the logical block size of every attached NBD device.
	DefaultBlockSize = 4096
	// DefaultConnections is the number of AF_UNIX sockets attached per device
	// for Linux blk-mq multi-queue dispatch.
	DefaultConnections = 8
	// DefaultWorkersPerConn is the concurrent I/O worker count per socket.
	DefaultWorkersPerConn = 16
	// DefaultDeadConnTimeoutSeconds keeps a netlink NBD device paused while the
	// node plugin restarts so mounted filesystems survive rolling upgrades.
	DefaultDeadConnTimeoutSeconds = 60
	// DefaultCoalesceMaxSlots bounds dirty stripe buffers per active NBD device
	// (8 x 4 MiB = 32 MiB peak during sequential writes; 0 B when idle/random).
	DefaultCoalesceMaxSlots = 8
	// DefaultGlobalCoalesceBudgetBytes bounds total dirty stripe memory across
	// all NBD volumes on one node to prevent OOMKills under multi-volume burst
	// sequential writes (128 MiB default; configurable via Manager).
	DefaultGlobalCoalesceBudgetBytes int64 = 128 << 20
	// DefaultGlobalInFlightBudgetBytes bounds total bytes held by in-flight
	// NBD request buffers across all sessions and connections on one node,
	// applying socket backpressure before request queuing can OOMKill the
	// process under burst I/O.
	DefaultGlobalInFlightBudgetBytes int64 = 128 << 20
	// DefaultRequestTimeoutSeconds is the kernel NBD per-request timeout. Kept
	// well below the default self-fence threshold (~66s at leaseTTL=90s) so
	// in-flight writes stalled on a crashed socket requeue onto reconnected
	// sockets promptly while still tolerating transient storage failovers.
	DefaultRequestTimeoutSeconds = 30
	// MinAutoCoalesceBlockSize is the backing filesystem block size threshold
	// above which contiguous write coalescing is enabled automatically (e.g.
	// GPFS 4 MiB blocks).
	MinAutoCoalesceBlockSize int64 = 1 << 20
	// MaxCoalesceStripeSize caps the stripe buffer size (4 MiB).
	MaxCoalesceStripeSize int64 = 4 << 20
)

// CoalesceMode controls how the NBD write coalescer acknowledges writes.
type CoalesceMode string

const (
	// CoalesceAuto enables write-back stripe coalescing automatically when
	// O_DIRECT is active on backing filesystems with block size >= 1 MiB.
	CoalesceAuto CoalesceMode = "auto"
	// CoalesceSync coalesces concurrent contiguous writes into full stripes
	// while holding worker replies until the underlying pwrite succeeds
	// (zero-data-loss group commit: no unpersisted write is ever ACKed).
	CoalesceSync CoalesceMode = "sync"
	// CoalesceOff disables write coalescing completely (pure write-through).
	CoalesceOff CoalesceMode = "off"
)

// ErrNBDUnavailable reports that the Linux nbd kernel module or devices are
// unavailable on this host.
var ErrNBDUnavailable = errors.New("NBD kernel backend is unavailable")

// ErrNetlinkRequired reports that Generic Netlink NBD is required (e.g. to
// guarantee zero-downtime restarts) but unavailable in the current network
// namespace.
var ErrNetlinkRequired = errors.New("NBD Generic Netlink is required (enable node.hostNetwork=true)")

// Options configures one NBD attachment.
type Options struct {
	// BlockSize is the logical block size; 0 means DefaultBlockSize.
	BlockSize uint32
	// DirectIO opens the backing file with O_DIRECT for data I/O.
	DirectIO bool
	// ReadOnly attaches the device read-only.
	ReadOnly bool
	// Connections is the number of AF_UNIX sockets; 0 means DefaultConnections.
	Connections int
	// WorkersPerConn is the worker count per socket; 0 means DefaultWorkersPerConn.
	WorkersPerConn int
	// DeadConnTimeoutSeconds controls netlink dead-connection grace period;
	// 0 means DefaultDeadConnTimeoutSeconds.
	DeadConnTimeoutSeconds uint64
	// RequestTimeoutSeconds controls the kernel NBD per-request timeout;
	// 0 means DefaultRequestTimeoutSeconds.
	RequestTimeoutSeconds uint64
	// RequireNetlink refuses falling back to legacy /dev/nbd0..15 ioctl mode
	// (which disconnects active volumes on plugin restart).
	RequireNetlink bool
	// CoalesceMode selects write coalescing durability behavior (auto, sync,
	// off). Empty defaults to CoalesceAuto.
	CoalesceMode CoalesceMode
	// CoalesceStripeBytes sets the aligned write-coalescing stripe size:
	//   0  -> auto-enable when DirectIO is true and backing fs block size >= 1 MiB
	//   >0 -> force coalescing with this stripe size (must be multiple of 4096)
	//   <0 -> disable coalescing
	CoalesceStripeBytes int64
	// CoalesceMaxSlots caps concurrent dirty stripe slots; 0 means DefaultCoalesceMaxSlots.
	CoalesceMaxSlots int
	// BackendID is an optional identifier stored in kernel netlink metadata
	// (used to validate NBD_CMD_RECONFIGURE). Defaults to the backing path.
	BackendID string
	// ReopenBacking, when set, is called to reopen and re-lock the backing file
	// if an I/O call encounters ESTALE (e.g. after a stale host mount is
	// re-bound by pool-mounter).
	ReopenBacking func() (*os.File, error)
}

// Device describes one attached NBD block device.
type Device struct {
	Path        string
	Number      int
	DirectIO    bool
	BackingFile string
	Netlink     bool
}

// IsNBDDevicePath reports whether devPath has the canonical form /dev/nbdN.
func IsNBDDevicePath(devPath string) bool {
	_, ok := ParseNBDIndex(devPath)
	return ok
}

// ParseNBDIndex parses /dev/nbdN and returns N.
func ParseNBDIndex(devPath string) (int, bool) {
	const prefix = "/dev/nbd"
	if len(devPath) <= len(prefix) || devPath[:len(prefix)] != prefix {
		return 0, false
	}
	numStr := devPath[len(prefix):]
	if len(numStr) > 1 && numStr[0] == '0' {
		return 0, false
	}
	for i := range len(numStr) {
		if numStr[i] < '0' || numStr[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(numStr)
	if err != nil || n < 0 || n > math.MaxInt32 {
		return 0, false
	}
	return n, true
}
