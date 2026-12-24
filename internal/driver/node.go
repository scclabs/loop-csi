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

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// Publish modes recorded in node state.
const (
	// ModeReadWrite is the filesystem (ext4 or XFS) inside the image,
	// mounted through a loop device.
	ModeReadWrite = "rw"
	// ModeReadOnlyMount is the filesystem inside the image, mounted
	// read-only (ro,noload for ext4, ro,norecovery for XFS) through a
	// read-only loop device. This is the
	// default for read-only publishes.
	ModeReadOnlyMount = "ro"
	// ModeRaw exposes disk.img read-only inside an isolated staging directory
	// (hiding sibling pool metadata), so a reader sees disk.img as a file.
	// Used when the StorageClass sets readOnlyMode=raw (unprivileged userspace
	// readers that parse the image directly, e.g. backup or export tooling). A
	// read-only loop device that is never mounted holds the shared lock, so the
	// lock survives plugin restarts like the other modes.
	ModeRaw = "raw"
	// ModeBlock exposes the loop device (or dm-crypt mapper device) directly
	// as a CSI raw block device bind-mounted onto a file target.
	ModeBlock = "block"
)

const (
	csiParamEphemeral = "csi.storage.k8s.io/ephemeral"
	csiParamPodUID    = "csi.storage.k8s.io/pod.uid"

	secretKeyPassphrase = "passphrase"
	secretKeyEncryption = "encryptionKey"

	strTrue = "true"

	metricRoleNode       = "node"
	metricTrimPeriodic   = "periodic"
	metricTrimUnmount    = "unmount"
	metricResultOK       = "ok"
	metricResultError    = "error"
	metricResultRepaired = "repaired"
	metricResultFailed   = "failed"

	reasonRemountRO       = "remount_ro"
	reasonLeaseExpired    = "lease_expired"
	reasonNBDDisconnected = "nbd_disconnected"
	reasonSelfFenced      = "self_fenced"
	reasonFSShutdown      = "fs_shutdown"

	stateSubdir  = "state"
	logKeyPod    = "podUID"
	logKeyDevice = "device"

	defaultMaxConcurrentTrims = 2
	recoverWorkers            = 16
	recoveryThawSyncWait      = 100 * time.Millisecond
)

// Default lease timing. DefaultLeaseTTL (90s) intentionally exceeds NBD's
// DefaultDeadConnTimeoutSeconds (60s) so a node plugin restart within the NBD
// reconnect window never leaves a paused NBD volume exposed to lease expiry.
const (
	DefaultLeaseInterval = 10 * time.Second
	DefaultLeaseTTL      = 90 * time.Second
)

// ext4 mount options of every read-write mount. errors=remount-ro turns a
// storage outage into a read-only root instead of silent corruption;
// noinit_itable skips zeroing inode tables that are holes already.
const optNoatime = "noatime"

var ext4MountOptions = []string{optNoatime, "errors=remount-ro", "noinit_itable"}

// ext4ReadOnlyMountOptions are the mount options for read-only loop mounts.
// noload prevents the kernel from attempting journal replay on a read-only
// block device.
var ext4ReadOnlyMountOptions = []string{"ro", "noload", optNoatime}

// xfsReadOnlyMountOptions are the mount options for read-only XFS loop mounts.
// norecovery avoids journal replay on a read-only block device and nouuid lets
// cloned volumes share a node.
var xfsReadOnlyMountOptions = []string{"ro", "norecovery", "nouuid", optNoatime}

// nodeVolume is the node-local state of one published volume. It is
// persisted so a restarted plugin can unpublish, expand and heartbeat
// volumes it mounted earlier.
type nodeVolume struct {
	VolumeID      string              `json:"volumeID"`
	Mode          string              `json:"mode"`
	FSType        FSType              `json:"fsType,omitempty"`
	Image         string              `json:"image"`
	Lease         string              `json:"lease"`
	Device        string              `json:"device,omitempty"`
	Backend       IOBackend           `json:"backend,omitempty"`
	WriteCoalesce nbddev.CoalesceMode `json:"writeCoalesce,omitempty"`
	CryptName     string              `json:"cryptName,omitempty"`
	Mount         string              `json:"mount,omitempty"`
	Targets       []string            `json:"targets"`
	// TargetOpts records how each target was published so a repeated
	// NodePublishVolume can be checked for compatibility (CSI ALREADY_EXISTS).
	// State files written before it existed have no entries; those targets
	// are accepted as compatible.
	TargetOpts    map[string]targetOpts `json:"targetOpts,omitempty"`
	TargetPodUIDs map[string]string     `json:"targetPodUIDs,omitempty"`
	// MountFlags records the validated user mount flags applied to v.Mount so
	// checkRepublish verifies new targets against the actual mount even after
	// earlier targets are unpublished.
	MountFlags []string `json:"mountFlags,omitempty"`
	// TearingDown is set (and persisted) once the last target is gone and
	// teardown has started. A volume in this state never gains new targets:
	// NodePublishVolume first completes the teardown and then publishes
	// from scratch.
	TearingDown   bool          `json:"tearingDown,omitempty"`
	DirectIO      bool          `json:"directIO,omitempty"`
	ReadOnly      bool          `json:"readOnly,omitempty"`
	Ephemeral     bool          `json:"ephemeral,omitempty"`
	EphemeralDir  string        `json:"ephemeralDir,omitempty"`
	PodUID        string        `json:"podUID,omitempty"`
	TrimOnUnmount bool          `json:"trimOnUnmount,omitempty"`
	TrimMinLength uint64        `json:"trimMinLength,omitempty"`
	TrimInterval  time.Duration `json:"trimInterval,omitempty"`
	QoS           QoSLimits     `json:"qos,omitempty"`
	SelfFenced    bool          `json:"selfFenced,omitempty"`

	mu                 sync.Mutex
	saveMu             sync.Mutex
	qosMu              sync.Mutex
	poolRoot           string
	acquired           time.Time
	lastAttrsRaw       []byte
	heartbeat          atomic.Pointer[heartbeat]
	nbdReconnectFailed bool
	recovered          bool
	selfFenced         atomic.Bool
	fenceDone          atomic.Bool
	fenceInFlight      atomic.Bool
	// attrsDirty is set by the node agent when the controller announced an
	// attrs.json change through the inbox.
	attrsDirty atomic.Bool
}

// targetOpts are the per-target publish attributes compared on re-entry.
type targetOpts struct {
	ReadOnly   bool     `json:"readOnly,omitempty"`
	Block      bool     `json:"block,omitempty"`
	SinglePod  bool     `json:"singlePod,omitempty"`
	FSType     FSType   `json:"fsType,omitempty"`
	MountFlags []string `json:"mountFlags,omitempty"`
}

func newTargetOpts(readOnly, block, singlePod bool, fs FSType, flags []string) targetOpts {
	o := targetOpts{ReadOnly: readOnly, Block: block, SinglePod: singlePod}
	if !block {
		o.FSType = fs
		if len(flags) > 0 {
			o.MountFlags = slices.Clone(flags)
			slices.Sort(o.MountFlags)
			o.MountFlags = slices.Compact(o.MountFlags)
		}
	}
	return o
}

func (o targetOpts) equal(p targetOpts) bool {
	return o.ReadOnly == p.ReadOnly && o.Block == p.Block && o.SinglePod == p.SinglePod &&
		o.FSType == p.FSType && slices.Equal(o.MountFlags, p.MountFlags)
}

// heartbeat renews the lease of one read-write volume.
type heartbeat struct {
	cancel context.CancelFunc
	done   chan struct{}
	// renewed is the time of the last successful renewal in Unix nanoseconds
	// (used when a test injects NodeServer.Now).
	renewed atomic.Int64
	// renewedMono is monotonic nanoseconds since NodeServer.startedAt at the
	// last successful renewal (immune to NTP wall-clock jumps in production).
	renewedMono atomic.Int64
	// kick wakes the goroutine for an inbox request (freeze, attrs change).
	kick chan struct{}
}

// stopped reports whether the heartbeat goroutine has exited.
func (h *heartbeat) stopped() bool {
	select {
	case <-h.done:
		return true
	default:
		return false
	}
}

// stop ends the heartbeat and waits for an in-flight renewal to finish, so
// no lease write can land after the caller removes the lease.
func (h *heartbeat) stop() {
	if h == nil {
		return
	}
	h.cancel()
	<-h.done
}

// age is how long ago the lease was last renewed.
func (h *heartbeat) age(now time.Time) time.Duration {
	if h == nil {
		return 0
	}
	return now.Sub(time.Unix(0, h.renewed.Load()))
}

// NodeServer implements the CSI node service.
type NodeServer struct {
	csi.UnimplementedNodeServer

	NodeID     string
	DriverName string
	Pools      Pools
	// StateDir is the plugin's directory under the kubelet root, e.g.
	// /var/lib/kubelet/plugins/loop.csi.scclabs.dev. Private ext4 mounts
	// live under it, so it must be mounted with Bidirectional propagation.
	StateDir               string
	Host                   Host
	Runner                 Runner
	Crypt                  CryptManager
	QoS                    QoSManager
	Metrics                *Metrics
	EnableTopology         bool
	MaxVolumesPerNode      int64
	MaxEphemeralVolumeSize int64
	PoolReservePercent     int
	MaxConcurrentTrims     int
	// CgroupRoot is the cgroup v2 filesystem root used for per-pod QoS.
	CgroupRoot string
	// UdevRulesDir is the host runtime udev rules directory (e.g.
	// /run/udev/rules.d) where loop-csi installs its nowatch/UDISKS_IGNORE
	// rule on startup. Empty disables udev rule management.
	UdevRulesDir       string
	LeaseInterval      time.Duration
	LeaseTTL           time.Duration
	FreezePollInterval time.Duration
	// LegacyFreezeWindow is how long after Start the node also polls the
	// v0.x per-volume freeze.req files (DefaultLegacyFreezeWindow if zero,
	// never if negative).
	LegacyFreezeWindow time.Duration
	// NBD tuning and zero-downtime invariants.
	NBDDeadConnTimeout     time.Duration
	NBDRequestTimeout      time.Duration
	NBDCoalesceMemoryLimit int64
	NBDRequireNetlink      bool
	// SelfFence actively fences local RW volumes (blocking NBD mutations or
	// remounting loop filesystems read-only) before LeaseTTL expires when a
	// pool fails sustained lease renewal, preventing split-brain overwrites.
	SelfFence bool
	Log       logr.Logger
	Now       func() time.Time
	// AllowUnsharedPools skips the check that pools are on a shared
	// filesystem (tests and single-node clusters only).
	AllowUnsharedPools bool

	readDevSB   func(string) (Superblock, error)
	readDevUUID func(string) ([uuidLen]byte, FSType, error)
	readDevSz   func(string) (int64, error)
	bootID      string
	startedAt   time.Time
	stopping    atomic.Bool
	stopCtx     context.Context
	stopCancel  context.CancelFunc
	trimSem     chan struct{}
	volLock     stripedMutex
	mu          sync.RWMutex
	vols        map[VolumeID]*nodeVolume

	legacyFreezeUntil time.Time
	agentKick         chan struct{}
	agentDirty        atomic.Bool
	agentDone         chan struct{}
	agentLastBeat     atomic.Int64
	recoverRetryWG    sync.WaitGroup
}

func (n *NodeServer) now() time.Time {
	if n.Now != nil {
		return n.Now()
	}
	return time.Now()
}

func (n *NodeServer) monoNow() int64 {
	if n.startedAt.IsZero() {
		return 0
	}
	return int64(time.Since(n.startedAt))
}

func (n *NodeServer) heartbeatAge(hb *heartbeat) time.Duration {
	if hb == nil {
		return 0
	}
	if n.Now != nil || n.startedAt.IsZero() {
		return hb.age(n.now())
	}
	return time.Duration(n.monoNow() - hb.renewedMono.Load())
}

func (n *NodeServer) nbdDeadConnTimeout() time.Duration {
	if n.NBDDeadConnTimeout > 0 {
		return n.NBDDeadConnTimeout
	}
	def := time.Duration(nbddev.DefaultDeadConnTimeoutSeconds) * time.Second
	if ttl := n.leaseTTL(); ttl > 0 {
		if capped := max(ttl*2/3, time.Second); capped < def {
			return capped
		}
	}
	return def
}

func (n *NodeServer) nbdRequestTimeout() time.Duration {
	if n.NBDRequestTimeout > 0 {
		return n.NBDRequestTimeout
	}
	return time.Duration(nbddev.DefaultRequestTimeoutSeconds) * time.Second
}

// SelfFenceThreshold returns the monotonic lease-renewal outage duration after
// which local RW volumes are actively self-fenced before LeaseTTL expires.
func (n *NodeServer) SelfFenceThreshold() time.Duration {
	return n.selfFenceThreshold()
}

func (n *NodeServer) selfFenceThreshold() time.Duration {
	ttl := n.leaseTTL()
	interval := n.LeaseInterval
	if interval <= 0 {
		interval = DefaultLeaseInterval
	}
	margin := max(interval, ttl/4)
	if margin >= ttl {
		margin = ttl / 4
	}
	if margin <= 0 {
		margin = time.Millisecond
	}
	thresh := ttl - margin
	if ttl >= 2*time.Second {
		// Leave extra headroom for renewal latency and ticker jitter on
		// production TTLs while keeping sub-second test TTLs accurate.
		thresh = max(thresh-2*time.Second, time.Second)
	}
	return max(thresh, time.Millisecond)
}

// Healthy checks that node-local prerequisites, the background node agent, and
// (when NBD volumes are active) the NBD backend are healthy.
func (n *NodeServer) Healthy() error {
	if n.agentDone != nil && !n.startedAt.IsZero() {
		interval := n.LeaseInterval
		if interval <= 0 {
			interval = DefaultLeaseInterval
		}
		maxStale := max(4*interval, time.Minute)
		if age := time.Duration(n.monoNow() - n.agentLastBeat.Load()); age > maxStale {
			return fmt.Errorf("node lease agent has not ticked for %s", age.Round(time.Second))
		}
	}
	hasNBD := false
	n.mu.RLock()
	for _, v := range n.vols {
		if v.Backend == IOBackendNBD {
			hasNBD = true
			break
		}
	}
	n.mu.RUnlock()
	if hasNBD {
		if nh, ok := n.nbdHost(); ok {
			if err := nh.NBDAvailable(); err != nil {
				return fmt.Errorf("NBD backend unavailable with active NBD volumes: %w", err)
			}
		}
	}
	return nil
}

func (n *NodeServer) stateFile(id VolumeID) string {
	return filepath.Join(n.StateDir, stateSubdir, id.Key()+".json")
}

func (n *NodeServer) mountDir(id VolumeID) string {
	return filepath.Join(n.StateDir, "mounts", id.Key())
}

// Start loads node state and resumes heartbeats for volumes that are still
// mounted. It must run before the gRPC server accepts calls.
func (n *NodeServer) Start(ctx context.Context) error {
	if n.LeaseInterval == 0 {
		n.LeaseInterval = DefaultLeaseInterval
	}
	if n.LeaseTTL == 0 {
		n.LeaseTTL = DefaultLeaseTTL
	}
	if n.FreezePollInterval == 0 {
		n.FreezePollInterval = DefaultFreezePollInterval
	}
	if n.Runner == nil {
		n.Runner = ExecRunner{}
	}
	if n.Crypt == nil {
		n.Crypt = NewCryptManagerForDriver(n.DriverName)
	}
	if n.QoS == nil {
		cgroupRoot := n.CgroupRoot
		if cgroupRoot == "" {
			cgroupRoot = DefaultCgroupRoot
		}
		n.QoS = NewQoSManager(cgroupRoot)
	}
	trims := n.MaxConcurrentTrims
	if trims <= 0 {
		trims = defaultMaxConcurrentTrims
	}
	n.trimSem = make(chan struct{}, trims)
	if ctx == nil {
		ctx = context.Background()
	}
	n.startedAt = time.Now()
	n.stopping.Store(false)
	n.stopCtx, n.stopCancel = context.WithCancel(ctx)
	n.bootID = readBootID()
	n.vols = map[VolumeID]*nodeVolume{}
	if nh, ok := n.nbdHost(); ok {
		switch {
		case n.NBDCoalesceMemoryLimit > 0:
			nh.SetNBDCoalesceMemoryLimit(n.NBDCoalesceMemoryLimit)
		case n.NBDCoalesceMemoryLimit < 0:
			nh.SetNBDCoalesceMemoryLimit(0)
		}
	}
	switch w := n.LegacyFreezeWindow; {
	case w == 0:
		n.legacyFreezeUntil = time.Now().Add(DefaultLegacyFreezeWindow)
	case w > 0:
		n.legacyFreezeUntil = time.Now().Add(w)
	default:
		// Negative disables legacy per-volume freeze.req polling.
		n.legacyFreezeUntil = time.Unix(1, 0)
	}
	n.agentKick = make(chan struct{}, 1)
	if !validNodeName(n.NodeID) {
		n.Log.Info("Node ID is not a valid Kubernetes node name; node leases and the control inbox are disabled", "nodeID", n.NodeID)
	}
	for _, d := range []string{stateSubdir, "mounts"} {
		if err := os.MkdirAll(filepath.Join(n.StateDir, d), 0o700); err != nil {
			return err
		}
	}
	registerAnchorRoot(n.StateDir)
	n.syncHostUdevRules()
	files, err := filepath.Glob(filepath.Join(n.StateDir, stateSubdir, "*.json"))
	if err != nil {
		return err
	}
	// Start the lease agent BEFORE recoverAll() so healthy volumes begin
	// renewing node leases as soon as each recovers, instead of starving
	// behind any slow or stalled volume recovery.
	n.agentLastBeat.Store(n.monoNow())
	n.agentDone = make(chan struct{})
	go n.runAgent(n.stopCtx, n.agentConfig(), n.agentDone)
	n.recoverAll(ctx, files)
	return nil
}

func (n *NodeServer) syncHostUdevRules() {
	if n.UdevRulesDir == "" || len(n.Pools) == 0 {
		return
	}
	changed, path, err := syncUdevRules(n.UdevRulesDir, n.DriverName, n.Pools)
	if err != nil {
		n.Log.Info("Could not sync host udev rules; continuing without udev rule management",
			"dir", n.UdevRulesDir, "err", err.Error())
		return
	}
	if changed {
		n.Log.Info("Synced host udev rules", "path", path)
	}
}

// ActiveVolumeCount returns the number of volumes currently tracked in memory
// by the node plugin, including active volumes recovered during Start.
func (n *NodeServer) ActiveVolumeCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.vols)
}

// recoverAll restores persisted volume states concurrently, prioritizing NBD
// volumes first so paused kernel NBD devices reconnect well within
// DeadConnTimeout even when other volumes or pools are slow.
func (n *NodeServer) recoverAll(ctx context.Context, files []string) {
	if len(files) == 0 {
		return
	}
	var nbdFiles, otherFiles []string
	for _, f := range files {
		if b, err := readFileNoFollow(f); err == nil && bytes.Contains(b, []byte(`"backend":"nbd"`)) {
			nbdFiles = append(nbdFiles, f)
		} else {
			otherFiles = append(otherFiles, f)
		}
	}
	ordered := append(nbdFiles, otherFiles...)
	workers := min(len(ordered), recoverWorkers)
	if workers <= 1 {
		for _, f := range ordered {
			if err := n.recover(ctx, f); err != nil {
				n.Log.Error(err, "Failed to recover volume state", "stateFile", f)
			}
		}
		return
	}
	ch := make(chan string, len(ordered))
	for _, f := range ordered {
		ch <- f
	}
	close(ch)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for f := range ch {
				if err := n.recover(ctx, f); err != nil {
					n.Log.Error(err, "Failed to recover volume state", "stateFile", f)
				}
			}
		})
	}
	wg.Wait()
}

// Close stops background heartbeat, reconnect-retry, and agent goroutines
// cleanly without removing on-disk leases or unmounting published volumes.
// In-flight periodic FITRIM ioctls are NOT waited on during process exit so
// CloseNBD can flush dirty NBD stripes promptly before kubelet SIGKILL.
func (n *NodeServer) Close() {
	n.stopping.Store(true)
	if n.stopCancel != nil {
		n.stopCancel()
	}
	n.recoverRetryWG.Wait()
	n.mu.RLock()
	hbs := make([]*heartbeat, 0, len(n.vols))
	for _, v := range n.vols {
		if hb := v.heartbeat.Load(); hb != nil {
			hbs = append(hbs, hb)
		}
	}
	n.mu.RUnlock()
	for _, hb := range hbs {
		hb.stop()
	}
	if n.agentDone != nil {
		// Bound waiting on the node agent so a pool wedged in kernel D-state
		// cannot block CloseNBD() from flushing healthy NBD coalescer stripes
		// before kubelet SIGKILL.
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-n.agentDone:
			timer.Stop()
		case <-timer.C:
		}
	}
	if nh, ok := n.nbdHost(); ok {
		nh.CloseNBD()
	}
}

func (n *NodeServer) recover(ctx context.Context, file string) error {
	b, err := readFileNoFollow(file)
	if err != nil {
		return err
	}
	var v nodeVolume
	if err := json.Unmarshal(b, &v); err != nil {
		return fmt.Errorf("parse %s: %w", file, err)
	}
	v.recovered = true
	if v.SelfFenced {
		v.selfFenced.Store(true)
	}
	id, err := recoveredVolumeID(&v)
	if err != nil {
		return err
	}
	log := n.Log.WithValues("volumeID", v.VolumeID, "mode", v.Mode)
	live := n.liveTargets(v.Targets)
	if len(live) > 0 {
		v.pruneDeadTargets(live)
	} else {
		v.Targets = nil
	}

	dropped, retryNBD, err := n.recoverModeState(ctx, &v, live, file, log)
	if err != nil {
		if dropped {
			// Preserve failed teardown state in memory so subsequent
			// NodeUnpublishVolume or NodePublishVolume retries cleanup instead
			// of forgetting residual mounts, LUKS mappers, or loop devices.
			v.TearingDown = true
			n.put(id, &v)
			_ = n.save(id, &v)
		}
		return err
	}
	if dropped {
		return nil
	}
	if len(live) == 0 {
		log.Info("Volume has no published targets left; releasing it")
		v.TearingDown = true
		n.put(id, &v)
		_ = n.save(id, &v)
		return n.teardown(id, &v)
	}
	if !v.Ephemeral && v.Image != "" {
		n.refreshAttrsOnRecover(&v, log)
	}
	rw := v.Mode == ModeReadWrite || (v.Mode == ModeBlock && !v.ReadOnly)
	if rw {
		n.recoverRWState(&v, log)
	}
	log.Info("Recovered volume", logKeyDevice, v.Device, "targets", len(live))
	n.put(id, &v)
	saveErr := n.save(id, &v)
	if rw && !v.nbdReconnectFailed && !v.selfFenced.Load() {
		n.startHeartbeat(&v)
	} else if retryNBD && !v.selfFenced.Load() {
		n.startNBDReconnectRetry(id, &v, rw, log)
	}
	return saveErr
}

func (n *NodeServer) recoverModeState(ctx context.Context, v *nodeVolume, live []string, file string, log logr.Logger) (dropped, retryNBD bool, err error) {
	switch v.Mode {
	case ModeReadWrite, ModeReadOnlyMount:
		if v.FSType == "" {
			v.FSType = FSTypeExt4
		}
		st, mErr := n.Host.MountState(v.Mount)
		if mErr != nil {
			return false, false, mErr
		}
		if !st.Mounted {
			return true, false, n.recoverDroppedFS(ctx, v, live, file, log)
		}
		if v.Backend == IOBackendNBD && v.Device != "" {
			if v.selfFenced.Load() {
				// Never reconnect a self-fenced NBD device after restart.
				v.nbdReconnectFailed = true
			} else if rErr := n.reconnectNBDOnRecover(v, log); rErr != nil {
				// Always reconnect a mounted NBD device even when len(live) == 0
				// so teardown can flush, trim, and unmount cleanly instead of
				// blocking until the kernel dead-connection timeout fires.
				v.nbdReconnectFailed = true
				retryNBD = len(live) > 0 && !isPermanentNBDReconnectErr(rErr)
			}
		}
		if v.Mode == ModeReadWrite {
			// A previous loop-csi-node process may have been SIGKILLed mid-freeze;
			// clear any freeze ack/request files synchronously so the controller
			// cannot mistake an interrupted freeze for an intact copy, and bound
			// waiting on the idempotent FITHAW so in-flight writes stalled on a
			// crashed NBD socket cannot block recoverAll() until nbd_xmit_timeout.
			n.clearStaleFreezeFiles(v)
			n.thawOnRecover(v.Mount, log)
		}
	case ModeRaw:
		if v.Mount == "" {
			if id, idErr := recoveredVolumeID(v); idErr == nil {
				v.Mount = n.mountDir(id)
			}
		}
		if len(live) > 0 {
			if err := n.holdRawLock(v, true); err != nil {
				// Keep serving: the reader is already running, and a
				// conflicting writer is caught by its own lease and MMP checks.
				log.Error(err, "Could not re-acquire the shared lock of a raw volume")
			}
		}
	case ModeBlock:
		if len(live) > 0 {
			if v.Backend == IOBackendNBD && v.Device != "" {
				if v.selfFenced.Load() {
					v.nbdReconnectFailed = true
				} else if rErr := n.reconnectNBDOnRecover(v, log); rErr != nil {
					v.nbdReconnectFailed = true
					retryNBD = !isPermanentNBDReconnectErr(rErr)
				}
			} else {
				n.recoverBlockDevice(v, log)
			}
		}
	default:
		return false, false, fmt.Errorf("unknown mode %q", v.Mode)
	}
	return false, retryNBD, nil
}

func (n *NodeServer) recoverDroppedFS(ctx context.Context, v *nodeVolume, live []string, file string, log logr.Logger) error {
	// The node rebooted or someone unmounted it: release residual kernel state.
	log.Info("Dropping state of a volume that is no longer mounted")
	for _, t := range live {
		if err := n.Host.Unmount(t); err != nil {
			return fmt.Errorf("unmount stale target %s: %w", t, err)
		}
	}
	if !v.QoS.IsZero() && n.QoS != nil {
		for _, podUID := range v.allPodUIDs() {
			n.clearQoSForPod(v, podUID)
		}
	}
	if v.CryptName != "" && n.Crypt != nil {
		if err := n.Crypt.Close(ctx, v.CryptName); err != nil {
			return fmt.Errorf("close LUKS mapper %s: %w", v.CryptName, err)
		}
	}
	detached, relErr := n.releaseLoops(v, log)
	if relErr != nil {
		return fmt.Errorf("release devices for dropped volume %s: %w", v.VolumeID, relErr)
	}
	if v.Mode == ModeReadWrite {
		ownLease := false
		if v.Lease != "" {
			if l, err := readLease(v.Lease); err == nil && l != nil && l.Node == n.NodeID {
				ownLease = true
			}
		}
		if detached || ownLease {
			_ = waitWriteLockReleased(v.Image, lockReleaseTimeout)
		}
		if v.Lease != "" {
			_ = removeLease(v.Lease, n.NodeID)
		}
	}
	_ = os.Remove(v.Mount)
	n.cleanupEphemeralDir(v, log)
	return os.Remove(file)
}

func (n *NodeServer) thawOnRecover(mount string, log logr.Logger) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if tErr := n.Host.Thaw(mount); tErr != nil {
			log.V(1).Info("Recovery thaw returned error", "mount", mount, "err", tErr.Error())
		}
	}()
	timer := time.NewTimer(recoveryThawSyncWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		log.Info("Recovery thaw is still blocked; continuing recovery in background", "mount", mount)
	}
}

func (n *NodeServer) clearStaleFreezeFiles(v *nodeVolume) {
	if v.Image == "" {
		return
	}
	volDir := filepath.Dir(v.Image)
	_ = os.Remove(freezeAckPath(volDir))
	_ = os.Remove(freezeReqPath(volDir))
	if !v.Ephemeral && validNodeName(n.NodeID) {
		if root := n.poolRootOf(v.Image); root != "" {
			if id, err := recoveredVolumeID(v); err == nil {
				_ = os.Remove(inboxFreezePath(root, n.NodeID, id.Name))
			}
		}
	}
}

func (n *NodeServer) persistPrePublish(id VolumeID, v *nodeVolume) error {
	v.mu.Lock()
	v.TearingDown = true
	v.mu.Unlock()
	return n.save(id, v)
}

func (n *NodeServer) clearPrePublishState(id VolumeID) {
	_ = os.Remove(n.stateFile(id))
}

func (n *NodeServer) retainFailedRollback(id VolumeID, v *nodeVolume) {
	v.mu.Lock()
	v.TearingDown = true
	v.Targets = nil
	v.mu.Unlock()
	n.put(id, v)
	_ = n.save(id, v)
}

func (n *NodeServer) recoverRWState(v *nodeVolume, log logr.Logger) {
	if v.Lease != "" {
		if l, err := readLease(v.Lease); err == nil && l != nil {
			v.acquired = l.Acquired
		}
	}
	if !v.QoS.IsZero() && n.QoS != nil {
		for _, podUID := range v.allPodUIDs() {
			for _, dev := range n.qosDevices(v) {
				if err := n.QoS.Apply(podUID, dev, v.QoS); err != nil && !errors.Is(err, ErrQoSUnsupported) {
					log.Error(err, "Failed to reapply QoS on recovery", logKeyPod, podUID, logKeyDevice, dev)
				}
			}
		}
	}
}

func recoveredVolumeID(v *nodeVolume) (VolumeID, error) {
	if v.Ephemeral {
		if v.VolumeID == "" || strings.ContainsRune(v.VolumeID, 0) {
			return VolumeID{}, fmt.Errorf("invalid ephemeral volumeID %q", v.VolumeID)
		}
		return VolumeID{Name: sanitizeEphemeralName(v.VolumeID)}, nil
	}
	return ParseVolumeID(v.VolumeID)
}

func (n *NodeServer) liveTargets(targets []string) []string {
	live := make([]string, 0, len(targets))
	for _, t := range targets {
		if st, err := n.Host.MountState(t); err == nil && st.Mounted {
			live = append(live, t)
		}
	}
	return live
}

func (n *NodeServer) recoverBlockDevice(v *nodeVolume, log logr.Logger) {
	if v.Device != "" {
		if matched, err := n.Host.LoopMatches(v.Device, v.Image); err == nil && matched {
			return
		}
	}
	loops, err := n.Host.FindLoops(v.Image)
	if err != nil {
		log.Error(err, "Could not scan loop devices for block volume during recovery")
		return
	}
	if len(loops) > 0 {
		v.Device = loops[0].Path
	}
}

func (n *NodeServer) refreshAttrsOnRecover(v *nodeVolume, log logr.Logger) {
	attrsPath := filepath.Join(filepath.Dir(v.Image), AttrsFileName)
	attrs, raw, err := readVolumeAttrsRaw(attrsPath)
	if err != nil {
		log.Error(err, "Failed to read attrs.json during recovery", "path", attrsPath)
		return
	}
	if attrs != nil {
		applyVolumeAttrs(attrs, &v.TrimOnUnmount, &v.TrimMinLength, &v.TrimInterval, &v.QoS)
		v.lastAttrsRaw = raw
	}
}

func (n *NodeServer) save(id VolumeID, v *nodeVolume) error {
	v.saveMu.Lock()
	defer v.saveMu.Unlock()
	v.mu.Lock()
	b, err := json.Marshal(v)
	v.mu.Unlock()
	if err != nil {
		return err
	}
	return writeFileAtomic(n.stateFile(id), b)
}

func (n *NodeServer) saveIfNotTearingDown(id VolumeID, v *nodeVolume) error {
	v.saveMu.Lock()
	defer v.saveMu.Unlock()
	v.mu.Lock()
	if v.TearingDown {
		v.mu.Unlock()
		return nil
	}
	b, err := json.Marshal(v)
	v.mu.Unlock()
	if err != nil {
		return err
	}
	return writeFileAtomic(n.stateFile(id), b)
}

func (n *NodeServer) forget(id VolumeID) {
	n.mu.Lock()
	delete(n.vols, id)
	n.mu.Unlock()
	_ = os.Remove(n.stateFile(id))
	n.kickAgent()
}

func (n *NodeServer) get(id VolumeID) *nodeVolume {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.vols[id]
}

func (n *NodeServer) put(id VolumeID, v *nodeVolume) {
	if v.poolRoot == "" && v.Image != "" {
		v.poolRoot = n.poolRootOf(v.Image)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.vols[id] = v
}

func (n *NodeServer) nbdHost() (NBDHost, bool) {
	nh, ok := n.Host.(NBDHost)
	return nh, ok
}

func (n *NodeServer) resolveEffectiveBackend(img string, requested IOBackend) (IOBackend, error) {
	switch requested {
	case "", IOBackendLoop:
		return IOBackendLoop, nil
	case IOBackendNBD:
		nh, ok := n.nbdHost()
		if !ok {
			return "", status.Error(codes.FailedPrecondition, "ioBackend=nbd is not supported by this host")
		}
		if err := nh.NBDAvailable(); err != nil {
			return "", status.Errorf(codes.FailedPrecondition, "ioBackend=nbd requested, but NBD is unavailable: %v", err)
		}
		return IOBackendNBD, nil
	case IOBackendAuto:
		if magic, err := fsMagic(filepath.Dir(img)); err == nil && magic == gpfsSuperMagic {
			if nh, ok := n.nbdHost(); ok && nh.NBDAvailable() == nil {
				return IOBackendNBD, nil
			}
		}
		return IOBackendLoop, nil
	default:
		return "", status.Errorf(codes.InvalidArgument, "unsupported ioBackend %q", requested)
	}
}

func (n *NodeServer) buildNBDOptions(nh NBDHost, v *nodeVolume, readOnly, directIO bool, coalesce nbddev.CoalesceMode) nbddev.Options {
	deadSec := uint64(max(n.nbdDeadConnTimeout()/time.Second, 1))
	reqSec := uint64(max(n.nbdRequestTimeout()/time.Second, 1))
	return nbddev.Options{
		DirectIO:               directIO,
		ReadOnly:               readOnly,
		BackendID:              v.VolumeID,
		DeadConnTimeoutSeconds: deadSec,
		RequestTimeoutSeconds:  reqSec,
		RequireNetlink:         n.NBDRequireNetlink,
		CoalesceMode:           coalesce,
		ReopenBacking: func() (*os.File, error) {
			if v.selfFenced.Load() || v.fenceInFlight.Load() {
				return nil, unix.EROFS
			}
			if root := n.poolRootOf(v.Image); root != "" {
				if err := ensurePoolPathSafe(root, v.Image); err != nil {
					return nil, err
				}
			}
			if !v.Ephemeral && !readOnly && v.Lease != "" {
				if vid, idErr := recoveredVolumeID(v); idErr == nil {
					if err := n.checkLease(vid, v.Lease); err != nil {
						return nil, err
					}
				}
			}
			f, err := nh.OpenNBDBacking(v.Image, readOnly, directIO)
			if err != nil {
				return nil, err
			}
			if err := lockFile(f, !readOnly); err != nil {
				_ = f.Close()
				return nil, err
			}
			return f, nil
		},
	}
}

func isPermanentNBDReconnectErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrSymlink) || errors.Is(err, nbddev.ErrNetlinkRequired) ||
		status.Code(err) == codes.FailedPrecondition {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "backend identifier does not match") ||
		strings.Contains(msg, "invalid NBD device path") ||
		strings.Contains(msg, "requires NBD netlink")
}

func (n *NodeServer) startNBDReconnectRetry(id VolumeID, v *nodeVolume, rw bool, log logr.Logger) {
	baseCtx := n.stopCtx
	if baseCtx == nil {
		return
	}
	deadline := time.Now().Add(n.nbdDeadConnTimeout())
	n.recoverRetryWG.Go(func() {
		backoff := 250 * time.Millisecond
		for time.Now().Before(deadline) {
			timer := time.NewTimer(backoff)
			select {
			case <-baseCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			tok := n.volLock.lockVol(id)
			cur := n.get(id)
			if cur != v || cur.TearingDown || cur.selfFenced.Load() || cur.fenceInFlight.Load() {
				n.volLock.unlock(tok)
				return
			}
			rErr := n.reconnectNBDOnRecover(v, log)
			if rErr == nil {
				v.mu.Lock()
				v.nbdReconnectFailed = false
				v.mu.Unlock()
				if rw && v.heartbeat.Load() == nil {
					n.startHeartbeat(v)
				}
				n.volLock.unlock(tok)
				log.Info("Reconnected NBD device on background retry", logKeyDevice, v.Device)
				return
			}
			n.volLock.unlock(tok)
			if isPermanentNBDReconnectErr(rErr) {
				return
			}
			backoff = min(backoff*2, 2*time.Second)
		}
	})
}

func (n *NodeServer) reconnectNBDOnRecover(v *nodeVolume, log logr.Logger) error {
	nh, ok := n.nbdHost()
	if !ok {
		err := errors.New("NBD host backend unavailable")
		log.Error(err, "Cannot reconnect NBD device on recovery", logKeyDevice, v.Device)
		return err
	}
	if root := n.poolRootOf(v.Image); root != "" {
		if err := ensurePoolPathSafe(root, v.Image); err != nil {
			log.Error(err, "Unsafe backing image path during NBD reconnect", logKeyDevice, v.Device)
			return err
		}
	}
	if !v.Ephemeral && !v.ReadOnly && v.Lease != "" {
		if id, idErr := recoveredVolumeID(v); idErr == nil {
			if err := n.checkLease(id, v.Lease); err != nil {
				log.Error(err, "Refusing NBD reconnect because another node holds the lease", logKeyDevice, v.Device)
				return err
			}
		}
	}
	f, err := nh.OpenNBDBacking(v.Image, v.ReadOnly, v.DirectIO)
	if err != nil {
		log.Error(err, "Failed to reopen backing image for NBD reconnect", logKeyDevice, v.Device)
		return err
	}
	defer func() { _ = f.Close() }()
	if err := lockFile(f, !v.ReadOnly); err != nil {
		log.Error(err, "Failed to re-acquire OFD lock for NBD reconnect", logKeyDevice, v.Device)
		return err
	}
	if _, err := nh.ReconnectNBD(v.Device, f, n.buildNBDOptions(nh, v, v.ReadOnly, v.DirectIO, v.WriteCoalesce)); err != nil {
		log.Error(err, "Failed to reconnect paused NBD device on recovery", logKeyDevice, v.Device)
		return err
	}
	log.Info("Reconnected NBD device on recovery", logKeyDevice, v.Device, "directIO", v.DirectIO)
	return nil
}

// NodeGetInfo reports the node name as node ID, max volumes per node, and
// optional per-pool topology segments for usable pools.
func (n *NodeServer) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	resp := &csi.NodeGetInfoResponse{
		NodeId:            n.NodeID,
		MaxVolumesPerNode: n.MaxVolumesPerNode,
	}
	if n.EnableTopology {
		segments := make(map[string]string, len(n.Pools))
		for _, p := range n.Pools {
			if err := CheckPool(p, n.AllowUnsharedPools); err != nil {
				n.Log.V(1).Info("Pool unusable on node; omitting topology segment", "pool", p.Name, "reason", err.Error())
				continue
			}
			segments[TopologyKey(n.DriverName, p.Name)] = strTrue
		}
		if len(segments) > 0 {
			resp.AccessibleTopology = &csi.Topology{Segments: segments}
		}
	}
	return resp, nil
}

// NodeGetCapabilities advertises expansion, stats and volume condition.
// There is no STAGE: kubelet does not pass the read-only flag to
// NodeStageVolume, and it decides between a read-write and a raw publish.
func (n *NodeServer) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	caps := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csi.NodeServiceCapability_RPC_VOLUME_CONDITION,
		csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	}
	out := make([]*csi.NodeServiceCapability, 0, len(caps))
	for _, c := range caps {
		out = append(out, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: c}}})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: out}, nil
}

type publishSpec struct {
	id         VolumeID
	rawID      string
	img        string
	lp         string
	ephDir     string
	ephemeral  bool
	readOnly   bool
	effFS      FSType
	mountFlags []string
	params     VolumeParams
	secrets    map[string]string
	podUID     string
	mountGroup string
	trimOn     bool
	trimMinLen uint64
	trimInt    time.Duration
	qos        QoSLimits
	rawAttrs   []byte
	target     string
	opts       targetOpts
}

// NodePublishVolume mounts the volume filesystem (read-write or read-only),
// bind-mounts the volume directory (read-only, raw), or bind-mounts the raw
// block device onto the target path.
func (n *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if n.stopping.Load() {
		return nil, status.Error(codes.Unavailable, "node plugin is shutting down")
	}
	rawID := req.GetVolumeId()
	if rawID == "" || strings.ContainsRune(rawID, 0) {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	params, err := parseVolumeContext(req.GetVolumeContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	vc := req.GetVolumeCapability()
	effFS, explicitFS, userFlags, err := resolveNodeMountConfig(req.GetVolumeContext(), vc, params)
	if err != nil {
		return nil, err
	}
	isBlock := vc.GetBlock() != nil
	if params.VolumeMode == VolModeBlock && !isBlock {
		return nil, status.Errorf(codes.InvalidArgument, "volumeMode %q requires a block volume_capability", VolModeBlock)
	}
	if isBlock && req.GetVolumeContext()[ParamVolumeMode] == string(VolModeFilesystem) && !params.AllowBlockMode {
		return nil, status.Errorf(codes.InvalidArgument, "volumeMode %q does not allow a block volume_capability", VolModeFilesystem)
	}
	target, err := validatePublishTargetPath(req.GetTargetPath(), isBlock)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	isEphemeral := req.GetVolumeContext()[csiParamEphemeral] == strTrue
	id, pool, ephSize, err := n.resolvePublishPoolAndID(rawID, isEphemeral, params, req.GetVolumeContext())
	if err != nil {
		return nil, err
	}

	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)
	log := n.Log.WithValues("volumeID", rawID, "target", target)

	readOnly := isReadOnlyPublish(req, vc, userFlags)
	mode := publishMode(isBlock, readOnly, params.ReadOnlyMode)
	singlePod := vc.GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER

	opts := newTargetOpts(readOnly, isBlock, singlePod, effFS, userFlags)
	if v := n.get(id); v != nil && v.TearingDown {
		// A previous unpublish failed half-way. Finish it before publishing
		// again so the new target never binds to a half-destroyed volume.
		if err := n.teardown(id, v); err != nil {
			return nil, status.Errorf(codes.Unavailable, "volume %s is still being torn down on this node: %v", rawID, err)
		}
	}
	if v := n.get(id); v != nil {
		if err := n.republishExistingVolume(ctx, id, v, rawID, target, mode, readOnly, isBlock, effFS, explicitFS, params.Encrypted, req.GetSecrets(), opts,
			vc.GetMount().GetVolumeMountGroup(), req.GetVolumeContext()[csiParamPodUID]); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	}

	// A pool whose shared filesystem is missing on this node would show an
	// empty directory; refuse before creating anything there.
	if err := CheckPool(pool, n.AllowUnsharedPools); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}

	spec, createdEph, err := n.preparePublishSpec(ctx, publishPrepInput{
		id:         id,
		rawID:      rawID,
		pool:       pool,
		isEph:      isEphemeral,
		ephSize:    ephSize,
		isBlock:    isBlock,
		readOnly:   readOnly,
		effFS:      effFS,
		mountFlags: userFlags,
		params:     params,
		secrets:    req.GetSecrets(),
		podUID:     req.GetVolumeContext()[csiParamPodUID],
		mountGroup: vc.GetMount().GetVolumeMountGroup(),
		target:     target,
	})
	if err != nil {
		return nil, err
	}
	spec.opts = opts
	cleanupEph := func() {
		if createdEph && spec.ephDir != "" {
			_ = os.RemoveAll(spec.ephDir)
		}
	}

	createdTarget, err := ensurePublishTarget(target, isBlock)
	if err != nil {
		cleanupEph()
		return nil, status.Errorf(codes.Internal, "create target: %v", err)
	}

	var v *nodeVolume
	switch mode {
	case ModeRaw:
		v, err = n.publishRaw(spec)
	case ModeBlock:
		v, err = n.publishBlock(ctx, spec)
	case ModeReadOnlyMount:
		v, err = n.publishFSMount(ctx, spec, true)
	default:
		v, err = n.publishFSMount(ctx, spec, false)
	}
	if err != nil {
		if createdTarget {
			_ = os.Remove(target)
		}
		// Keep ephemeral dir when rollback was incomplete so subsequent
		// teardown() can still match v.Image by inode and detach devices.
		if n.get(id) == nil {
			cleanupEph()
		}
		if status.Code(err) == codes.FailedPrecondition {
			log.Info("Publish refused", "mode", mode, "reason", err.Error())
		} else {
			log.Error(err, "Publish failed", "mode", mode)
		}
		return nil, err
	}
	log.Info("Published volume", "mode", mode, logKeyDevice, v.Device, "directIO", v.DirectIO)
	return &csi.NodePublishVolumeResponse{}, nil
}

func isRestrictiveMountFlag(f string) bool {
	switch f {
	case mountOptNoexec, mountOptNosuid, mountOptNodev, mountOptSync, mountOptDirsync:
		return true
	}
	return false
}

func (n *NodeServer) checkRepublishEncryption(ctx context.Context, rawID, mode, devPath string, cryptOpen, encrypted bool, secrets map[string]string) error {
	if mode == ModeRaw {
		return nil
	}
	if cryptOpen != encrypted {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s is published with encrypted=%v on this node; encrypted=%v was requested", rawID, cryptOpen, encrypted)
	}
	if !cryptOpen {
		return nil
	}
	pass, err := extractPassphrase(secrets)
	if err != nil {
		return err
	}
	defer clear(pass)
	if err := n.crypt().VerifyPassphrase(ctx, devPath, pass); err != nil {
		return status.Errorf(codes.PermissionDenied,
			"volume %s passphrase verification failed: %v", rawID, err)
	}
	return nil
}

// checkRepublish validates a publish of a volume that is already published
// on this node: the new target must be compatible with how it is attached.
func (n *NodeServer) checkRepublish(ctx context.Context, v *nodeVolume, rawID, target, mode string, readOnly, isBlock bool, effFS FSType, explicitFS, encrypted bool, secrets map[string]string, opts targetOpts) error {
	v.mu.Lock()
	prev, known := v.TargetOpts[target]
	listed := slices.Contains(v.Targets, target)
	existingSinglePod := v.hasSinglePodLocked()
	hasTargets := len(v.Targets) > 0
	existingFlags := slices.Clone(v.MountFlags)
	if len(existingFlags) == 0 {
		for _, t := range v.Targets {
			if to, ok := v.TargetOpts[t]; ok {
				existingFlags = to.MountFlags
				break
			}
		}
	}
	nbdFailed := v.nbdReconnectFailed
	fenced := v.selfFenced.Load()
	cryptOpen := v.CryptName != ""
	devPath := v.Device
	v.mu.Unlock()
	if fenced {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s was self-fenced after lease renewal failure; restart the workload to recover", rawID)
	}
	if nbdFailed {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s NBD device failed to reconnect after restart; restart the workload to recover", rawID)
	}
	if listed && known && !prev.equal(opts) {
		return status.Errorf(codes.AlreadyExists,
			"volume %s is already published at %s with incompatible options", rawID, target)
	}
	if !listed && hasTargets && (opts.SinglePod || existingSinglePod) {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s uses SINGLE_NODE_SINGLE_WRITER and is already published at another target on this node", rawID)
	}
	if v.Mode != mode {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s is already published %s on this node; a %s publish must wait until it is unpublished", rawID, v.Mode, mode)
	}
	if err := n.checkRepublishEncryption(ctx, rawID, mode, devPath, cryptOpen, encrypted, secrets); err != nil {
		return err
	}
	if mode == ModeBlock && v.ReadOnly != readOnly {
		// A read-only bind of a device node does not stop writes through
		// it, so mixing read-only and read-write targets of one block
		// volume would silently grant write access.
		return status.Errorf(codes.FailedPrecondition,
			"volume %s is already published %s on this node as a block device; a %s publish must wait until it is unpublished",
			rawID, rwWord(v.ReadOnly), rwWord(readOnly))
	}
	if !isBlock && explicitFS && v.FSType != "" && effFS != "" && v.FSType != effFS {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s is mounted as %s on this node; fsType %s was requested", rawID, v.FSType, effFS)
	}
	if !listed && hasTargets && !isBlock && mode != ModeRaw {
		for _, f := range opts.MountFlags {
			if isRestrictiveMountFlag(f) && !slices.Contains(existingFlags, f) {
				return status.Errorf(codes.FailedPrecondition,
					"volume %s is already mounted without required mount option %q", rawID, f)
			}
		}
	}
	return nil
}

type publishPrepInput struct {
	id         VolumeID
	rawID      string
	pool       Pool
	isEph      bool
	ephSize    int64
	isBlock    bool
	readOnly   bool
	effFS      FSType
	mountFlags []string
	params     VolumeParams
	secrets    map[string]string
	podUID     string
	mountGroup string
	target     string
}

func (n *NodeServer) preparePublishSpec(ctx context.Context, in publishPrepInput) (publishSpec, bool, error) {
	spec := publishSpec{
		id:         in.id,
		rawID:      in.rawID,
		ephemeral:  in.isEph,
		readOnly:   in.readOnly,
		effFS:      in.effFS,
		mountFlags: in.mountFlags,
		params:     in.params,
		secrets:    in.secrets,
		podUID:     in.podUID,
		mountGroup: in.mountGroup,
		trimOn:     in.params.TrimOnUnmount,
		trimMinLen: in.params.TrimMinLength,
		trimInt:    in.params.TrimInterval,
		qos:        in.params.QoS,
		target:     in.target,
	}
	createdEph := false
	if in.isEph {
		if err := n.checkEphemeralPoolReserve(in.pool, in.ephSize); err != nil {
			return publishSpec{}, false, err
		}
		spec.ephDir = ephemeralVolumeDir(in.pool, in.id.Name)
		if err := ensurePoolPathSafe(in.pool.Path, spec.ephDir); err != nil {
			return publishSpec{}, false, status.Error(codes.Internal, err.Error())
		}
		if _, statErr := os.Lstat(spec.ephDir); errors.Is(statErr, os.ErrNotExist) {
			createdEph = true
		} else if statErr != nil {
			return publishSpec{}, false, status.Error(codes.Internal, statErr.Error())
		}
		if err := mkdirShardParents(spec.ephDir); err != nil {
			return publishSpec{}, false, status.Errorf(codes.Internal, "create ephemeral dir: %v", err)
		}
		if err := os.Mkdir(spec.ephDir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return publishSpec{}, false, status.Errorf(codes.Internal, "create ephemeral dir: %v", err)
		}
		spec.img = filepath.Join(spec.ephDir, ImageName)
		spec.lp = filepath.Join(spec.ephDir, LeaseName)
		if err := ensurePoolPathSafe(in.pool.Path, spec.img); err != nil {
			if createdEph {
				_ = os.RemoveAll(spec.ephDir)
			}
			return publishSpec{}, false, status.Error(codes.Internal, err.Error())
		}
		err := createImageWithOptions(ctx, n.runner(), spec.img, CreateImageOptions{
			StagingDir:        stagingDir(n.poolRootOf(spec.img)),
			Size:              in.ephSize,
			FSType:            in.effFS,
			MMP:               in.params.MMP,
			BytesPerInode:     in.params.BytesPerInode,
			ReservedBlocksPct: in.params.ReservedBlocksPct,
			SkipFormat:        in.isBlock || in.params.Encrypted,
		})
		if err != nil {
			if createdEph {
				_ = os.RemoveAll(spec.ephDir)
			}
			return publishSpec{}, false, status.Errorf(codes.Internal, "create ephemeral image: %v", err)
		}
		return spec, createdEph, nil
	}

	vp := pathsOf(in.pool, in.id.Name)
	spec.img = vp.Image
	spec.lp = vp.Lease
	if err := ensurePoolPathSafe(in.pool.Path, spec.img); err != nil {
		return publishSpec{}, false, status.Error(codes.Internal, err.Error())
	}
	if err := ensurePoolPathSafe(in.pool.Path, vp.Meta); err != nil {
		return publishSpec{}, false, status.Error(codes.Internal, err.Error())
	}
	vm, mErr := readJSON[volumeMeta](vp.Meta)
	if mErr == nil {
		if vm.Encrypted != in.params.Encrypted {
			return publishSpec{}, false, status.Errorf(codes.InvalidArgument,
				"volume %s has encrypted=%v in metadata, incompatible with requested encrypted=%v",
				in.rawID, vm.Encrypted, in.params.Encrypted)
		}
		metaMode := normalizeVolMode(vm.VolumeMode)
		if !in.isBlock && metaMode == VolModeBlock {
			return publishSpec{}, false, status.Errorf(codes.InvalidArgument,
				"volume %s has block mode in metadata and cannot be published as a filesystem", in.rawID)
		}
		if in.isBlock && metaMode == VolModeFilesystem {
			return publishSpec{}, false, status.Errorf(codes.InvalidArgument,
				"volume %s has filesystem mode in metadata and cannot be published as a raw block device", in.rawID)
		}
	} else if !errors.Is(mErr, os.ErrNotExist) {
		return publishSpec{}, false, status.Error(codes.Internal, mErr.Error())
	}
	attrs, raw, err := readVolumeAttrsRaw(vp.Attrs)
	if err != nil {
		return publishSpec{}, false, status.Error(codes.Internal, err.Error())
	}
	if attrs != nil {
		applyVolumeAttrs(attrs, &spec.trimOn, &spec.trimMinLen, &spec.trimInt, &spec.qos)
		spec.rawAttrs = raw
	}
	return spec, false, nil
}

func (n *NodeServer) checkEphemeralPoolReserve(pool Pool, reqBytes int64) error {
	if n.PoolReservePercent <= 0 {
		return nil
	}
	totalBytes, availBytes, err := statfsCapacity(pool.Path)
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	reserveBytes := poolReserveBytes(totalBytes, n.PoolReservePercent)
	if availBytes <= reserveBytes || availBytes-reqBytes < reserveBytes {
		return status.Errorf(codes.ResourceExhausted,
			"pool %s available space (%d bytes) cannot satisfy ephemeral volume (%d bytes) above reserve floor (%d bytes)",
			pool.Name, availBytes, reqBytes, reserveBytes)
	}
	return nil
}

func (n *NodeServer) resolvePublishPoolAndID(rawID string, isEphemeral bool, params VolumeParams, volCtx map[string]string) (VolumeID, Pool, int64, error) {
	if isEphemeral {
		pool, err := n.Pools.Resolve(params.Pool)
		if err != nil {
			return VolumeID{}, Pool{}, 0, status.Error(codes.InvalidArgument, err.Error())
		}
		size := MinVolumeSize
		if rawSize, ok := volCtx[ParamEphemeralSize]; ok {
			size, err = ParseEphemeralSize(rawSize)
			if err != nil {
				return VolumeID{}, Pool{}, 0, status.Error(codes.InvalidArgument, err.Error())
			}
		}
		maxSize := n.MaxEphemeralVolumeSize
		if maxSize <= 0 {
			maxSize = DefaultMaxEphemeralVolumeSize
		}
		if size > maxSize {
			return VolumeID{}, Pool{}, 0, status.Errorf(codes.OutOfRange,
				"ephemeral volume size %d exceeds maximum allowed %d bytes", size, maxSize)
		}
		return VolumeID{Name: sanitizeEphemeralName(rawID)}, pool, size, nil
	}
	id, err := ParseVolumeID(rawID)
	if err != nil {
		return VolumeID{}, Pool{}, 0, status.Error(codes.InvalidArgument, err.Error())
	}
	pool, err := n.Pools.Resolve(id.Pool)
	if err != nil {
		return VolumeID{}, Pool{}, 0, status.Error(codes.NotFound, err.Error())
	}
	return id, pool, 0, nil
}

func isReadOnlyPublish(req *csi.NodePublishVolumeRequest, vc *csi.VolumeCapability, userFlags []string) bool {
	if req.GetReadonly() ||
		vc.GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY ||
		vc.GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY {
		return true
	}
	roFromFlags := false
	for _, f := range userFlags {
		switch f {
		case "ro":
			roFromFlags = true
		case "rw":
			roFromFlags = false
		}
	}
	return roFromFlags
}

func publishMode(isBlock, readOnly bool, roMode ReadOnlyMode) string {
	if isBlock {
		return ModeBlock
	}
	if readOnly {
		if roMode == ReadOnlyRaw {
			return ModeRaw
		}
		return ModeReadOnlyMount
	}
	return ModeReadWrite
}

func validatePublishTargetPath(target string, isBlock bool) (string, error) {
	if isBlock {
		return validateBlockTargetPath(target)
	}
	return validateTargetPath(target)
}

func ensurePublishTarget(target string, isBlock bool) (bool, error) {
	if !isBlock {
		_, statErr := os.Lstat(target)
		created := errors.Is(statErr, os.ErrNotExist)
		if err := os.MkdirAll(target, 0o750); err != nil {
			return false, err
		}
		return created, nil
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return false, err
	}
	if _, err := os.Lstat(target); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		if errors.Is(err, unix.ELOOP) {
			return false, fmt.Errorf("block target %s: %w", target, ErrSymlink)
		}
		return false, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(target)
		return false, err
	}
	return true, nil
}

// validateNodeCapability checks a capability on the node, where fsType
// comes from the volume context and ext4 is the default the capability may
// name explicitly.
func validateNodeCapability(c *csi.VolumeCapability, fsType FSType) error {
	return validateVolumeCapability(c, fsType, true)
}

func resolveNodeMountConfig(volCtx map[string]string, vc *csi.VolumeCapability, params VolumeParams) (FSType, bool, []string, error) {
	if err := validateNodeCapability(vc, params.FSType); err != nil {
		return "", false, nil, err
	}
	m := vc.GetMount()
	if m == nil {
		return params.FSType, false, nil, nil
	}
	explicitFS := volCtx[ParamFsType] != "" || volCtx[csiParamFsType] != ""
	effFS := params.FSType
	if effFS == "" {
		effFS = FSTypeExt4
	}
	if m.GetFsType() != "" {
		explicitFS = true
		capFS, err := ParseFSType(m.GetFsType())
		if err != nil {
			return "", false, nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if explicitRaw, ok := volCtx[ParamFsType]; ok && explicitRaw != "" && capFS != params.FSType {
			return "", false, nil, status.Errorf(codes.InvalidArgument, "volume capability fsType %q conflicts with %s=%q", capFS, ParamFsType, explicitRaw)
		}
		if explicitCSI, ok := volCtx[csiParamFsType]; ok && explicitCSI != "" && capFS != params.FSType {
			return "", false, nil, status.Errorf(codes.InvalidArgument, "volume capability fsType %q conflicts with %s=%q", capFS, csiParamFsType, explicitCSI)
		}
		effFS = capFS
	}
	flags, err := ValidateMountFlags(string(effFS), m.GetMountFlags())
	if err != nil {
		return "", false, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return effFS, explicitFS, flags, nil
}

func buildMountOptions(fsType FSType, readOnly bool, userFlags []string) []string {
	var base []string
	switch {
	case readOnly && fsType == FSTypeXFS:
		base = xfsReadOnlyMountOptions
	case readOnly:
		base = ext4ReadOnlyMountOptions
	case fsType == FSTypeXFS:
		base = []string{optNoatime}
	default:
		base = ext4MountOptions
	}
	overrideAtime := slices.Contains(userFlags, mountOptRelatime) || slices.Contains(userFlags, mountOptStrictatime)
	out := make([]string, 0, len(base)+len(userFlags))
	for _, opt := range base {
		if overrideAtime && opt == optNoatime {
			continue
		}
		if !slices.Contains(out, opt) {
			out = append(out, opt)
		}
	}
	for _, opt := range userFlags {
		if readOnly && opt == "rw" {
			continue
		}
		if !slices.Contains(out, opt) {
			out = append(out, opt)
		}
	}
	return out
}

// extractPassphrase copies the LUKS passphrase out of the CSI secrets map into
// a private byte slice that callers clear (defer clear(pass)) once cryptsetup
// has consumed it. The Go string in the request cannot be wiped, but keeping
// only one short-lived mutable copy bounds how long key material lingers.
func extractPassphrase(secrets map[string]string) ([]byte, error) {
	for _, key := range []string{secretKeyPassphrase, secretKeyEncryption} {
		if val := secrets[key]; val != "" {
			return []byte(val), nil
		}
	}
	return nil, status.Error(codes.InvalidArgument, "encrypted volume requires passphrase or encryptionKey secret")
}

func sanitizeEphemeralName(raw string) string {
	if ValidateName(raw) == nil {
		return raw
	}
	lower := strings.ToLower(raw)
	var b strings.Builder
	b.Grow(len(lower))
	var prevDot bool
	for i := range len(lower) {
		c := lower[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			prevDot = false
			continue
		}
		if c == '.' && !prevDot {
			b.WriteByte('.')
			prevDot = true
			continue
		}
		b.WriteByte('-')
		prevDot = false
	}
	sanitized := strings.Trim(b.String(), "-.")
	sum := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(sum[:4])
	maxPrefix := maxNameLength - len(suffix) - 1
	if len(sanitized) > maxPrefix {
		sanitized = strings.TrimRight(sanitized[:maxPrefix], "-.")
	}
	if sanitized == "" {
		sanitized = "vol"
	}
	return sanitized + "-" + suffix
}

func validateAnyTargetPath(target string) (string, error) {
	if target == "" || strings.ContainsRune(target, 0) || !filepath.IsAbs(target) {
		return "", fmt.Errorf("target_path must be an absolute path")
	}
	for part := range strings.SplitSeq(target, string(filepath.Separator)) {
		if part == ".." {
			return "", fmt.Errorf("target_path %q must not contain '..'", target)
		}
	}
	clean := filepath.Clean(target)
	if clean == "/" {
		return "", fmt.Errorf("target_path must not be '/'")
	}
	if st, err := os.Lstat(clean); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("target_path %s: %w", clean, ErrSymlink)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return clean, nil
}

func validateBlockTargetPath(target string) (string, error) {
	clean, err := validateAnyTargetPath(target)
	if err != nil {
		return "", err
	}
	parent := filepath.Dir(clean)
	if pst, err := os.Lstat(parent); err == nil {
		if pst.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("target_path parent %s: %w", parent, ErrSymlink)
		}
		if !pst.IsDir() {
			return "", fmt.Errorf("target_path parent %s is not a directory", parent)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if st, err := os.Lstat(clean); err == nil {
		if st.IsDir() {
			return "", fmt.Errorf("target_path %s is a directory", clean)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return clean, nil
}

func saveStateError(err error) error {
	return status.Errorf(codes.Internal, "save state: %v", err)
}

func rwWord(readOnly bool) string {
	if readOnly {
		return "read-only"
	}
	return "read-write"
}

func (n *NodeServer) addTarget(id VolumeID, v *nodeVolume, target, podUID string, opts targetOpts) error {
	readOnly := opts.ReadOnly
	v.mu.Lock()
	alreadyListed := slices.Contains(v.Targets, target)
	v.mu.Unlock()
	if alreadyListed {
		if st, err := n.Host.MountState(target); err == nil && st.Mounted {
			return nil
		}
	}

	var err error
	switch v.Mode {
	case ModeRaw:
		err = n.bindRawTarget(v, target)
	case ModeBlock:
		src := v.Device
		if v.CryptName != "" {
			src = n.crypt().DevicePath(v.CryptName)
		}
		err = n.Host.BindMountFile(src, target, readOnly || v.ReadOnly)
	case ModeReadOnlyMount:
		err = n.Host.BindMount(v.Mount, target, true)
	default:
		err = n.Host.BindMount(v.Mount, target, false)
	}
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}

	v.mu.Lock()
	addedTarget := !slices.Contains(v.Targets, target)
	if addedTarget {
		v.Targets = append(v.Targets, target)
	}
	prevOpts, hadOpts := v.TargetOpts[target]
	v.setTargetOpts(target, opts)
	prevPodUID, hadPodUID := v.TargetPodUIDs[target]
	prevPrimaryPodUID := v.PodUID
	if podUID != "" {
		v.setTargetPodUID(target, podUID)
		if v.PodUID == "" {
			v.PodUID = podUID
		}
	}
	v.mu.Unlock()
	if err := n.save(id, v); err != nil {
		v.mu.Lock()
		if addedTarget {
			v.Targets = slices.DeleteFunc(v.Targets, func(t string) bool { return t == target })
		}
		if hadOpts {
			v.TargetOpts[target] = prevOpts
		} else {
			delete(v.TargetOpts, target)
		}
		if hadPodUID {
			v.TargetPodUIDs[target] = prevPodUID
		} else {
			delete(v.TargetPodUIDs, target)
		}
		v.PodUID = prevPrimaryPodUID
		v.mu.Unlock()
		if v.Mode == ModeRaw {
			_ = n.Host.Unmount(filepath.Join(target, ImageName))
		}
		_ = n.Host.Unmount(target)
		return saveStateError(err)
	}
	if podUID != "" {
		v.qosMu.Lock()
		v.mu.Lock()
		curQoS := v.QoS
		v.mu.Unlock()
		if !curQoS.IsZero() {
			if err := n.applyQoSToPod(v, podUID, curQoS); err != nil {
				n.Log.Error(err, "Failed to apply QoS for additional target pod", "volumeID", v.VolumeID, logKeyPod, podUID)
			}
		}
		v.qosMu.Unlock()
	}
	return nil
}

// setTargetOpts records opts for target. Callers hold v.mu.
func (v *nodeVolume) setTargetOpts(target string, opts targetOpts) {
	if v.TargetOpts == nil {
		v.TargetOpts = make(map[string]targetOpts)
	}
	v.TargetOpts[target] = opts
}

// setTargetPodUID records podUID for target. Callers hold v.mu.
func (v *nodeVolume) setTargetPodUID(target, podUID string) {
	if v.TargetPodUIDs == nil {
		v.TargetPodUIDs = make(map[string]string)
	}
	v.TargetPodUIDs[target] = podUID
}

func (v *nodeVolume) hasSinglePodLocked() bool {
	for _, o := range v.TargetOpts {
		if o.SinglePod {
			return true
		}
	}
	return false
}

func (v *nodeVolume) primaryPodUIDLocked() string {
	for _, t := range v.Targets {
		if uid := v.TargetPodUIDs[t]; uid != "" {
			return uid
		}
	}
	for _, uid := range v.TargetPodUIDs {
		if uid != "" {
			return uid
		}
	}
	return ""
}

func (v *nodeVolume) pruneDeadTargets(live []string) {
	v.Targets = live
	for t := range v.TargetOpts {
		if !slices.Contains(live, t) {
			delete(v.TargetOpts, t)
		}
	}
	hadPodMap := len(v.TargetPodUIDs) > 0
	for t := range v.TargetPodUIDs {
		if !slices.Contains(live, t) {
			delete(v.TargetPodUIDs, t)
		}
	}
	if hadPodMap {
		v.PodUID = v.primaryPodUIDLocked()
	} else if len(live) == 0 {
		v.PodUID = ""
	}
}

func (v *nodeVolume) hasTarget(path string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if slices.Contains(v.Targets, path) {
		return true
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	for _, t := range v.Targets {
		if t == resolved {
			return true
		}
		if rt, rErr := filepath.EvalSymlinks(t); rErr == nil && rt == resolved {
			return true
		}
	}
	return false
}

// allPodUIDs returns all unique non-empty pod UIDs currently associated with v.
func (v *nodeVolume) allPodUIDs() []string {
	seen := make(map[string]struct{}, len(v.TargetPodUIDs)+1)
	var out []string
	if v.PodUID != "" {
		seen[v.PodUID] = struct{}{}
		out = append(out, v.PodUID)
	}
	for _, uid := range v.TargetPodUIDs {
		if uid == "" {
			continue
		}
		if _, ok := seen[uid]; !ok {
			seen[uid] = struct{}{}
			out = append(out, uid)
		}
	}
	return out
}

// imageError maps an error from opening or attaching an image to a CSI
// status.
func imageError(id VolumeID, err error) error {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return status.Errorf(codes.NotFound, "volume %s has no %s", id, ImageName)
	case errors.Is(err, loopdev.ErrGPFSDirectIOUnsafe):
		return status.Errorf(codes.FailedPrecondition,
			"volume %s: %v; set the StorageClass parameter directIO=off (or preferred on kernels unaffected by IBM APAR IJ60020)", id, err)
	case errors.Is(err, loopdev.ErrDirectIOUnavailable):
		return status.Errorf(codes.FailedPrecondition,
			"volume %s: %v; set the StorageClass parameter directIO=preferred to accept buffered I/O", id, err)
	case errors.Is(err, nbddev.ErrNetlinkRequired):
		return status.Errorf(codes.FailedPrecondition, "volume %s: %v", id, err)
	}
	return volumeInternalError(id, err)
}

func volumeInternalError(id VolumeID, err error) error {
	return status.Errorf(codes.Internal, "volume %s: %v", id, err)
}

func invalidVolumeIDError(rawID string) error {
	return status.Errorf(codes.InvalidArgument, "volume id %q is not <pool>/<name>", rawID)
}

func (n *NodeServer) runner() Runner {
	if n.Runner == nil {
		return ExecRunner{}
	}
	return n.Runner
}

func (n *NodeServer) crypt() CryptManager {
	if n.Crypt == nil {
		return NewCryptManagerForDriver(n.DriverName)
	}
	return n.Crypt
}

func (n *NodeServer) qos() QoSManager {
	if n.QoS == nil {
		root := n.CgroupRoot
		if root == "" {
			root = DefaultCgroupRoot
		}
		return NewQoSManager(root)
	}
	return n.QoS
}

func (n *NodeServer) leaseTTL() time.Duration {
	if n.LeaseTTL <= 0 {
		return DefaultLeaseTTL
	}
	return n.LeaseTTL
}

func (n *NodeServer) readDevSuperblock(devPath string) (Superblock, error) {
	if n.readDevSB != nil {
		return n.readDevSB(devPath)
	}
	return readDeviceSuperblock(devPath)
}

func (n *NodeServer) deviceSize(devPath string) (int64, error) {
	if n.readDevSz != nil {
		return n.readDevSz(devPath)
	}
	resolved, err := resolveBlockOrLoopDevice(devPath)
	if err != nil {
		return 0, err
	}
	f, err := os.OpenFile(resolved, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	return f.Seek(0, io.SeekEnd)
}

// openLocked opens an image for attaching and takes the OFD lock the loop
// device will keep: exclusive for a read-write publish, shared otherwise.
// Locking the very descriptor the device holds makes the lock live exactly
// as long as the device is bound (guard 1). On GPFS, directIO=preferred falls
// back to buffered I/O and params records that.
func (n *NodeServer) openLocked(id VolumeID, img string, readOnly bool, params *VolumeParams) (*os.File, error) {
	f, err := n.Host.OpenBacking(img, readOnly, params.DirectIO != loopdev.DirectIOOff)
	if errors.Is(err, loopdev.ErrGPFSDirectIOUnsafe) && params.DirectIO == loopdev.DirectIOPreferred {
		n.Log.Info("GPFS backing detected; falling back from O_DIRECT to buffered loop I/O (only safe on kernels unaffected by IBM APAR IJ60020)",
			"volumeID", id.String(), "image", img)
		params.DirectIO = loopdev.DirectIOOff
		f, err = n.Host.OpenBacking(img, readOnly, false)
	}
	if err != nil {
		return nil, imageError(id, err)
	}
	if err := lockFile(f, !readOnly); err != nil {
		_ = f.Close()
		if !errors.Is(err, ErrLocked) {
			return nil, status.Error(codes.Internal, err.Error())
		}
		n.Metrics.IncLockConflict(metricRoleNode)
		if readOnly {
			return nil, status.Errorf(codes.FailedPrecondition,
				"volume %s is mounted read-write; a read-only publish needs it stopped or a snapshot", id)
		}
		return nil, status.Errorf(codes.FailedPrecondition,
			"volume %s is in use (mounted on another node or published read-only); retrying", id)
	}
	return f, nil
}

// checkLease refuses a publish while another node holds a fresh lease
// (guard 2): the lock was free, so the shared filesystem's lock manager may
// have lost state.
func (n *NodeServer) checkLease(id VolumeID, path string) error {
	lease, err := readLease(path)
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	if lease != nil && lease.Node != n.NodeID && leaseAliveWithClock(n.poolRootOf(path), lease, n.now(), n.leaseTTL(), nil, n.Now == nil) {
		n.Metrics.IncLockConflict(metricRoleNode)
		return status.Errorf(codes.FailedPrecondition,
			"volume %s has a live read-write lease from node %s (heartbeat %s) although its lock is free; the shared filesystem lock may be ineffective",
			id, lease.Node, lease.Heartbeat.Format(time.RFC3339))
	}
	return nil
}

// qosDevices returns all block devices that should receive cgroup v2 io.max
// rules for v. For LUKS2 encrypted volumes this includes BOTH the dm-crypt
// mapper device (where pod-originated I/O is charged) and the underlying loop
// device.
func (n *NodeServer) qosDevices(v *nodeVolume) []string {
	var devs []string
	if v.CryptName != "" {
		if dm := n.crypt().DevicePath(v.CryptName); dm != "" {
			devs = append(devs, dm)
		}
	}
	if v.Device != "" && !slices.Contains(devs, v.Device) {
		devs = append(devs, v.Device)
	}
	return devs
}

func (n *NodeServer) applyQoSToPod(v *nodeVolume, podUID string, qos QoSLimits) error {
	if podUID == "" || qos.IsZero() {
		return nil
	}
	devs := n.qosDevices(v)
	var applied []string
	for _, dev := range devs {
		err := n.qos().Apply(podUID, dev, qos)
		if err == nil {
			applied = append(applied, dev)
			continue
		}
		for _, prev := range applied {
			_ = n.qos().Clear(podUID, prev)
		}
		if errors.Is(err, ErrQoSUnsupported) {
			n.Log.Info("Host does not support cgroup v2 io QoS; continuing without QoS enforcement",
				"volumeID", v.VolumeID, logKeyPod, podUID, "reason", err.Error())
			return nil
		}
		return status.Errorf(codes.Internal, "apply QoS: %v", err)
	}
	return nil
}

func (n *NodeServer) clearQoSForPod(v *nodeVolume, podUID string) {
	if podUID == "" {
		return
	}
	for _, dev := range n.qosDevices(v) {
		if err := n.qos().Clear(podUID, dev); err != nil && !errors.Is(err, ErrQoSUnsupported) && !errors.Is(err, os.ErrNotExist) {
			n.Log.Error(err, "Failed to clear pod QoS", "volumeID", v.VolumeID, logKeyPod, podUID, logKeyDevice, dev)
		}
	}
}

func (n *NodeServer) applyPublishQoS(v *nodeVolume) error {
	if v.QoS.IsZero() {
		return nil
	}
	for _, podUID := range v.allPodUIDs() {
		if err := n.applyQoSToPod(v, podUID, v.QoS); err != nil {
			return err
		}
	}
	return nil
}

func (n *NodeServer) openLockedForBackend(id VolumeID, img string, readOnly bool, backend IOBackend, params *VolumeParams) (*os.File, error) {
	if backend == IOBackendNBD {
		nh, ok := n.nbdHost()
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "ioBackend=nbd is not supported by this host")
		}
		f, err := nh.OpenNBDBacking(img, readOnly, params.DirectIO != loopdev.DirectIOOff)
		if err != nil {
			return nil, imageError(id, err)
		}
		if err := lockFile(f, !readOnly); err != nil {
			_ = f.Close()
			if !errors.Is(err, ErrLocked) {
				return nil, status.Error(codes.Internal, err.Error())
			}
			n.Metrics.IncLockConflict(metricRoleNode)
			if readOnly {
				return nil, status.Errorf(codes.FailedPrecondition,
					"volume %s is mounted read-write; a read-only publish needs it stopped or a snapshot", id)
			}
			return nil, status.Errorf(codes.FailedPrecondition,
				"volume %s is in use (mounted on another node or published read-only); retrying", id)
		}
		return f, nil
	}
	return n.openLocked(id, img, readOnly, params)
}

func (n *NodeServer) attachBlockBackend(id VolumeID, v *nodeVolume, f *os.File, readOnly, keepBound bool, params VolumeParams) (cleanupOnErr func(), closeAfterMount func(), err error) {
	if v.Backend == IOBackendNBD {
		nh, ok := n.nbdHost()
		if !ok {
			return nil, nil, status.Error(codes.FailedPrecondition, "ioBackend=nbd is not supported by this host")
		}
		wantDIO := params.DirectIO != loopdev.DirectIOOff
		dev, aErr := nh.AttachNBD(f, n.buildNBDOptions(nh, v, readOnly, wantDIO, params.WriteCoalesce))
		if aErr != nil {
			return nil, nil, imageError(id, aErr)
		}
		if wantDIO && !dev.DirectIO && params.DirectIO == loopdev.DirectIORequired {
			_ = nh.DetachNBD(dev.Path)
			return nil, nil, imageError(id, loopdev.ErrDirectIOUnavailable)
		}
		v.Device, v.DirectIO = dev.Path, dev.DirectIO
		return func() { _ = nh.DetachNBD(dev.Path) }, func() {}, nil
	}
	dev, devHandle, aErr := n.Host.Attach(f, loopdev.Options{
		DirectIO:  params.DirectIO,
		ReadOnly:  readOnly,
		KeepBound: keepBound,
	})
	if aErr != nil {
		return nil, nil, imageError(id, aErr)
	}
	v.Device, v.DirectIO = dev.Path, dev.DirectIO
	closeHandle := func() { _ = devHandle.Close() }
	return closeHandle, closeHandle, nil
}

func (n *NodeServer) publishFSMount(ctx context.Context, spec publishSpec, readOnly bool) (*nodeVolume, error) {
	backend, err := n.resolveEffectiveBackend(spec.img, spec.params.IOBackend)
	if err != nil {
		return nil, err
	}
	pass, f, sb, effFS, userFlags, err := n.openFSBackingAndCheck(spec, readOnly, backend)
	if err != nil {
		return nil, err
	}
	defer clear(pass)
	defer func() { _ = f.Close() }()

	mode := ModeReadWrite
	if readOnly {
		mode = ModeReadOnlyMount
	}
	now := n.now()
	v := &nodeVolume{
		VolumeID:      spec.rawID,
		Mode:          mode,
		Backend:       backend,
		WriteCoalesce: spec.params.WriteCoalesce,
		FSType:        effFS,
		Image:         spec.img,
		Lease:         spec.lp,
		Mount:         n.mountDir(spec.id),
		ReadOnly:      readOnly,
		Ephemeral:     spec.ephemeral,
		EphemeralDir:  spec.ephDir,
		PodUID:        spec.podUID,
		TargetPodUIDs: initTargetPodUIDs(spec.target, spec.podUID),
		TrimOnUnmount: spec.trimOn,
		TrimMinLength: spec.trimMinLen,
		TrimInterval:  spec.trimInt,
		QoS:           spec.qos,
		acquired:      now,
		lastAttrsRaw:  spec.rawAttrs,
	}

	keepLease := false
	if !readOnly {
		if err := writeLease(spec.lp, n.lease(v, now)); err != nil {
			return nil, status.Errorf(codes.Internal, "write lease: %v", err)
		}
		defer func() {
			if !keepLease {
				_ = removeLease(spec.lp, n.NodeID)
			}
		}()
		if !spec.params.Encrypted && effFS == FSTypeExt4 && sb.Errors {
			if err := n.runNodeFsck(ctx, spec.id, spec.img); err != nil {
				return nil, err
			}
		}
	}

	cleanupOnErr, closeAfterMount, err := n.attachBlockBackend(spec.id, v, f, readOnly, false, spec.params)
	if err != nil {
		return nil, err
	}
	mountDev := v.Device

	if spec.params.Encrypted {
		v.CryptName = n.crypt().MapperName(spec.id)
	}
	// Persist a TearingDown pre-publish state record before opening LUKS or
	// mounting so a crash/OOM mid-publish is cleaned up by recover() on restart.
	if err := n.persistPrePublish(spec.id, v); err != nil {
		cleanupOnErr()
		return nil, saveStateError(err)
	}

	if spec.params.Encrypted {
		var cryptRollbackIncomplete bool
		mountDev, sb, effFS, userFlags, cryptRollbackIncomplete, err = n.openEncryptedFS(ctx, spec, v, v.Device, pass, readOnly)
		if err != nil {
			if cryptRollbackIncomplete {
				keepLease = true
				n.retainFailedRollback(spec.id, v)
			} else {
				cleanupOnErr()
				n.clearPrePublishState(spec.id)
			}
			return nil, err
		}
		v.FSType = effFS
	}
	v.MountFlags = slices.Clone(userFlags)
	rollbackIncomplete, err := n.mountAndFinalizeFS(ctx, spec, v, cleanupOnErr, closeAfterMount, mountDev, sb, effFS, userFlags, readOnly)
	if err != nil {
		if rollbackIncomplete {
			keepLease = true
			n.retainFailedRollback(spec.id, v)
		} else {
			n.clearPrePublishState(spec.id)
		}
		return nil, err
	}
	if !readOnly {
		keepLease = true
		n.startHeartbeat(v)
	}
	return v, nil
}

func (n *NodeServer) openFSBackingAndCheck(spec publishSpec, readOnly bool, backend IOBackend) ([]byte, *os.File, Superblock, FSType, []string, error) {
	var pass []byte
	if spec.params.Encrypted {
		var err error
		pass, err = extractPassphrase(spec.secrets)
		if err != nil {
			return nil, nil, Superblock{}, "", nil, err
		}
	}
	f, err := n.openLockedForBackend(spec.id, spec.img, readOnly, backend, &spec.params)
	if err != nil {
		clear(pass)
		return nil, nil, Superblock{}, "", nil, err
	}

	var sb Superblock
	effFS := spec.effFS
	userFlags := spec.mountFlags
	if !spec.params.Encrypted {
		sb, err = readSuperblock(spec.img)
		if err != nil {
			_ = f.Close()
			return nil, nil, Superblock{}, "", nil, imageError(spec.id, err)
		}
		if sb.FSType != "" && sb.FSType != effFS {
			effFS = sb.FSType
			userFlags, err = ValidateMountFlags(string(effFS), userFlags)
			if err != nil {
				_ = f.Close()
				return nil, nil, Superblock{}, "", nil, status.Error(codes.InvalidArgument, err.Error())
			}
		}
	}
	if !spec.ephemeral {
		if err := n.checkLease(spec.id, spec.lp); err != nil {
			clear(pass)
			_ = f.Close()
			return nil, nil, Superblock{}, "", nil, err
		}
	}
	return pass, f, sb, effFS, userFlags, nil
}

func (n *NodeServer) mountAndFinalizeFS(
	ctx context.Context,
	spec publishSpec,
	v *nodeVolume,
	cleanupOnErr func(),
	closeAfterMount func(),
	mountDev string,
	sb Superblock,
	effFS FSType,
	userFlags []string,
	readOnly bool,
) (rollbackIncomplete bool, err error) {
	closeCrypt := func() bool {
		if v.CryptName != "" {
			if cErr := n.crypt().Close(context.WithoutCancel(ctx), v.CryptName); cErr != nil {
				return false
			}
			v.CryptName = ""
		}
		return true
	}
	if err := os.MkdirAll(v.Mount, 0o700); err != nil {
		cryptOK := closeCrypt()
		if cryptOK {
			cleanupOnErr()
		}
		return !cryptOK, status.Errorf(codes.Internal, "create mount dir: %v", err)
	}
	if !readOnly {
		if effFS == FSTypeXFS {
			if err := n.settleXFSUUID(ctx, filepath.Dir(spec.img), mountDev, v.Mount); err != nil {
				cryptOK := closeCrypt()
				if cryptOK {
					cleanupOnErr()
				}
				_ = os.Remove(v.Mount)
				return !cryptOK, volumeInternalError(spec.id, err)
			}
		} else {
			_ = os.Remove(filepath.Join(filepath.Dir(spec.img), UUIDPendingName))
		}
	}
	opts := buildMountOptions(effFS, readOnly, userFlags)
	// Guard 3 for ext4: with MMP enabled this mount waits about
	// 2*mmp_update_interval+1 seconds and fails if another node updates the
	// MMP block meanwhile.
	mountErr := n.Host.MountFS(mountDev, v.Mount, string(effFS), opts)
	// From here the mount (or dm-crypt target) holds a loop device; closing
	// our handle lets LO_FLAGS_AUTOCLEAR detach it at unmount/crypt-close, or
	// right now when mount failed. For NBD, closeAfterMount is a no-op and
	// cleanupOnErr detaches the NBD device.
	if mountErr != nil {
		cryptOK := closeCrypt()
		if cryptOK {
			cleanupOnErr()
		}
		_ = os.Remove(v.Mount)
		return !cryptOK, volumeInternalError(spec.id, mountErr)
	}
	closeAfterMount()

	cleanupMounted := func() bool {
		umountOK := n.Host.Unmount(v.Mount) == nil
		if umountOK {
			_ = os.Remove(v.Mount)
		}
		cryptOK := umountOK && closeCrypt()
		if v.Backend == IOBackendNBD && umountOK && cryptOK {
			cleanupOnErr()
		}
		return !umountOK || !cryptOK
	}
	if !readOnly {
		if err := n.growFilesystem(ctx, v, sb); err != nil {
			return cleanupMounted(), volumeInternalError(spec.id, err)
		}
	}
	if err := n.applyPublishQoS(v); err != nil {
		return cleanupMounted(), err
	}
	if incomplete, err := n.finishPublish(spec.id, v, spec.target, spec.opts); err != nil {
		if !v.QoS.IsZero() {
			n.clearQoSForPod(v, v.PodUID)
		}
		cryptOK := !incomplete && closeCrypt()
		if v.Backend == IOBackendNBD && !incomplete && cryptOK {
			cleanupOnErr()
		}
		return incomplete || !cryptOK, err
	}
	return false, nil
}

func (n *NodeServer) runNodeFsck(ctx context.Context, id VolumeID, target string) error {
	if err := n.fsck(ctx, target); err != nil {
		n.Metrics.IncFsckRun(metricResultFailed)
		return status.Errorf(codes.Internal, "volume %s recorded filesystem errors and e2fsck could not repair them: %v", id, err)
	}
	n.Metrics.IncFsckRun(metricResultRepaired)
	return nil
}

const luksVirginCheckBytes = 16 << 10

// isImageHeaderZero reports whether the first luksVirginCheckBytes of path are
// all zeros, distinguishing a freshly provisioned empty image from an existing
// unencrypted filesystem or a volume with a damaged LUKS2 header.
func isImageHeaderZero(path string) (bool, error) {
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, luksVirginCheckBytes)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return false, err
	}
	return isZero(buf[:n]), nil
}

func openLUKSDevice(ctx context.Context, cryptMgr CryptManager, id VolumeID, imgPath, loopPath string, pass []byte, readOnly bool) (mapperName, mapperDev string, formatted bool, err error) {
	if !readOnly {
		isLuks, lErr := cryptMgr.IsLuks(ctx, loopPath)
		if lErr != nil {
			return "", "", false, status.Errorf(codes.Internal, "check LUKS header: %v", lErr)
		}
		if !isLuks {
			if imgPath != "" {
				virgin, zErr := isImageHeaderZero(imgPath)
				if zErr != nil {
					return "", "", false, status.Errorf(codes.Internal, "inspect backing image before LUKS format: %v", zErr)
				}
				if !virgin {
					return "", "", false, status.Errorf(codes.DataLoss,
						"volume %s backing image contains non-zero data without a valid LUKS2 header; refusing destructive luksFormat", id)
				}
			}
			if fErr := cryptMgr.Format(ctx, loopPath, pass); fErr != nil {
				return "", "", false, status.Errorf(codes.Internal, "format LUKS2: %v", fErr)
			}
			formatted = true
		}
	}
	mapperName = cryptMgr.MapperName(id)
	mapperDev, err = cryptMgr.Open(ctx, loopPath, mapperName, pass, readOnly)
	if err != nil {
		if cryptMgr.IsOpen(mapperName) {
			_ = cryptMgr.Close(context.WithoutCancel(ctx), mapperName)
		}
		return "", "", formatted, status.Errorf(codes.Internal, "open LUKS2: %v", err)
	}
	return mapperName, mapperDev, formatted, nil
}

func (n *NodeServer) openEncryptedFS(ctx context.Context, spec publishSpec, v *nodeVolume, loopPath string, pass []byte, readOnly bool) (string, Superblock, FSType, []string, bool, error) {
	cryptMgr := n.crypt()
	mapperName, mapperDev, formatted, err := openLUKSDevice(ctx, cryptMgr, spec.id, spec.img, loopPath, pass, readOnly)
	if err != nil {
		v.CryptName = ""
		return "", Superblock{}, "", nil, false, err
	}
	v.CryptName = mapperName
	closeCrypt := func() bool {
		if cErr := cryptMgr.Close(context.WithoutCancel(ctx), mapperName); cErr != nil {
			return false
		}
		v.CryptName = ""
		return true
	}

	effFS := spec.effFS
	fsInitMarker := filepath.Join(filepath.Dir(spec.img), FSInitMarkerName)
	var sb Superblock
	var sbErr error
	if formatted {
		// Freshly LUKS-formatted payload is all-zero ciphertext whose AES-XTS
		// plaintext is pseudorandom (1/65536 chance of colliding with 0xEF53
		// and an invalid log_block_size). Format the filesystem directly.
		sbErr = errUnrecognizedFS
	} else {
		sb, sbErr = n.readDevSuperblock(mapperDev)
	}
	if errors.Is(sbErr, errUnrecognizedFS) && !readOnly {
		// Refuse destructive automatic mkfs if this encrypted volume was
		// already formatted/mounted before (guards against superblock
		// corruption silently wiping production data).
		if !formatted {
			if _, statErr := os.Lstat(fsInitMarker); statErr == nil {
				return "", Superblock{}, "", nil, !closeCrypt(), status.Errorf(codes.DataLoss,
					"volume %s encrypted filesystem superblock is unreadable on an already-initialized volume; refusing destructive reformat", spec.id)
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return "", Superblock{}, "", nil, !closeCrypt(), status.Errorf(codes.Internal, "check encrypted fs init marker: %v", statErr)
			}
		}
		err = formatImage(ctx, n.runner(), mapperDev, effFS, CreateImageOptions{
			FSType:            effFS,
			MMP:               spec.params.MMP,
			BytesPerInode:     spec.params.BytesPerInode,
			ReservedBlocksPct: spec.params.ReservedBlocksPct,
		})
		if err != nil {
			return "", Superblock{}, "", nil, !closeCrypt(), status.Errorf(codes.Internal, "format encrypted %s: %v", effFS, err)
		}
		sb, sbErr = n.readDevSuperblock(mapperDev)
		if sbErr == nil {
			if mErr := writeFileAtomic(fsInitMarker, nil); mErr != nil {
				return "", Superblock{}, "", nil, !closeCrypt(), status.Errorf(codes.Internal, "persist encrypted fs init marker: %v", mErr)
			}
		}
	} else if sbErr == nil && !readOnly {
		// Retroactively protect pre-existing encrypted volumes once their
		// superblock has been verified readable.
		if _, statErr := os.Lstat(fsInitMarker); errors.Is(statErr, os.ErrNotExist) {
			if mErr := writeFileAtomic(fsInitMarker, nil); mErr != nil {
				n.Log.V(1).Info("Could not write encrypted fs init marker", "volumeID", v.VolumeID, "err", mErr.Error())
			}
		}
	}
	if sbErr != nil {
		return "", Superblock{}, "", nil, !closeCrypt(), imageError(spec.id, sbErr)
	}
	userFlags := spec.mountFlags
	if sb.FSType != "" && sb.FSType != effFS {
		effFS = sb.FSType
		userFlags, err = ValidateMountFlags(string(effFS), userFlags)
		if err != nil {
			return "", Superblock{}, "", nil, !closeCrypt(), status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if !readOnly && effFS == FSTypeExt4 && sb.Errors {
		if err := n.runNodeFsck(ctx, spec.id, mapperDev); err != nil {
			return "", Superblock{}, "", nil, !closeCrypt(), err
		}
	}
	return mapperDev, sb, effFS, userFlags, false, nil
}

// finishPublish bind-mounts the private mount to the first target and saves
// the node state, undoing both mounts on failure.
func (n *NodeServer) finishPublish(id VolumeID, v *nodeVolume, target string, opts targetOpts) (bool, error) {
	readOnly := opts.ReadOnly
	cleanupMount := func() bool {
		if err := n.Host.Unmount(v.Mount); err != nil {
			return true
		}
		_ = os.Remove(v.Mount)
		return false
	}
	if err := n.Host.BindMount(v.Mount, target, readOnly); err != nil {
		return cleanupMount(), status.Error(codes.Internal, err.Error())
	}
	v.TearingDown = false
	v.Targets = []string{target}
	v.TargetOpts = map[string]targetOpts{target: opts}
	if err := n.save(id, v); err != nil {
		tErr := n.Host.Unmount(target)
		mIncomplete := cleanupMount()
		return tErr != nil || mIncomplete, saveStateError(err)
	}
	n.put(id, v)
	return false, nil
}

func (n *NodeServer) publishBlock(ctx context.Context, spec publishSpec) (*nodeVolume, error) {
	backend, err := n.resolveEffectiveBackend(spec.img, spec.params.IOBackend)
	if err != nil {
		return nil, err
	}
	var pass []byte
	if spec.params.Encrypted {
		pass, err = extractPassphrase(spec.secrets)
		if err != nil {
			return nil, err
		}
		defer clear(pass)
	}
	f, err := n.openLockedForBackend(spec.id, spec.img, spec.readOnly, backend, &spec.params)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if !spec.ephemeral {
		if err := n.checkLease(spec.id, spec.lp); err != nil {
			return nil, err
		}
	}

	now := n.now()
	v := &nodeVolume{
		VolumeID:      spec.rawID,
		Mode:          ModeBlock,
		Backend:       backend,
		WriteCoalesce: spec.params.WriteCoalesce,
		Image:         spec.img,
		Lease:         spec.lp,
		ReadOnly:      spec.readOnly,
		Ephemeral:     spec.ephemeral,
		EphemeralDir:  spec.ephDir,
		PodUID:        spec.podUID,
		TargetPodUIDs: initTargetPodUIDs(spec.target, spec.podUID),
		TrimOnUnmount: spec.trimOn,
		TrimMinLength: spec.trimMinLen,
		TrimInterval:  spec.trimInt,
		QoS:           spec.qos,
		acquired:      now,
		lastAttrsRaw:  spec.rawAttrs,
	}
	keepLease := false
	if !spec.readOnly {
		if err := writeLease(spec.lp, n.lease(v, now)); err != nil {
			return nil, status.Errorf(codes.Internal, "write lease: %v", err)
		}
		defer func() {
			if !keepLease {
				_ = removeLease(spec.lp, n.NodeID)
			}
		}()
	}

	_, closeAfterAttach, err := n.attachBlockBackend(spec.id, v, f, spec.readOnly, true, spec.params)
	if err != nil {
		return nil, err
	}
	closeAfterAttach()

	log := n.Log.WithValues("volumeID", spec.rawID)
	cleanupAttach := func() {
		var closeErr, relErr error
		if v.CryptName != "" {
			closeErr = n.crypt().Close(context.WithoutCancel(ctx), v.CryptName)
			if closeErr == nil {
				v.CryptName = ""
			}
		}
		if closeErr == nil {
			_, relErr = n.releaseLoops(v, log)
		}
		if closeErr != nil || relErr != nil {
			keepLease = true
			n.retainFailedRollback(spec.id, v)
		} else {
			n.clearPrePublishState(spec.id)
		}
	}

	if spec.params.Encrypted {
		v.CryptName = n.crypt().MapperName(spec.id)
	}
	if err := n.persistPrePublish(spec.id, v); err != nil {
		v.CryptName = ""
		_, _ = n.releaseLoops(v, log)
		return nil, saveStateError(err)
	}

	exposeDev := v.Device
	if spec.params.Encrypted {
		mapperName, mapperDev, _, lErr := openLUKSDevice(ctx, n.crypt(), spec.id, spec.img, v.Device, pass, spec.readOnly)
		if lErr != nil {
			v.CryptName = ""
			cleanupAttach()
			return nil, lErr
		}
		v.CryptName = mapperName
		exposeDev = mapperDev
	}

	if err := n.applyPublishQoS(v); err != nil {
		cleanupAttach()
		return nil, err
	}
	if err := n.Host.BindMountFile(exposeDev, spec.target, spec.readOnly); err != nil {
		if !v.QoS.IsZero() {
			n.clearQoSForPod(v, v.PodUID)
		}
		cleanupAttach()
		return nil, status.Error(codes.Internal, err.Error())
	}
	v.TearingDown = false
	v.Targets = []string{spec.target}
	v.TargetOpts = map[string]targetOpts{spec.target: spec.opts}
	if err := n.save(spec.id, v); err != nil {
		if uErr := n.Host.Unmount(spec.target); uErr != nil {
			keepLease = true
			v.mu.Lock()
			v.TearingDown = true
			v.mu.Unlock()
			n.put(spec.id, v)
			return nil, saveStateError(err)
		}
		if !v.QoS.IsZero() {
			n.clearQoSForPod(v, v.PodUID)
		}
		cleanupAttach()
		return nil, saveStateError(err)
	}
	n.put(spec.id, v)
	if !spec.readOnly {
		keepLease = true
		n.startHeartbeat(v)
	}
	return v, nil
}

func initTargetPodUIDs(target, podUID string) map[string]string {
	if target == "" || podUID == "" {
		return nil
	}
	return map[string]string{target: podUID}
}

// ensureRawStageDir prepares a private empty directory containing only an empty
// disk.img placeholder file so readOnlyMode=raw never exposes sibling pool
// metadata (disk.img.lease, volume.json, attrs.json, CephFS .snap/*).
func ensureRawStageDir(stageDir string) error {
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return fmt.Errorf("create raw stage dir %s: %w", stageDir, err)
	}
	_ = os.Chmod(stageDir, 0o755)
	placeholder := filepath.Join(stageDir, ImageName)
	if st, err := os.Lstat(placeholder); err == nil {
		if !st.Mode().IsRegular() {
			return fmt.Errorf("raw placeholder %s is not a regular file", placeholder)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat raw placeholder %s: %w", placeholder, err)
	}
	f, err := os.OpenFile(placeholder, os.O_CREATE|os.O_EXCL|os.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o444)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		return fmt.Errorf("create raw placeholder %s: %w", placeholder, err)
	}
	return f.Close()
}

func (n *NodeServer) bindRawTarget(v *nodeVolume, target string) error {
	v.mu.Lock()
	stageDir := v.Mount
	if stageDir == "" {
		id, err := recoveredVolumeID(v)
		if err != nil {
			v.mu.Unlock()
			return err
		}
		stageDir = n.mountDir(id)
		v.Mount = stageDir
	}
	v.mu.Unlock()
	if err := ensureRawStageDir(stageDir); err != nil {
		return err
	}
	if err := n.Host.BindMount(stageDir, target, true); err != nil {
		return err
	}
	if err := n.Host.BindMountFile(v.Image, filepath.Join(target, ImageName), true); err != nil {
		_ = n.Host.Unmount(target)
		return err
	}
	return nil
}

func parseMountGroupGID(mountGroup string) (int, bool, error) {
	if mountGroup == "" {
		return 0, false, nil
	}
	gid, err := strconv.Atoi(mountGroup)
	if err != nil || gid < 0 {
		return 0, false, fmt.Errorf("invalid volume_mount_group %q", mountGroup)
	}
	return gid, true, nil
}

func applyRawMountGroupNoFollow(imgPath string, gid int) error {
	f, err := openNoFollowRegular(imgPath, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if err := unix.Fchown(int(f.Fd()), 0, gid); err != nil {
		return fmt.Errorf("chown %s to 0:%d: %w", imgPath, gid, err)
	}
	// Preserve world-read on 0644 raw volumes so concurrent raw readers without
	// matching GIDs remain able to read disk.img, while granting group-read on 0600.
	mode := (st.Mode().Perm() & 0o644) | 0o640
	if err := unix.Fchmod(int(f.Fd()), uint32(mode)); err != nil {
		return fmt.Errorf("chmod %s to %04o: %w", imgPath, mode, err)
	}
	return nil
}

func (n *NodeServer) publishRaw(spec publishSpec) (*nodeVolume, error) {
	gid, hasGID, err := parseMountGroupGID(spec.mountGroup)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	v := &nodeVolume{
		VolumeID:      spec.rawID,
		Mode:          ModeRaw,
		Image:         spec.img,
		Lease:         spec.lp,
		Mount:         n.mountDir(spec.id),
		ReadOnly:      true,
		Ephemeral:     spec.ephemeral,
		EphemeralDir:  spec.ephDir,
		PodUID:        spec.podUID,
		TargetPodUIDs: initTargetPodUIDs(spec.target, spec.podUID),
		QoS:           spec.qos,
		lastAttrsRaw:  spec.rawAttrs,
	}
	if err := n.holdRawLock(v, false); err != nil {
		return nil, err
	}
	release := func() {
		_ = os.RemoveAll(v.Mount)
		if _, relErr := n.releaseLoops(v, n.Log.WithValues("volumeID", spec.rawID)); relErr != nil {
			n.retainFailedRollback(spec.id, v)
			return
		}
		n.clearPrePublishState(spec.id)
	}
	if err := n.persistPrePublish(spec.id, v); err != nil {
		_, _ = n.releaseLoops(v, n.Log.WithValues("volumeID", spec.rawID))
		return nil, saveStateError(err)
	}
	if hasGID {
		if err := applyRawMountGroupNoFollow(spec.img, gid); err != nil {
			release()
			return nil, imageError(spec.id, err)
		}
	}
	if err := n.bindRawTarget(v, spec.target); err != nil {
		release()
		return nil, status.Error(codes.Internal, err.Error())
	}
	v.TearingDown = false
	v.Targets = []string{spec.target}
	v.TargetOpts = map[string]targetOpts{spec.target: spec.opts}
	if err := n.save(spec.id, v); err != nil {
		_ = n.Host.Unmount(filepath.Join(spec.target, ImageName))
		_ = n.Host.Unmount(spec.target)
		release()
		return nil, saveStateError(err)
	}
	n.put(spec.id, v)
	return v, nil
}

// holdRawLock takes the shared lock of a raw publish and hands it to a
// read-only loop device that stays bound (no autoclear) and is never
// mounted, so the lock outlives this process until teardown detaches the
// device. During recovery, an existing shared-locked loop device is reused.
func (n *NodeServer) holdRawLock(v *nodeVolume, reuseExisting bool) error {
	if reuseExisting {
		if held, excl, pErr := probeLock(v.Image); pErr == nil && held && !excl {
			if v.Device != "" {
				if matched, err := n.Host.LoopMatches(v.Device, v.Image); err == nil && matched {
					return nil
				}
			}
			if loops, err := n.Host.FindLoops(v.Image); err == nil && len(loops) > 0 {
				v.Device = loops[0].Path
				return nil
			}
		}
	}
	id, err := recoveredVolumeID(v)
	if err != nil {
		return err
	}
	// The device never does I/O, so it never needs O_DIRECT (which also keeps
	// it safe on GPFS).
	params := VolumeParams{DirectIO: loopdev.DirectIOOff}
	f, err := n.openLocked(id, v.Image, true, &params)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if !v.Ephemeral {
		if err := n.checkLease(id, v.Lease); err != nil {
			return err
		}
	}
	dev, h, err := n.Host.Attach(f, loopdev.Options{ReadOnly: true, DirectIO: loopdev.DirectIOOff, KeepBound: true})
	if err != nil {
		return imageError(id, err)
	}
	_ = h.Close()
	v.Device = dev.Path
	return nil
}

// growFilesystem runs resize2fs or xfs_growfs when the backing device is larger
// than the filesystem: after an offline ControllerExpandVolume, or for a volume
// restored from a smaller snapshot.
func (n *NodeServer) growFilesystem(ctx context.Context, v *nodeVolume, sb Superblock) error {
	st, err := os.Lstat(v.Image)
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s: %w", v.Image, ErrSymlink)
	}
	targetSize := st.Size()
	fsDev := v.Device
	if v.CryptName != "" {
		fsDev = n.crypt().DevicePath(v.CryptName)
		devSize, szErr := n.deviceSize(fsDev)
		if szErr != nil {
			if errors.Is(szErr, os.ErrNotExist) {
				return nil
			}
			return szErr
		}
		targetSize = devSize
	} else if !isManagedBlockDevicePath(fsDev) {
		return fmt.Errorf("invalid backing block device %q", fsDev)
	}
	if targetSize <= sb.Size() {
		return nil
	}
	n.Log.Info("Growing filesystem to image size", "volumeID", v.VolumeID, "fsType", v.FSType, "from", sb.Size(), "to", targetSize)
	if v.FSType == FSTypeXFS {
		_, err = n.runner().Run(ctx, cmdXFSGrowfs, cryptArgEnd, v.Mount)
		return err
	}
	_, err = n.runner().Run(ctx, cmdResize2fs, cryptArgEnd, fsDev)
	return err
}

// fsck repairs an image whose superblock records errors. Exit codes below 4
// mean the filesystem is consistent now.
func (n *NodeServer) fsck(ctx context.Context, img string) error {
	n.Log.Info("Running e2fsck -p on an image with recorded errors", "image", img)
	_, err := n.runner().Run(ctx, cmdE2fsck, "-p", cryptArgEnd, img)
	if code := exitCode(err); code > 0 && code < 4 {
		return nil
	}
	return err
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		return ee.ExitCode()
	}
	return -1
}

func (n *NodeServer) lease(v *nodeVolume, now time.Time) *Lease {
	return &Lease{
		Node:      n.NodeID,
		BootID:    n.bootID,
		VolumeID:  v.VolumeID,
		Device:    v.Device,
		Acquired:  v.acquired,
		Heartbeat: now,
	}
}

func (n *NodeServer) startHeartbeat(v *nodeVolume) {
	baseCtx := n.stopCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(baseCtx)
	hb := &heartbeat{cancel: cancel, done: make(chan struct{}), kick: make(chan struct{}, 1)}
	startNow := n.now()
	hb.renewed.Store(startNow.UnixNano())
	hb.renewedMono.Store(n.monoNow())
	v.heartbeat.Store(hb)
	go n.runHeartbeat(ctx, v, hb, startNow)
	n.kickAgent()
}

// switchTicker is a ticker that can be switched off; its channel is nil
// while off, so a select ignores it.
type switchTicker struct {
	t        *time.Ticker
	C        <-chan time.Time
	interval time.Duration
}

// set switches the ticker on or off; switching on an already running ticker
// keeps its phase.
func (s *switchTicker) set(on bool) {
	switch {
	case on && s.C == nil:
		if s.t == nil {
			s.t = time.NewTicker(s.interval)
		} else {
			s.t.Reset(s.interval)
		}
		s.C = s.t.C
	case !on && s.C != nil:
		s.t.Stop()
		s.C = nil
	}
}

// reset restarts the ticker with a new interval (0 switches it off).
func (s *switchTicker) reset(interval time.Duration) {
	s.set(false)
	s.interval = interval
	s.set(interval > 0)
}

func (s *switchTicker) stop() {
	if s.t != nil {
		s.t.Stop()
	}
}

// volumeFreezeWatcher returns the freeze watcher of a read-write volume: the
// node inbox request for pooled volumes, plus the v0.x freeze.req during the
// legacy window.
func (n *NodeServer) volumeFreezeWatcher(v *nodeVolume) *freezeWatcher {
	if v.Ephemeral {
		return &freezeWatcher{disabled: true}
	}
	volDir := filepath.Dir(v.Image)
	fw := &freezeWatcher{
		reqPath:     freezeReqPath(volDir),
		ackPath:     freezeAckPath(volDir),
		legacyUntil: n.legacyFreezeUntil,
	}
	if !validNodeName(n.NodeID) {
		// Node inbox is disabled for non-DNS node IDs, so controllers always
		// deliver freeze requests via per-volume freeze.req.
		fw.legacyUntil = time.Time{}
		return fw
	}
	if root := n.poolRootOf(v.Image); root != "" {
		if id, err := recoveredVolumeID(v); err == nil {
			fw.inboxPath = inboxFreezePath(root, n.NodeID, id.Name)
		}
	}
	if fw.inboxPath != "" && n.LegacyFreezeWindow < 0 {
		fw.reqPath = ""
	}
	return fw
}

func (n *NodeServer) heartbeatTickInterval(leaseInterval, trimInterval, attrsResync time.Duration) time.Duration {
	if validNodeName(n.NodeID) && trimInterval == 0 {
		// Node-level agent handles lease renewals; avoid waking every volume
		// every leaseInterval when periodic trim is off.
		return attrsResync
	}
	return leaseInterval
}

// runHeartbeat is the per-volume goroutine. It does no shared-filesystem I/O
// while idle: the node agent renews the node lease and wakes it (hb.kick) for
// inbox requests. It polls the volume's own freeze request only while a
// freeze is active (or during the legacy window), runs periodic trim, and
// re-reads attrs.json on notice or on a slow resync.
func (n *NodeServer) runHeartbeat(ctx context.Context, v *nodeVolume, hb *heartbeat, startNow time.Time) {
	var trimWg sync.WaitGroup
	var trimActive atomic.Bool
	defer func() {
		// Wait for in-flight periodic FITRIM during volume teardown (unpublish)
		// so unmount never races with FITRIM, but do NOT block process shutdown
		// (node.Close) on an uncancellable FITRIM ioctl—otherwise kubelet
		// SIGKILL can fire before CloseNBD flushes dirty NBD coalescer stripes.
		if !n.stopping.Load() {
			trimWg.Wait()
		}
		close(hb.done)
	}()

	leaseInterval := max(n.LeaseInterval, 0)
	if leaseInterval == 0 {
		leaseInterval = DefaultLeaseInterval
	}
	freezeInterval := max(n.FreezePollInterval, 0)
	if freezeInterval == 0 {
		freezeInterval = DefaultFreezePollInterval
	}

	v.mu.Lock()
	trimInterval := v.TrimInterval
	v.mu.Unlock()
	attrsResync := attrsResyncFactor * leaseInterval
	tickInterval := n.heartbeatTickInterval(leaseInterval, trimInterval, attrsResync)
	t := time.NewTicker(tickInterval)
	defer t.Stop()

	isFS := v.Mode == ModeReadWrite
	freezeT := switchTicker{interval: freezeInterval}
	defer freezeT.stop()
	var fw *freezeWatcher
	syncFreeze := func() {}
	if isFS {
		fw = n.volumeFreezeWatcher(v)
		defer n.thawActive(v, fw)
		syncFreeze = func() { freezeT.set(fw.isFrozen() || fw.legacyActive(time.Now())) }
		syncFreeze()
	}

	trimT := switchTicker{}
	defer trimT.stop()
	if isFS {
		trimT.reset(trimInterval)
	}
	lastTrimWall := time.Now()
	lastTrimVirt := startNow
	lastAttrsSync := time.Now()
	applyAttrs := func() {
		lastAttrsSync = time.Now()
		if v.Ephemeral {
			return
		}
		if newInt, changed := n.reloadVolumeAttrs(v); changed && newInt != trimInterval {
			trimInterval = newInt
			if isFS {
				trimT.reset(trimInterval)
			}
			if wantTick := n.heartbeatTickInterval(leaseInterval, trimInterval, attrsResync); wantTick != tickInterval {
				tickInterval = wantTick
				t.Reset(tickInterval)
			}
		}
	}
	trimDue := func(now time.Time) bool {
		return isFS && trimInterval > 0 && !fw.isFrozen() &&
			(time.Since(lastTrimWall) >= trimInterval || now.Sub(lastTrimVirt) >= trimInterval)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-hb.kick:
			if v.attrsDirty.Swap(false) {
				applyAttrs()
			}
			if isFS {
				n.pollFreeze(v, fw)
				syncFreeze()
			}
		case <-freezeT.C:
			n.pollFreeze(v, fw)
			syncFreeze()
		case <-trimT.C:
			if n.tryScheduledTrim(v, fw, &lastTrimWall, &lastTrimVirt, &trimActive, &trimWg) {
				continue
			}
		case <-t.C:
			n.renewPerVolumeLeaseIfNeeded(v, hb)
			if v.attrsDirty.Swap(false) || time.Since(lastAttrsSync) >= attrsResync {
				applyAttrs()
			}
			if now := n.now(); trimDue(now) && n.launchPeriodicTrim(v, &trimActive, &trimWg) {
				lastTrimWall = time.Now()
				lastTrimVirt = now
			}
		}
	}
}

func (n *NodeServer) tryScheduledTrim(
	v *nodeVolume,
	fw *freezeWatcher,
	lastTrimWall, lastTrimVirt *time.Time,
	trimActive *atomic.Bool,
	trimWg *sync.WaitGroup,
) bool {
	v.mu.Lock()
	cur := v.TrimInterval
	v.mu.Unlock()
	if cur <= 0 || time.Since(*lastTrimWall) < cur || fw.isFrozen() {
		return false
	}
	if !n.launchPeriodicTrim(v, trimActive, trimWg) {
		return false
	}
	*lastTrimWall = time.Now()
	*lastTrimVirt = n.now()
	return true
}

func (n *NodeServer) renewPerVolumeLeaseIfNeeded(v *nodeVolume, hb *heartbeat) {
	if validNodeName(n.NodeID) || v.Lease == "" {
		return
	}
	now := n.now()
	if err := writeLease(v.Lease, n.lease(v, now)); err != nil {
		n.Metrics.IncLeaseRenewalFailure()
		n.Log.Error(err, "Failed to renew per-volume lease", "volumeID", v.VolumeID)
		return
	}
	hb.renewed.Store(now.UnixNano())
	hb.renewedMono.Store(n.monoNow())
}

func (n *NodeServer) launchPeriodicTrim(v *nodeVolume, trimActive *atomic.Bool, trimWg *sync.WaitGroup) bool {
	if !trimActive.CompareAndSwap(false, true) {
		return false
	}
	if n.trimSem != nil {
		select {
		case n.trimSem <- struct{}{}:
		default:
			trimActive.Store(false)
			return false
		}
	}
	v.mu.Lock()
	minLen := v.TrimMinLength
	v.mu.Unlock()
	trimWg.Go(func() {
		defer func() {
			if n.trimSem != nil {
				<-n.trimSem
			}
			trimActive.Store(false)
		}()
		start := time.Now()
		reclaimed, err := n.Host.Trim(v.Mount, minLen)
		res := metricResultOK
		if err != nil {
			res = metricResultError
			n.Log.V(1).Info("Periodic trim failed", "volumeID", v.VolumeID, "err", err.Error())
		} else {
			n.Log.V(1).Info("Periodic trim completed", "volumeID", v.VolumeID, "bytes", reclaimed)
		}
		n.Metrics.ObserveTrim(metricTrimPeriodic, res, reclaimed, time.Since(start))
	})
	return true
}

func applyVolumeAttrs(a *VolumeAttrs, trimOn *bool, trimMinLen *uint64, trimInt *time.Duration, qos *QoSLimits) {
	if a == nil {
		return
	}
	if a.TrimOnUnmount != nil {
		*trimOn = *a.TrimOnUnmount
	}
	if a.TrimMinLength != nil {
		*trimMinLen = *a.TrimMinLength
	}
	if a.TrimInterval != nil {
		if d, err := parseTrimInterval(*a.TrimInterval); err == nil {
			*trimInt = d
		}
	}
	if a.ReadIOPSLimit != nil {
		qos.ReadIOPS = *a.ReadIOPSLimit
	}
	if a.WriteIOPSLimit != nil {
		qos.WriteIOPS = *a.WriteIOPSLimit
	}
	if a.ReadBPSLimit != nil {
		qos.ReadBPS = *a.ReadBPSLimit
	}
	if a.WriteBPSLimit != nil {
		qos.WriteBPS = *a.WriteBPSLimit
	}
}

func (n *NodeServer) reloadVolumeAttrs(v *nodeVolume) (time.Duration, bool) {
	attrsPath := filepath.Join(filepath.Dir(v.Image), AttrsFileName)
	attrs, raw, err := readVolumeAttrsRaw(attrsPath)
	if err != nil {
		n.Log.Error(err, "Failed to read attrs.json", "volumeID", v.VolumeID, "path", attrsPath)
		return 0, false
	}
	v.mu.Lock()
	if bytes.Equal(raw, v.lastAttrsRaw) {
		cur := v.TrimInterval
		v.mu.Unlock()
		return cur, false
	}
	v.lastAttrsRaw = raw
	if attrs == nil {
		cur := v.TrimInterval
		v.mu.Unlock()
		return cur, false
	}
	prevQoS := v.QoS
	applyVolumeAttrs(attrs, &v.TrimOnUnmount, &v.TrimMinLength, &v.TrimInterval, &v.QoS)
	newQoS := v.QoS
	newTrimInt := v.TrimInterval
	podUIDs := v.allPodUIDs()
	devs := n.qosDevices(v)
	v.mu.Unlock()

	if id, pErr := recoveredVolumeID(v); pErr == nil {
		if sErr := n.saveIfNotTearingDown(id, v); sErr != nil {
			n.Log.Error(sErr, "Failed to persist node state after attrs.json update", "volumeID", v.VolumeID)
		}
	}
	if len(podUIDs) > 0 && len(devs) > 0 && !prevQoS.Equal(newQoS) {
		v.qosMu.Lock()
		v.mu.Lock()
		curQoS := v.QoS
		curPodUIDs := v.allPodUIDs()
		curDevs := n.qosDevices(v)
		v.mu.Unlock()
		for _, podUID := range curPodUIDs {
			for _, dev := range curDevs {
				var qosErr error
				if curQoS.IsZero() {
					qosErr = n.qos().Clear(podUID, dev)
				} else {
					qosErr = n.qos().Apply(podUID, dev, curQoS)
				}
				if qosErr != nil {
					if errors.Is(qosErr, ErrQoSUnsupported) {
						n.Log.Info("Host does not support cgroup v2 io QoS; skipping attrs reload update", "volumeID", v.VolumeID, "reason", qosErr.Error())
					} else {
						n.Log.Error(qosErr, "Failed to update QoS from attrs.json", "volumeID", v.VolumeID, logKeyPod, podUID, logKeyDevice, dev)
					}
				}
			}
		}
		v.qosMu.Unlock()
	}
	return newTrimInt, true
}

func (n *NodeServer) resolveNodeVolume(rawID string) (id VolumeID, v *nodeVolume, parsed bool, err error) {
	if rawID == "" || strings.ContainsRune(rawID, 0) {
		return VolumeID{}, nil, false, fmt.Errorf("volume_id is required")
	}
	if pid, parseErr := ParseVolumeID(rawID); parseErr == nil {
		if pv := n.get(pid); pv != nil {
			return pid, pv, true, nil
		}
		ephID := VolumeID{Name: sanitizeEphemeralName(rawID)}
		if ev := n.get(ephID); ev != nil && ev.VolumeID == rawID {
			return ephID, ev, false, nil
		}
		return pid, nil, true, nil
	}
	ephID := VolumeID{Name: sanitizeEphemeralName(rawID)}
	if ev := n.get(ephID); ev != nil && ev.VolumeID == rawID {
		return ephID, ev, false, nil
	}
	return ephID, nil, false, nil
}

func (n *NodeServer) republishExistingVolume(
	ctx context.Context,
	id VolumeID,
	v *nodeVolume,
	rawID, target string,
	mode string,
	readOnly, isBlock bool,
	effFS FSType,
	explicitFS, encrypted bool,
	secrets map[string]string,
	opts targetOpts,
	mountGroup, podUID string,
) error {
	if err := n.checkRepublish(ctx, v, rawID, target, mode, readOnly, isBlock, effFS, explicitFS, encrypted, secrets, opts); err != nil {
		return err
	}
	if v.Mode == ModeRaw && mountGroup != "" {
		gid, hasGID, gErr := parseMountGroupGID(mountGroup)
		if gErr != nil {
			return status.Error(codes.InvalidArgument, gErr.Error())
		}
		if hasGID {
			if err := applyRawMountGroupNoFollow(v.Image, gid); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
		}
	}
	createdTarget, err := ensurePublishTarget(target, isBlock)
	if err != nil {
		return status.Errorf(codes.Internal, "create target: %v", err)
	}
	if err := n.addTarget(id, v, target, podUID, opts); err != nil {
		if createdTarget {
			_ = os.Remove(target)
		}
		return err
	}
	return nil
}

func validateUnpublishTarget(preVol *nodeVolume, rawTarget string) (string, error) {
	if preVol == nil {
		return validateAnyTargetPath(rawTarget)
	}
	if preVol.Mode == ModeBlock {
		return validateBlockTargetPath(rawTarget)
	}
	return validateTargetPath(rawTarget)
}

func detachTargetFromVolume(v *nodeVolume, target string) (remaining int, clearPod string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.Targets = slices.DeleteFunc(v.Targets, func(t string) bool { return t == target })
	delete(v.TargetOpts, target)
	removedPod := v.TargetPodUIDs[target]
	delete(v.TargetPodUIDs, target)
	stillUsedByPod := false
	if removedPod != "" {
		for _, uid := range v.TargetPodUIDs {
			if uid == removedPod {
				stillUsedByPod = true
				break
			}
		}
	}
	remaining = len(v.Targets)
	if remaining > 0 && removedPod != "" && !stillUsedByPod {
		if v.PodUID == removedPod {
			v.PodUID = v.primaryPodUIDLocked()
		}
		if !v.QoS.IsZero() {
			clearPod = removedPod
		}
	}
	if remaining == 0 {
		v.TearingDown = true
	}
	return remaining, clearPod
}

// NodeUnpublishVolume unmounts a target; the last target of a volume also
// releases it (see teardown).
func (n *NodeServer) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	rawID := req.GetVolumeId()
	id, preVol, parsed, err := n.resolveNodeVolume(rawID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if preVol == nil && !parsed && (strings.ContainsAny(rawID, "/\\") || strings.Contains(rawID, "..")) {
		return nil, invalidVolumeIDError(rawID)
	}
	if _, err := validateAnyTargetPath(req.GetTargetPath()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)

	curVol := n.get(id)
	target, err := validateUnpublishTarget(curVol, req.GetTargetPath())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	rawFileTarget := filepath.Join(target, ImageName)
	if (curVol != nil && curVol.Mode == ModeRaw) || (preVol != nil && preVol.Mode == ModeRaw) {
		_ = n.Host.Unmount(rawFileTarget)
	} else if ms, mErr := n.Host.MountState(rawFileTarget); mErr == nil && ms.Mounted {
		_ = n.Host.Unmount(rawFileTarget)
	}
	if err := n.Host.Unmount(target); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	removeTargetErr := os.Remove(target)
	if errors.Is(removeTargetErr, os.ErrNotExist) {
		removeTargetErr = nil
	}
	v := curVol
	if v == nil {
		if removeTargetErr != nil {
			return nil, status.Errorf(codes.Internal, "remove target: %v", removeTargetErr)
		}
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}
	remaining, clearPod := detachTargetFromVolume(v, target)
	if clearPod != "" {
		n.clearQoSForPod(v, clearPod)
	}
	// Persist the removed target (and the tearing-down mark) before any
	// teardown step, so a crash or a failed teardown never leaves state that
	// still lists a target that is gone.
	if err := n.save(id, v); err != nil {
		return nil, saveStateError(err)
	}
	if remaining > 0 {
		if removeTargetErr != nil {
			return nil, status.Errorf(codes.Internal, "remove target: %v", removeTargetErr)
		}
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}
	if err := n.teardown(id, v); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if removeTargetErr != nil {
		return nil, status.Errorf(codes.Internal, "remove target: %v", removeTargetErr)
	}
	n.Log.Info("Unpublished volume", "volumeID", rawID, "mode", v.Mode)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// teardown releases a volume without targets: a read-write volume is
// thawed, trimmed and unmounted and its lease dropped; a read-only mount is
// unmounted; any LUKS mapping and pod QoS rules are closed/cleared; and every
// loop device still bound to the image is detached, which drops the lock.
func (n *NodeServer) teardown(id VolumeID, v *nodeVolume) error {
	log := n.Log.WithValues("volumeID", v.VolumeID)
	rw := v.Mode == ModeReadWrite || (v.Mode == ModeBlock && !v.ReadOnly)
	canRestartHB := func() bool {
		v.mu.Lock()
		nbdFailed := v.nbdReconnectFailed
		v.mu.Unlock()
		return rw && !nbdFailed && !v.selfFenced.Load() && !v.fenceInFlight.Load()
	}
	if rw {
		v.heartbeat.Load().stop()
	}
	// Unmount any residual targets left over from an interrupted publish or
	// failed recoverDroppedFS before unmounting v.Mount / closing dm-crypt.
	v.mu.Lock()
	residualTargets := slices.Clone(v.Targets)
	v.mu.Unlock()
	for _, t := range residualTargets {
		if v.Mode == ModeRaw {
			_ = n.Host.Unmount(filepath.Join(t, ImageName))
		}
		if err := n.Host.Unmount(t); err != nil {
			if canRestartHB() {
				n.startHeartbeat(v)
			}
			return fmt.Errorf("unmount residual target %s: %w", t, err)
		}
		v.mu.Lock()
		v.Targets = slices.DeleteFunc(v.Targets, func(cur string) bool { return cur == t })
		delete(v.TargetOpts, t)
		delete(v.TargetPodUIDs, t)
		v.mu.Unlock()
	}
	if v.Mode != ModeRaw && v.Mode != ModeBlock {
		if err := n.teardownFilesystem(v, rw, log); err != nil {
			if canRestartHB() {
				n.startHeartbeat(v)
			}
			return err
		}
	}
	if v.Mode == ModeRaw && v.Mount != "" {
		_ = os.RemoveAll(v.Mount)
	}
	v.mu.Lock()
	qos := v.QoS
	podUIDs := v.allPodUIDs()
	v.mu.Unlock()
	if !qos.IsZero() {
		// Clear before closing the mapper: io.max is keyed by dm and loop devices.
		for _, podUID := range podUIDs {
			n.clearQoSForPod(v, podUID)
		}
	}
	if v.CryptName != "" {
		if err := n.crypt().Close(context.Background(), v.CryptName); err != nil {
			log.Error(err, "Failed to close LUKS mapper device", "mapper", v.CryptName)
			if canRestartHB() {
				n.startHeartbeat(v)
			}
			return fmt.Errorf("close LUKS mapper %s: %w", v.CryptName, err)
		}
	}
	// Autoclear detached a mounted device at unmount; raw and block lock
	// holders use KeepBound and must be detached explicitly. Detach whatever is
	// still bound to this exact image (matched by inode/backendID, so a device
	// number reused by another volume is never touched).
	if _, err := n.releaseLoops(v, log); err != nil {
		if canRestartHB() {
			n.startHeartbeat(v)
		}
		return err
	}
	if rw {
		// The loop device drops its reference to the image asynchronously:
		// the last fput of a file held by a kernel worker is deferred. Wait
		// for the write lock to go, so that a successful unpublish means
		// another node or DeleteVolume can take the volume right away.
		if !waitWriteLockReleased(v.Image, lockReleaseTimeout) {
			log.Info("Write lock still held after detach; other users retry until the kernel releases it",
				"timeout", lockReleaseTimeout.String())
		}
		if v.Lease != "" {
			if err := removeLease(v.Lease, n.NodeID); err != nil {
				log.Error(err, "Failed to remove lease")
			}
		}
	} else {
		// Read-only loop devices also drop their backing file asynchronously
		// via deferred kernel fput. Wait briefly so an immediate DeleteVolume
		// or RW publish does not trip on our own stale shared OFD lock, while
		// bounding the wait when another node legitimately holds a shared lock.
		waitReadLockReleased(v.Image, roLockReleaseTimeout)
	}
	n.cleanupEphemeralDir(v, log)
	n.forget(id)
	return nil
}

func (n *NodeServer) teardownFilesystem(v *nodeVolume, rw bool, log logr.Logger) error {
	stillMounted := true
	if ms, mErr := n.Host.MountState(v.Mount); mErr == nil && !ms.Mounted {
		stillMounted = false
	}
	if rw && stillMounted {
		// A freeze helper killed with SIGKILL leaves the filesystem frozen,
		// and unmounting a frozen filesystem blocks; thaw defensively.
		if err := n.Host.Thaw(v.Mount); err != nil {
			log.Error(err, "Thaw before unmount failed")
		}
		v.mu.Lock()
		trimOn := v.TrimOnUnmount
		trimMin := v.TrimMinLength
		nbdFailed := v.nbdReconnectFailed
		v.mu.Unlock()
		if trimOn && !nbdFailed && !v.selfFenced.Load() && !v.fenceInFlight.Load() {
			start := time.Now()
			trimmed, err := n.Host.Trim(v.Mount, trimMin)
			if err != nil {
				n.Metrics.ObserveTrim(metricTrimUnmount, metricResultError, 0, time.Since(start))
				log.Info("Trim before unmount failed; the image keeps its allocated blocks", "err", err.Error())
			} else {
				n.Metrics.ObserveTrim(metricTrimUnmount, metricResultOK, trimmed, time.Since(start))
				log.V(1).Info("Trimmed free blocks", "bytes", trimmed)
			}
		}
	}
	if err := n.Host.Unmount(v.Mount); err != nil {
		return err
	}
	_ = os.Remove(v.Mount)
	return nil
}

func isSafeEphemeralDir(ephDir, img string) bool {
	if !filepath.IsAbs(ephDir) || strings.ContainsRune(ephDir, 0) {
		return false
	}
	clean := filepath.Clean(ephDir)
	if clean != ephDir || clean == "/" {
		return false
	}
	for part := range strings.SplitSeq(clean, string(filepath.Separator)) {
		if part == ".." {
			return false
		}
	}
	// Legacy: <pool>/.ephemeral/<name>; sharded: <pool>/ephemeral/<h0>/<h1>/<name>.
	name := filepath.Base(clean)
	legacyOK := filepath.Base(filepath.Dir(clean)) == LegacyEphemeralDir
	h0, h1 := shardOf(name)
	shardOK := filepath.Base(filepath.Dir(clean)) == h1 &&
		filepath.Base(filepath.Dir(filepath.Dir(clean))) == h0 &&
		filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(clean)))) == ShardEphemeralDir
	if !legacyOK && !shardOK {
		return false
	}
	if img != "" && filepath.Dir(img) != clean {
		return false
	}
	if st, err := os.Lstat(clean); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return false
	}
	return true
}

func (n *NodeServer) cleanupEphemeralDir(v *nodeVolume, log logr.Logger) {
	if !v.Ephemeral || v.EphemeralDir == "" {
		return
	}
	if !isSafeEphemeralDir(v.EphemeralDir, v.Image) {
		log.Error(fmt.Errorf("unsafe ephemeral dir %q", v.EphemeralDir), "Refusing to remove ephemeral volume directory")
		return
	}
	if root := n.poolRootOf(v.EphemeralDir); root != "" {
		if err := ensurePoolPathSafe(root, v.EphemeralDir); err != nil {
			log.Error(err, "Refusing to remove unsafe ephemeral volume directory", "dir", v.EphemeralDir)
			return
		}
	}
	if err := os.RemoveAll(v.EphemeralDir); err != nil {
		log.Error(err, "Failed to remove ephemeral volume directory", "dir", v.EphemeralDir)
	}
}

// lockReleaseTimeout bounds how long unpublish waits for the kernel to close
// the image file of a detached loop device.
const (
	lockReleaseTimeout   = 10 * time.Second
	roLockReleaseTimeout = 500 * time.Millisecond
)

// waitReadLockReleased briefly polls until no OFD lock remains on image so a
// read-only unpublish lets an immediate DeleteVolume or writer proceed once the
// kernel finishes deferred fput of the detached loop device. When another node
// still holds a shared read lock, the wait is bounded by timeout.
func waitReadLockReleased(image string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for {
		held, _, err := probeLock(image)
		if err != nil || !held {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitWriteLockReleased polls until nobody holds a write lock on image. It
// reports false on timeout; errors (a missing image) count as released.
func waitWriteLockReleased(image string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		held, exclusive, err := probeLock(image)
		if err != nil || !held || !exclusive {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// releaseLoops detaches any loop or NBD device bound to v.Image, checking
// v.Device in O(1) before falling back to a full /sys/block scan. It reports
// whether a local device was detached and any detach error.
func (n *NodeServer) releaseLoops(v *nodeVolume, log logr.Logger) (bool, error) {
	if v.Backend == IOBackendNBD {
		if nh, ok := n.nbdHost(); ok && v.Device != "" {
			matched, _ := nh.NBDMatches(v.Device, v.Image)
			if err := nh.DetachNBDMatching(v.Device, v.Image, v.VolumeID); err != nil {
				log.Error(err, "NBD detach failed", logKeyDevice, v.Device)
				return false, err
			}
			return matched, nil
		}
		return false, nil
	}
	if v.Device != "" {
		matched, err := n.Host.LoopMatches(v.Device, v.Image)
		if err == nil {
			if matched {
				if err := n.Host.Detach(v.Device); err != nil {
					log.Error(err, "Detach failed", logKeyDevice, v.Device)
					return false, err
				}
				return true, nil
			} else if v.Mode != ModeRaw && v.Mode != ModeBlock {
				return false, nil
			}
		}
	}
	loops, err := n.Host.FindLoops(v.Image)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		log.Error(err, "Listing loop devices failed", "image", v.Image)
		return false, err
	}
	detached := false
	var firstErr error
	for _, d := range loops {
		if err := n.Host.Detach(d.Path); err != nil {
			log.Error(err, "Detach failed", "device", d.Path)
			if firstErr == nil {
				firstErr = err
			}
		} else {
			detached = true
		}
	}
	return detached, firstErr
}

func checkVolumeExpandable(v *nodeVolume, rawID string) error {
	if v.selfFenced.Load() || v.fenceInFlight.Load() {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s was self-fenced after lease renewal failure; restart the workload to recover", rawID)
	}
	v.mu.Lock()
	nbdFailed := v.nbdReconnectFailed
	v.mu.Unlock()
	if nbdFailed {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s NBD device failed to reconnect after restart; restart the workload to recover", rawID)
	}
	return nil
}

// NodeExpandVolume grows the loop device (plus dm-crypt mapping and mounted
// filesystem when applicable) after ControllerExpandVolume grew the image.
func (n *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	rawID := req.GetVolumeId()
	id, preVol, parsed, err := n.resolveNodeVolume(rawID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetVolumePath() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_path is required")
	}
	if preVol == nil && !parsed && (strings.ContainsAny(rawID, "/\\") || strings.Contains(rawID, "..")) {
		return nil, invalidVolumeIDError(rawID)
	}
	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)
	v := n.get(id)
	if v == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s is not published on this node", rawID)
	}
	if err := checkVolumeExpandable(v, rawID); err != nil {
		return nil, err
	}
	var volPath string
	if v.Mode == ModeBlock {
		volPath, err = validateBlockTargetPath(req.GetVolumePath())
	} else {
		volPath, err = validateTargetPath(req.GetVolumePath())
	}
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !v.hasTarget(volPath) {
		return nil, status.Errorf(codes.NotFound, "volume %s is not published at %s", rawID, volPath)
	}
	if vc := req.GetVolumeCapability(); vc != nil {
		if err := validateNodeCapability(vc, v.FSType); err != nil {
			return nil, err
		}
		if (vc.GetBlock() != nil) != (v.Mode == ModeBlock) {
			return nil, status.Errorf(codes.InvalidArgument, "volume_capability access type conflicts with published mode %s", v.Mode)
		}
	}
	// Open the backing file (rather than path Lstat alone) to trigger NFS
	// close-to-open attribute cache revalidation after ControllerExpandVolume.
	imgFile, err := openNoFollowRegular(v.Image, os.O_RDONLY)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	st, err := imgFile.Stat()
	_ = imgFile.Close()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if reqBytes := req.GetCapacityRange().GetRequiredBytes(); reqBytes > 0 && st.Size() < reqBytes {
		return nil, status.Errorf(codes.FailedPrecondition,
			"volume %s backing image size (%d bytes) has not reached required %d bytes", rawID, st.Size(), reqBytes)
	}
	if v.Mode == ModeRaw || v.Mode == ModeReadOnlyMount || (v.Mode == ModeBlock && v.ReadOnly) {
		return &csi.NodeExpandVolumeResponse{CapacityBytes: st.Size()}, nil
	}
	dev, err := n.expandBackingDevice(v, st.Size())
	if err != nil {
		return nil, err
	}
	fsDev := dev
	if v.CryptName != "" {
		if err := n.crypt().Resize(ctx, v.CryptName); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		fsDev = n.crypt().DevicePath(v.CryptName)
	}
	if v.Mode == ModeBlock {
		n.Log.Info("Expanded block volume", "volumeID", rawID, "bytes", st.Size())
		return &csi.NodeExpandVolumeResponse{CapacityBytes: st.Size()}, nil
	}
	if v.FSType == FSTypeXFS {
		if _, err := n.runner().Run(ctx, cmdXFSGrowfs, cryptArgEnd, v.Mount); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	} else if _, err := n.runner().Run(ctx, cmdResize2fs, cryptArgEnd, fsDev); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	n.Log.Info("Expanded volume", "volumeID", rawID, "bytes", st.Size())
	return &csi.NodeExpandVolumeResponse{CapacityBytes: st.Size()}, nil
}

func (n *NodeServer) expandBackingDevice(v *nodeVolume, newSize int64) (string, error) {
	dev, err := n.liveDevice(v)
	if err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if v.Backend == IOBackendNBD {
		if !nbddev.IsNBDDevicePath(dev) {
			return "", status.Errorf(codes.Internal, "invalid NBD device %q", dev)
		}
		nh, ok := n.nbdHost()
		if !ok {
			return "", status.Error(codes.Internal, "NBD backend is unavailable for resize")
		}
		if err := nh.ResizeNBD(dev, newSize); err != nil {
			return "", status.Error(codes.Internal, err.Error())
		}
		return dev, nil
	}
	if !loopdev.IsLoopDevicePath(dev) {
		return "", status.Errorf(codes.Internal, "invalid loop device %q", dev)
	}
	if err := n.Host.SetCapacity(dev); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	return dev, nil
}

// liveDevice returns the loop or NBD device currently backing the volume,
// checking v.Device in O(1) first before scanning /sys/block.
func (n *NodeServer) liveDevice(v *nodeVolume) (string, error) {
	if v.Backend == IOBackendNBD {
		if v.Device == "" {
			return "", fmt.Errorf("no NBD device is recorded for %s", v.Image)
		}
		nh, ok := n.nbdHost()
		if !ok {
			return "", fmt.Errorf("NBD backend is unavailable for %s", v.Image)
		}
		matched, err := nh.NBDMatches(v.Device, v.Image)
		if err != nil {
			return "", fmt.Errorf("verify NBD device %s for %s: %w", v.Device, v.Image, err)
		}
		if !matched {
			return "", fmt.Errorf("NBD device %s is not currently backing %s", v.Device, v.Image)
		}
		return v.Device, nil
	}
	if v.Device != "" {
		if matched, err := n.Host.LoopMatches(v.Device, v.Image); err == nil && matched {
			return v.Device, nil
		}
	}
	loops, err := n.Host.FindLoops(v.Image)
	if err != nil {
		return "", err
	}
	switch len(loops) {
	case 0:
		return "", fmt.Errorf("no loop device is bound to %s", v.Image)
	case 1:
		return loops[0].Path, nil
	}
	return "", fmt.Errorf("%d loop devices are bound to %s", len(loops), v.Image)
}

func leaseExpiredCondition(age, ttl time.Duration) *csi.VolumeCondition {
	return &csi.VolumeCondition{
		Abnormal: true,
		Message: fmt.Sprintf(
			"the lease has not been renewed for %s (TTL %s); the shared filesystem may be unreachable from this node",
			age.Round(time.Second), ttl,
		),
	}
}

// NodeGetVolumeStats reports usage and flags a filesystem that ext4
// remounted read-only after an I/O error or a lease that is not being
// renewed.
func (n *NodeServer) NodeGetVolumeStats(_ context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	rawID := req.GetVolumeId()
	_, v, parsed, err := n.resolveNodeVolume(rawID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetVolumePath() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_path is required")
	}
	if v == nil && !parsed && (strings.ContainsAny(rawID, "/\\") || strings.Contains(rawID, "..")) {
		return nil, invalidVolumeIDError(rawID)
	}
	var path string
	if v != nil && v.Mode == ModeBlock {
		path, err = validateBlockTargetPath(req.GetVolumePath())
	} else {
		path, err = validateTargetPath(req.GetVolumePath())
	}
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !hasStatsTarget(v, path) {
		return nil, status.Errorf(codes.NotFound, "volume %s is not published at %s", rawID, path)
	}
	ms, err := n.Host.MountState(path)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !ms.Mounted {
		return nil, status.Errorf(codes.NotFound, "%s is not mounted", path)
	}
	if v != nil && (v.Mode == ModeRaw || v.Mode == ModeBlock) {
		// A raw or block target has no filesystem mounted at path; report the
		// backing image usage instead, and check lease health for RW block.
		usage, err := imageUsage(v.Image)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		cond := n.volumeStatsCondition(v, path, ms, false)
		return &csi.NodeGetVolumeStatsResponse{Usage: []*csi.VolumeUsage{usage}, VolumeCondition: cond}, nil
	}
	u, err := n.Host.Statfs(path)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	cond := n.volumeStatsCondition(v, path, ms, true)
	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{Unit: csi.VolumeUsage_BYTES, Total: u.TotalBytes, Available: u.AvailableBytes, Used: u.UsedBytes},
			{Unit: csi.VolumeUsage_INODES, Total: u.TotalInodes, Available: u.FreeInodes, Used: u.UsedInodes},
		},
		VolumeCondition: cond,
	}, nil
}

func (n *NodeServer) volumeStatsCondition(v *nodeVolume, path string, ms MountState, isFS bool) *csi.VolumeCondition {
	ok := &csi.VolumeCondition{Abnormal: false, Message: metricResultOK}
	if v == nil {
		return ok
	}
	if v.selfFenced.Load() {
		return &csi.VolumeCondition{
			Abnormal: true,
			Message:  "volume was self-fenced after sustained lease renewal failure; restart the workload to recover",
		}
	}
	v.mu.Lock()
	nbdFailed := v.nbdReconnectFailed
	v.mu.Unlock()
	if nbdFailed {
		return &csi.VolumeCondition{
			Abnormal: true,
			Message:  "NBD device failed to reconnect after node plugin restart; restart the workload to recover",
		}
	}
	leaseTTL := n.leaseTTL()
	if !isFS {
		if v.Mode == ModeBlock && !v.ReadOnly {
			if age := n.heartbeatAge(v.heartbeat.Load()); age > leaseTTL {
				return leaseExpiredCondition(age, leaseTTL)
			}
		}
		return ok
	}
	if v.Mode != ModeReadWrite {
		return ok
	}
	if ms.ReadOnly {
		return &csi.VolumeCondition{
			Abnormal: true,
			Message:  "the filesystem was remounted read-only after an error; restart the workload so e2fsck can run on the next publish",
		}
	}
	if sfh, hasHealth := n.Host.(SelfFenceHost); hasHealth && v.FSType == FSTypeXFS && sfh.CheckFSHealth(path, FSTypeXFS) != nil {
		return &csi.VolumeCondition{
			Abnormal: true,
			Message:  "the XFS filesystem entered forced shutdown after an I/O error; restart the workload to recover",
		}
	}
	if age := n.heartbeatAge(v.heartbeat.Load()); age > leaseTTL {
		return leaseExpiredCondition(age, leaseTTL)
	}
	return ok
}

// hasStatsTarget reports whether path is an active stats path for v. For raw
// block volumes, kubelet calls NodePublishVolume with
// .../volumeDevices/publish/<vol>/<podUID>, bind-mounts that path to
// .../volumeDevices/<vol>/dev/<podUID> (MapBlockVolume), and passes the global
// map path to NodeGetVolumeStats.
func hasStatsTarget(v *nodeVolume, path string) bool {
	if v == nil {
		return false
	}
	if v.hasTarget(path) {
		return true
	}
	if v.Mode != ModeBlock {
		return false
	}
	publishPath, ok := kubeletBlockPublishPath(path)
	if !ok || !v.hasTarget(publishPath) {
		return false
	}
	tInfo, tErr := os.Lstat(publishPath)
	if tErr != nil {
		return false
	}
	if isBlockDevice(tInfo.Mode()) {
		pInfo, pErr := os.Lstat(path)
		if pErr != nil || !isBlockDevice(pInfo.Mode()) || !os.SameFile(pInfo, tInfo) {
			return false
		}
	}
	return true
}

func kubeletBlockPublishPath(path string) (string, bool) {
	podUID := filepath.Base(path)
	devDir := filepath.Dir(path)
	if filepath.Base(devDir) != "dev" {
		return "", false
	}
	volDir := filepath.Dir(devDir)
	specName := filepath.Base(volDir)
	rootDir := filepath.Dir(volDir)
	if podUID == "" || podUID == "." || podUID == "/" ||
		specName == "" || specName == "." || specName == "/" ||
		rootDir == "" || rootDir == "." || rootDir == "/" {
		return "", false
	}
	return filepath.Join(rootDir, "publish", specName, podUID), true
}

// MetricSnapshot summarizes published volumes, abnormal conditions, and the
// maximum active lease age on this node for Prometheus scraping.
func (n *NodeServer) MetricSnapshot() NodeMetricSnapshot {
	snap := NodeMetricSnapshot{
		PublishedByMode:  map[string]int{},
		AbnormalByReason: map[string]int{},
	}
	n.mu.RLock()
	vols := make([]*nodeVolume, 0, len(n.vols))
	for _, v := range n.vols {
		vols = append(vols, v)
	}
	n.mu.RUnlock()

	leaseTTL := n.leaseTTL()
	for _, v := range vols {
		snap.PublishedByMode[v.Mode]++
		v.mu.Lock()
		nbdFailed := v.nbdReconnectFailed
		v.mu.Unlock()
		if v.selfFenced.Load() {
			snap.AbnormalByReason[reasonSelfFenced]++
		}
		if nbdFailed {
			snap.AbnormalByReason[reasonNBDDisconnected]++
		}
		if v.Mode == ModeReadWrite && n.isVolumeRemountedRO(v) {
			snap.AbnormalByReason[reasonRemountRO]++
		}
		if v.Mode == ModeReadWrite && v.FSType == FSTypeXFS && v.Mount != "" {
			if sfh, ok := n.Host.(SelfFenceHost); ok && sfh.CheckFSHealth(v.Mount, FSTypeXFS) != nil {
				snap.AbnormalByReason[reasonFSShutdown]++
			}
		}
		if hb := v.heartbeat.Load(); hb != nil {
			age := max(n.heartbeatAge(hb), 0)
			if secs := age.Seconds(); secs > snap.MaxLeaseAgeSeconds {
				snap.MaxLeaseAgeSeconds = secs
			}
			if age > leaseTTL {
				snap.AbnormalByReason[reasonLeaseExpired]++
			}
		}
	}
	return snap
}

func (n *NodeServer) isVolumeRemountedRO(v *nodeVolume) bool {
	if n.Host == nil {
		return false
	}
	if v.Mount != "" {
		if ms, err := n.Host.MountState(v.Mount); err == nil && ms.Mounted && ms.ReadOnly {
			return true
		}
	}
	v.mu.Lock()
	targets := slices.Clone(v.Targets)
	v.mu.Unlock()
	for _, t := range targets {
		if ms, err := n.Host.MountState(t); err == nil && ms.Mounted && ms.ReadOnly {
			return true
		}
	}
	return false
}

// imageUsage reports an image's size and allocated bytes.
func imageUsage(img string) (*csi.VolumeUsage, error) {
	st, err := os.Lstat(img)
	if err != nil {
		return nil, err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%s: %w", img, ErrSymlink)
	}
	var used int64
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		used = int64(sys.Blocks) * 512 //nolint:unconvert // Blocks width differs across platforms.
	}
	used = min(used, st.Size())
	return &csi.VolumeUsage{Unit: csi.VolumeUsage_BYTES, Total: st.Size(), Used: used, Available: st.Size() - used}, nil
}

// settleXFSUUID finishes a UUID change the controller had to defer (see
// UUIDPendingName): mounting with nouuid replays the copied log, after which
// xfs_admin can change the UUID of the now clean filesystem.
func (n *NodeServer) settleXFSUUID(ctx context.Context, imgDir, dev, mnt string) error {
	marker := filepath.Join(imgDir, UUIDPendingName)
	if _, err := os.Lstat(marker); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	readUUID := n.readDevUUID
	if readUUID == nil {
		readUUID = readFSUUID
	}
	adminDev := dev
	if resolved, rErr := resolveBlockOrLoopDevice(dev); rErr == nil {
		adminDev = resolved
	}
	if err := n.Host.MountFS(dev, mnt, string(FSTypeXFS), []string{"nouuid"}); err != nil {
		return fmt.Errorf("replay xfs log of %s: %w", dev, err)
	}
	if err := n.Host.Unmount(mnt); err != nil {
		return fmt.Errorf("unmount after xfs log replay: %w", err)
	}
	before, _, err := readUUID(dev)
	if err != nil {
		return err
	}
	if _, err := n.runner().Run(ctx, cmdXFSAdmin, "-U", "generate", "--", adminDev); err != nil {
		return fmt.Errorf("xfs_admin -U generate: %w", err)
	}
	after, _, err := readUUID(dev)
	if err != nil {
		return err
	}
	if after == before {
		return fmt.Errorf("%s: %w after log replay", dev, errUUIDUnchanged)
	}
	if err := os.Remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	n.Log.Info("Regenerated XFS UUID after log replay", logKeyDevice, dev)
	return nil
}
