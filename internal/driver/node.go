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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

// Publish modes recorded in node state.
const (
	// ModeReadWrite is the ext4 filesystem inside the image, mounted through
	// a loop device.
	ModeReadWrite = "rw"
	// ModeReadOnlyMount is the ext4 filesystem inside the image, mounted
	// read-only (ro,noload) through a read-only loop device. This is the
	// default for read-only publishes.
	ModeReadOnlyMount = "ro"
	// ModeRaw is the volume directory itself, bind-mounted read-only, so a
	// reader sees disk.img as a file. Used when the StorageClass sets
	// readOnlyMode=raw (e.g. unprivileged userspace ext4 readers such as
	// devbox-commit). A read-only loop device that is never mounted holds the
	// shared lock, so the lock survives plugin restarts like the other modes.
	ModeRaw = "raw"
)

// Default lease timing.
const (
	DefaultLeaseInterval = 10 * time.Second
	DefaultLeaseTTL      = 45 * time.Second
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

// nodeVolume is the node-local state of one published volume. It is
// persisted so a restarted plugin can unpublish, expand and heartbeat
// volumes it mounted earlier.
type nodeVolume struct {
	VolumeID      string   `json:"volumeID"`
	Mode          string   `json:"mode"`
	Image         string   `json:"image"`
	Lease         string   `json:"lease"`
	Device        string   `json:"device,omitempty"`
	Mount         string   `json:"mount,omitempty"`
	Targets       []string `json:"targets"`
	DirectIO      bool     `json:"directIO,omitempty"`
	TrimOnUnmount bool     `json:"trimOnUnmount,omitempty"`
	TrimMinLength uint64   `json:"trimMinLength,omitempty"`

	acquired  time.Time
	heartbeat atomic.Pointer[heartbeat]
}

// heartbeat renews the lease of one read-write volume.
type heartbeat struct {
	cancel context.CancelFunc
	done   chan struct{}
	// renewed is the time of the last successful renewal in Unix nanoseconds.
	renewed atomic.Int64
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

	NodeID string
	Pools  Pools
	// StateDir is the plugin's directory under the kubelet root, e.g.
	// /var/lib/kubelet/plugins/loop.csi.scclabs.dev. Private ext4 mounts
	// live under it, so it must be mounted with Bidirectional propagation.
	StateDir           string
	Host               Host
	Runner             Runner
	LeaseInterval      time.Duration
	LeaseTTL           time.Duration
	FreezePollInterval time.Duration
	Log                logr.Logger
	Now                func() time.Time
	// AllowUnsharedPools skips the check that pools are on a shared
	// filesystem (tests and single-node clusters only).
	AllowUnsharedPools bool

	bootID     string
	stopCtx    context.Context
	stopCancel context.CancelFunc
	volLock    stripedMutex
	mu         sync.RWMutex
	vols       map[VolumeID]*nodeVolume
}

func (n *NodeServer) now() time.Time {
	if n.Now != nil {
		return n.Now()
	}
	return time.Now()
}

func (n *NodeServer) stateFile(id VolumeID) string {
	return filepath.Join(n.StateDir, "state", id.Key()+".json")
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
	if ctx == nil {
		ctx = context.Background()
	}
	n.stopCtx, n.stopCancel = context.WithCancel(ctx)
	n.bootID = readBootID()
	n.vols = map[VolumeID]*nodeVolume{}
	for _, d := range []string{"state", "mounts"} {
		if err := os.MkdirAll(filepath.Join(n.StateDir, d), 0o700); err != nil {
			return err
		}
	}
	files, err := filepath.Glob(filepath.Join(n.StateDir, "state", "*.json"))
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := n.recover(ctx, f); err != nil {
			n.Log.Error(err, "Failed to recover volume state", "stateFile", f)
		}
	}
	return nil
}

// Close stops background heartbeat and freeze-watcher goroutines cleanly
// without removing on-disk leases or unmounting published volumes.
func (n *NodeServer) Close() {
	if n.stopCancel != nil {
		n.stopCancel()
	}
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
}

func (n *NodeServer) recover(_ context.Context, file string) error {
	b, err := readFileNoFollow(file)
	if err != nil {
		return err
	}
	var v nodeVolume
	if err := json.Unmarshal(b, &v); err != nil {
		return fmt.Errorf("parse %s: %w", file, err)
	}
	id, err := ParseVolumeID(v.VolumeID)
	if err != nil {
		return err
	}
	log := n.Log.WithValues("volumeID", v.VolumeID, "mode", v.Mode)
	var live []string
	for _, t := range v.Targets {
		if st, err := n.Host.MountState(t); err == nil && st.Mounted {
			live = append(live, t)
		}
	}
	v.Targets = live

	switch v.Mode {
	case ModeReadWrite, ModeReadOnlyMount:
		st, err := n.Host.MountState(v.Mount)
		if err != nil {
			return err
		}
		if !st.Mounted {
			// The node rebooted or someone unmounted it: nothing is held.
			log.Info("Dropping state of a volume that is no longer mounted")
			for _, t := range live {
				_ = n.Host.Unmount(t)
			}
			if v.Mode == ModeReadWrite {
				_ = removeLease(v.Lease, n.NodeID)
			}
			_ = os.Remove(v.Mount)
			return os.Remove(file)
		}
	case ModeRaw:
		if len(live) > 0 {
			if err := n.holdRawLock(&v, true); err != nil {
				// Keep serving: the reader is already running, and a
				// conflicting writer is caught by its own lease and MMP checks.
				log.Error(err, "Could not re-acquire the shared lock of a raw volume")
			}
		}
	default:
		return fmt.Errorf("unknown mode %q", v.Mode)
	}
	if len(live) == 0 {
		log.Info("Volume has no published targets left; releasing it")
		return n.teardown(id, &v)
	}
	if v.Mode == ModeReadWrite {
		if l, err := readLease(v.Lease); err == nil && l != nil {
			v.acquired = l.Acquired
		}
		n.startHeartbeat(&v)
	}
	log.Info("Recovered volume", "device", v.Device, "targets", len(live))
	n.put(id, &v)
	return n.save(id, &v)
}

func (n *NodeServer) save(id VolumeID, v *nodeVolume) error {
	b, err := json.Marshal(v)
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
}

func (n *NodeServer) get(id VolumeID) *nodeVolume {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.vols[id]
}

func (n *NodeServer) put(id VolumeID, v *nodeVolume) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.vols[id] = v
}

// NodeGetInfo reports the node name as node ID.
func (n *NodeServer) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: n.NodeID}, nil
}

// NodeGetCapabilities advertises expansion, stats and volume condition.
// There is no STAGE: kubelet does not pass the read-only flag to
// NodeStageVolume, and it decides between a read-write and a raw publish.
func (n *NodeServer) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	caps := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csi.NodeServiceCapability_RPC_VOLUME_CONDITION,
	}
	out := make([]*csi.NodeServiceCapability, 0, len(caps))
	for _, c := range caps {
		out = append(out, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: c}}})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: out}, nil
}

// NodePublishVolume mounts the ext4 filesystem (read-write or read-only) or
// the volume directory (read-only, raw) at the target path.
func (n *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	target, err := validateTargetPath(req.GetTargetPath())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateCapability(req.GetVolumeCapability()); err != nil {
		return nil, err
	}
	pool, err := n.Pools.Resolve(id.Pool)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	params, err := parseVolumeContext(req.GetVolumeContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)
	log := n.Log.WithValues("volumeID", id.String(), "target", target)

	readOnly := req.GetReadonly() ||
		req.GetVolumeCapability().GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY ||
		req.GetVolumeCapability().GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
	mode := ModeReadWrite
	if readOnly {
		if params.ReadOnlyMode == ReadOnlyRaw {
			mode = ModeRaw
		} else {
			mode = ModeReadOnlyMount
		}
	}

	if v := n.get(id); v != nil {
		if v.Mode != mode {
			return nil, status.Errorf(codes.FailedPrecondition,
				"volume %s is already published %s on this node; a %s publish must wait until it is unpublished", id, v.Mode, mode)
		}
		if err := os.MkdirAll(target, 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "create target: %v", err)
		}
		return &csi.NodePublishVolumeResponse{}, n.addTarget(id, v, pool, target)
	}

	// A pool whose shared filesystem is missing on this node would show an
	// empty directory; refuse before creating anything there.
	if err := CheckPool(pool, n.AllowUnsharedPools); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := ensurePoolPathSafe(pool.Path, imagePath(pool, id.Name)); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := os.MkdirAll(target, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "create target: %v", err)
	}
	var v *nodeVolume
	switch mode {
	case ModeRaw:
		v, err = n.publishRaw(id, pool, target)
	case ModeReadOnlyMount:
		v, err = n.publishReadOnly(id, pool, params, target)
	default:
		v, err = n.publishReadWrite(ctx, id, pool, params, target)
	}
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			log.Info("Publish refused", "mode", mode, "reason", err.Error())
		} else {
			log.Error(err, "Publish failed", "mode", mode)
		}
		return nil, err
	}
	log.Info("Published volume", "mode", mode, "device", v.Device, "directIO", v.DirectIO)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (n *NodeServer) addTarget(id VolumeID, v *nodeVolume, pool Pool, target string) error {
	if slices.Contains(v.Targets, target) {
		if st, err := n.Host.MountState(target); err == nil && st.Mounted {
			return nil
		}
		v.Targets = slices.DeleteFunc(v.Targets, func(t string) bool { return t == target })
	}
	src, ro := v.Mount, false
	switch v.Mode {
	case ModeRaw:
		src, ro = volumeDir(pool, id.Name), true
	case ModeReadOnlyMount:
		ro = true
	}
	if err := n.Host.BindMount(src, target, ro); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	v.Targets = append(v.Targets, target)
	if err := n.save(id, v); err != nil {
		v.Targets = v.Targets[:len(v.Targets)-1]
		_ = n.Host.Unmount(target)
		return status.Errorf(codes.Internal, "save state: %v", err)
	}
	return nil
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
	}
	return status.Errorf(codes.Internal, "volume %s: %v", id, err)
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
	if lease.ForeignAndFresh(n.NodeID, n.now(), n.LeaseTTL) {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s has a live read-write lease from node %s (heartbeat %s) although its lock is free; the shared filesystem lock may be ineffective",
			id, lease.Node, lease.Heartbeat.Format(time.RFC3339))
	}
	return nil
}

func (n *NodeServer) publishReadOnly(id VolumeID, pool Pool, params VolumeParams, target string) (*nodeVolume, error) {
	img := imagePath(pool, id.Name)
	f, err := n.openLocked(id, img, true, &params)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if _, err := readSuperblock(img); err != nil {
		return nil, imageError(id, err)
	}
	if err := n.checkLease(id, leasePath(pool, id.Name)); err != nil {
		return nil, err
	}

	dev, devHandle, err := n.Host.Attach(f, loopdev.Options{DirectIO: params.DirectIO, ReadOnly: true})
	if err != nil {
		return nil, imageError(id, err)
	}
	// The mount holds the device; closing our handle lets autoclear detach it
	// at unmount, or right away if the mount fails.
	defer func() { _ = devHandle.Close() }()

	v := &nodeVolume{
		VolumeID: id.String(),
		Mode:     ModeReadOnlyMount,
		Image:    img,
		Lease:    leasePath(pool, id.Name),
		Device:   dev.Path,
		Mount:    n.mountDir(id),
		DirectIO: dev.DirectIO,
		Targets:  []string{target},
	}
	if err := os.MkdirAll(v.Mount, 0o700); err != nil {
		return nil, status.Errorf(codes.Internal, "create mount dir: %v", err)
	}
	if err := n.Host.MountExt4(dev.Path, v.Mount, ext4ReadOnlyMountOptions); err != nil {
		_ = os.Remove(v.Mount)
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := n.finishPublish(id, v, target, true); err != nil {
		return nil, err
	}
	return v, nil
}

// finishPublish bind-mounts the private mount to the first target and saves
// the node state, undoing both mounts on failure.
func (n *NodeServer) finishPublish(id VolumeID, v *nodeVolume, target string, readOnly bool) error {
	cleanupMount := func() {
		_ = n.Host.Unmount(v.Mount)
		_ = os.Remove(v.Mount)
	}
	if err := n.Host.BindMount(v.Mount, target, readOnly); err != nil {
		cleanupMount()
		return status.Error(codes.Internal, err.Error())
	}
	v.Targets = []string{target}
	if err := n.save(id, v); err != nil {
		_ = n.Host.Unmount(target)
		cleanupMount()
		return status.Errorf(codes.Internal, "save state: %v", err)
	}
	n.put(id, v)
	return nil
}

func (n *NodeServer) publishRaw(id VolumeID, pool Pool, target string) (*nodeVolume, error) {
	v := &nodeVolume{
		VolumeID: id.String(),
		Mode:     ModeRaw,
		Image:    imagePath(pool, id.Name),
		Lease:    leasePath(pool, id.Name),
	}
	if err := n.holdRawLock(v, false); err != nil {
		return nil, err
	}
	release := func() { n.releaseLoops(v, n.Log.WithValues("volumeID", id.String())) }
	if err := n.Host.BindMount(volumeDir(pool, id.Name), target, true); err != nil {
		release()
		return nil, status.Error(codes.Internal, err.Error())
	}
	v.Targets = []string{target}
	if err := n.save(id, v); err != nil {
		_ = n.Host.Unmount(target)
		release()
		return nil, status.Errorf(codes.Internal, "save state: %v", err)
	}
	n.put(id, v)
	return v, nil
}

// holdRawLock takes the shared lock of a raw publish and hands it to a
// read-only loop device that stays bound (no autoclear) and is never
// mounted, so the lock outlives this process until teardown detaches the
// device. During recovery, an existing shared-locked loop device is reused.
func (n *NodeServer) holdRawLock(v *nodeVolume, reuseExisting bool) error {
	if reuseExisting {
		if loops, err := n.Host.FindLoops(v.Image); err == nil && len(loops) > 0 {
			if held, excl, pErr := probeLock(v.Image); pErr == nil && held && !excl {
				v.Device = loops[0].Path
				return nil
			}
		}
	}
	id, err := ParseVolumeID(v.VolumeID)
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
	if err := n.checkLease(id, v.Lease); err != nil {
		return err
	}
	dev, h, err := n.Host.Attach(f, loopdev.Options{ReadOnly: true, DirectIO: loopdev.DirectIOOff, KeepBound: true})
	if err != nil {
		return imageError(id, err)
	}
	_ = h.Close()
	v.Device = dev.Path
	return nil
}

func (n *NodeServer) publishReadWrite(ctx context.Context, id VolumeID, pool Pool, params VolumeParams, target string) (*nodeVolume, error) {
	img := imagePath(pool, id.Name)
	lp := leasePath(pool, id.Name)
	f, err := n.openLocked(id, img, false, &params)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	// Read the superblock only under the lock: before it, a previous writer
	// may still be changing it.
	sb, err := readSuperblock(img)
	if err != nil {
		return nil, imageError(id, err)
	}
	if err := n.checkLease(id, lp); err != nil {
		return nil, err
	}
	now := n.now()
	v := &nodeVolume{
		VolumeID:      id.String(),
		Mode:          ModeReadWrite,
		Image:         img,
		Lease:         lp,
		Mount:         n.mountDir(id),
		TrimOnUnmount: params.TrimOnUnmount,
		TrimMinLength: params.TrimMinLength,
		acquired:      now,
	}
	if err := writeLease(lp, n.lease(v, now)); err != nil {
		return nil, status.Errorf(codes.Internal, "write lease: %v", err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = removeLease(lp, n.NodeID)
		}
	}()

	if sb.Errors {
		if err := n.fsck(ctx, img); err != nil {
			return nil, status.Errorf(codes.Internal, "volume %s recorded filesystem errors and e2fsck could not repair them: %v", id, err)
		}
	}

	dev, devHandle, err := n.Host.Attach(f, loopdev.Options{DirectIO: params.DirectIO})
	if err != nil {
		return nil, imageError(id, err)
	}
	v.Device, v.DirectIO = dev.Path, dev.DirectIO
	if err := os.MkdirAll(v.Mount, 0o700); err != nil {
		_ = devHandle.Close()
		return nil, status.Error(codes.Internal, err.Error())
	}
	// Guard 3: ext4 MMP. With MMP enabled this mount waits about
	// 2*mmp_update_interval+1 seconds and fails if another node updates
	// the MMP block meanwhile.
	err = n.Host.MountExt4(dev.Path, v.Mount, ext4MountOptions)
	// From here the mount holds the device; closing our handle lets
	// LO_FLAGS_AUTOCLEAR detach it (and drop the lock) at unmount, or right
	// now when the mount failed.
	_ = devHandle.Close()
	if err != nil {
		_ = os.Remove(v.Mount)
		return nil, status.Errorf(codes.Internal, "volume %s: %v", id, err)
	}
	if err := n.growFilesystem(ctx, v, sb); err != nil {
		_ = n.Host.Unmount(v.Mount)
		_ = os.Remove(v.Mount)
		return nil, status.Errorf(codes.Internal, "volume %s: %v", id, err)
	}
	if err := n.finishPublish(id, v, target, false); err != nil {
		return nil, err
	}
	ok = true
	n.startHeartbeat(v)
	return v, nil
}

// growFilesystem runs resize2fs when the image is larger than the
// filesystem: after an offline ControllerExpandVolume, or for a volume
// restored from a smaller snapshot.
func (n *NodeServer) growFilesystem(ctx context.Context, v *nodeVolume, sb Superblock) error {
	st, err := os.Lstat(v.Image)
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s: %w", v.Image, ErrSymlink)
	}
	if st.Size() <= sb.Size() {
		return nil
	}
	if !loopdev.IsLoopDevicePath(v.Device) {
		return fmt.Errorf("invalid loop device %q", v.Device)
	}
	n.Log.Info("Growing filesystem to image size", "volumeID", v.VolumeID, "from", sb.Size(), "to", st.Size())
	_, err = n.Runner.Run(ctx, "resize2fs", "--", v.Device)
	return err
}

// fsck repairs an image whose superblock records errors. Exit codes below 4
// mean the filesystem is consistent now.
func (n *NodeServer) fsck(ctx context.Context, img string) error {
	n.Log.Info("Running e2fsck -p on an image with recorded errors", "image", img)
	_, err := n.Runner.Run(ctx, "e2fsck", "-p", "--", img)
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
	hb := &heartbeat{cancel: cancel, done: make(chan struct{})}
	hb.renewed.Store(n.now().UnixNano())
	v.heartbeat.Store(hb)
	freezeInterval := n.FreezePollInterval
	if freezeInterval <= 0 {
		freezeInterval = DefaultFreezePollInterval
	}
	volDir := filepath.Dir(v.Lease)
	go func() {
		defer close(hb.done)
		t := time.NewTicker(n.LeaseInterval)
		defer t.Stop()
		ft := time.NewTicker(freezeInterval)
		defer ft.Stop()
		fw := freezeWatcher{
			reqPath: freezeReqPath(volDir),
			ackPath: freezeAckPath(volDir),
		}
		defer n.thawActive(v, &fw)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ft.C:
				n.pollFreeze(v, &fw)
			case <-t.C:
				now := n.now()
				if err := writeLease(v.Lease, n.lease(v, now)); err != nil {
					n.Log.Error(err, "Failed to renew lease", "volumeID", v.VolumeID, "lastRenewed", hb.age(now).Round(time.Second).String()+" ago")
					continue
				}
				hb.renewed.Store(now.UnixNano())
			}
		}
	}()
}

// NodeUnpublishVolume unmounts a target; the last target of a volume also
// releases it (see teardown).
func (n *NodeServer) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	target, err := validateTargetPath(req.GetTargetPath())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)

	if err := n.Host.Unmount(target); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "remove target: %v", err)
	}
	v := n.get(id)
	if v == nil {
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}
	v.Targets = slices.DeleteFunc(v.Targets, func(t string) bool { return t == target })
	if len(v.Targets) > 0 {
		if err := n.save(id, v); err != nil {
			return nil, status.Errorf(codes.Internal, "save state: %v", err)
		}
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}
	if err := n.teardown(id, v); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	n.Log.Info("Unpublished volume", "volumeID", id.String(), "mode", v.Mode)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// teardown releases a volume without targets: a read-write volume is
// thawed, trimmed and unmounted and its lease dropped; a read-only mount is
// unmounted; and every loop device still bound to the image is detached,
// which drops the lock.
func (n *NodeServer) teardown(id VolumeID, v *nodeVolume) error {
	log := n.Log.WithValues("volumeID", id.String())
	rw := v.Mode == ModeReadWrite
	if v.Mode != ModeRaw {
		if rw {
			v.heartbeat.Load().stop()
			// A freeze helper killed with SIGKILL leaves the filesystem
			// frozen, and unmounting a frozen filesystem blocks; thaw
			// defensively.
			if err := n.Host.Thaw(v.Mount); err != nil {
				log.Error(err, "Thaw before unmount failed")
			}
			if v.TrimOnUnmount {
				trimmed, err := n.Host.Trim(v.Mount, v.TrimMinLength)
				if err != nil {
					log.Info("Trim before unmount failed; the image keeps its allocated blocks", "err", err.Error())
				} else {
					log.V(1).Info("Trimmed free blocks", "bytes", trimmed)
				}
			}
		}
		if err := n.Host.Unmount(v.Mount); err != nil {
			if rw {
				n.startHeartbeat(v)
			}
			return err
		}
		_ = os.Remove(v.Mount)
	}
	// Autoclear detached a mounted device at unmount; a raw lock holder
	// never autoclears. Detach whatever is still bound to this exact image
	// (matched by inode, so a device number reused by another volume is
	// never touched).
	n.releaseLoops(v, log)
	if rw {
		// The loop device drops its reference to the image asynchronously:
		// the last fput of a file held by a kernel worker is deferred. Wait
		// for the write lock to go, so that a successful unpublish means
		// another node or DeleteVolume can take the volume right away.
		if !waitWriteLockReleased(v.Image, lockReleaseTimeout) {
			log.Info("Write lock still held after detach; other users retry until the kernel releases it",
				"timeout", lockReleaseTimeout.String())
		}
		if err := removeLease(v.Lease, n.NodeID); err != nil {
			log.Error(err, "Failed to remove lease")
		}
	}
	n.forget(id)
	return nil
}

// lockReleaseTimeout bounds how long unpublish waits for the kernel to close
// the image file of a detached loop device.
const lockReleaseTimeout = 10 * time.Second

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

// releaseLoops detaches any loop device bound to v.Image, checking v.Device in
// O(1) before falling back to a full /sys/block scan.
func (n *NodeServer) releaseLoops(v *nodeVolume, log logr.Logger) {
	if v.Device != "" {
		matched, err := n.Host.LoopMatches(v.Device, v.Image)
		if err == nil {
			if !matched {
				return
			}
			if v.Mode == ModeRaw {
				if err := n.Host.Detach(v.Device); err != nil {
					log.Error(err, "Detach failed", "device", v.Device)
				} else {
					return
				}
			}
		}
	}
	loops, err := n.Host.FindLoops(v.Image)
	if err != nil {
		log.Error(err, "Listing loop devices failed", "image", v.Image)
		return
	}
	for _, d := range loops {
		if err := n.Host.Detach(d.Path); err != nil {
			log.Error(err, "Detach failed", "device", d.Path)
		}
	}
}

// NodeExpandVolume grows the loop device and the mounted filesystem after
// ControllerExpandVolume grew the image.
func (n *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	tok := n.volLock.lockVol(id)
	defer n.volLock.unlock(tok)
	v := n.get(id)
	if v == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s is not published on this node", id)
	}
	st, err := os.Lstat(v.Image)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return nil, status.Errorf(codes.Internal, "image %s: %v", v.Image, ErrSymlink)
	}
	if v.Mode == ModeRaw || v.Mode == ModeReadOnlyMount {
		return &csi.NodeExpandVolumeResponse{CapacityBytes: st.Size()}, nil
	}
	dev, err := n.liveDevice(v)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !loopdev.IsLoopDevicePath(dev) {
		return nil, status.Errorf(codes.Internal, "invalid loop device %q", dev)
	}
	if err := n.Host.SetCapacity(dev); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if _, err := n.Runner.Run(ctx, "resize2fs", "--", dev); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	n.Log.Info("Expanded volume", "volumeID", id.String(), "bytes", st.Size())
	return &csi.NodeExpandVolumeResponse{CapacityBytes: st.Size()}, nil
}

// liveDevice returns the loop device currently backing the volume, checking
// v.Device in O(1) first before scanning /sys/block.
func (n *NodeServer) liveDevice(v *nodeVolume) (string, error) {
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

// NodeGetVolumeStats reports usage and flags a filesystem that ext4
// remounted read-only after an I/O error or a lease that is not being
// renewed.
func (n *NodeServer) NodeGetVolumeStats(_ context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	id, err := ParseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	path, err := validateTargetPath(req.GetVolumePath())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	ms, err := n.Host.MountState(path)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !ms.Mounted {
		return nil, status.Errorf(codes.NotFound, "%s is not mounted", path)
	}
	ok := &csi.VolumeCondition{Abnormal: false, Message: "ok"}
	v := n.get(id)
	if v != nil && v.Mode == ModeRaw {
		// A raw target is a directory of the shared filesystem; statfs would
		// report the whole pool. Report the image instead.
		usage, err := imageUsage(v.Image)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &csi.NodeGetVolumeStatsResponse{Usage: []*csi.VolumeUsage{usage}, VolumeCondition: ok}, nil
	}
	u, err := n.Host.Statfs(path)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	cond := ok
	if v != nil && v.Mode == ModeReadWrite {
		if ms.ReadOnly {
			cond = &csi.VolumeCondition{Abnormal: true, Message: "the filesystem was remounted read-only after an error; restart the workload so e2fsck can run on the next publish"}
		} else if age := v.heartbeat.Load().age(n.now()); age > n.LeaseTTL {
			cond = &csi.VolumeCondition{Abnormal: true, Message: fmt.Sprintf(
				"the lease has not been renewed for %s (TTL %s); the shared filesystem may be unreachable from this node", age.Round(time.Second), n.LeaseTTL)}
		}
	}
	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{Unit: csi.VolumeUsage_BYTES, Total: u.TotalBytes, Available: u.AvailableBytes, Used: u.UsedBytes},
			{Unit: csi.VolumeUsage_INODES, Total: u.TotalInodes, Available: u.FreeInodes, Used: u.UsedInodes},
		},
		VolumeCondition: cond,
	}, nil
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

// validateCapability accepts filesystem volumes with single-node or
// read-only access modes.
func validateCapability(c *csi.VolumeCapability) error {
	if c == nil {
		return status.Error(codes.InvalidArgument, "volume_capability is required")
	}
	if c.GetBlock() != nil {
		return status.Error(codes.InvalidArgument, "raw block volumes are not supported")
	}
	if m := c.GetMount(); m != nil && m.GetFsType() != "" && !strings.EqualFold(m.GetFsType(), "ext4") {
		return status.Errorf(codes.InvalidArgument, "fsType %q is not supported; images are ext4", m.GetFsType())
	}
	switch c.GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return nil
	}
	return status.Errorf(codes.InvalidArgument, "access mode %s is not supported: an ext4 image has a single writer", c.GetAccessMode().GetMode())
}
