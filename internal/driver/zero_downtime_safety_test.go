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
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

type blockingTrimNBDHost struct {
	*fakeNBDHost
	trimStarted chan struct{}
	trimRelease chan struct{}
	remountedRO map[string]bool
	fencedDevs  map[string]bool
	remountErr  error
	fsHealthErr error
	sfMu        sync.Mutex
}

func newBlockingTrimNBDHost() *blockingTrimNBDHost {
	return &blockingTrimNBDHost{
		fakeNBDHost: newFakeNBDHost(),
		trimStarted: make(chan struct{}, 1),
		trimRelease: make(chan struct{}),
		remountedRO: map[string]bool{},
		fencedDevs:  map[string]bool{},
	}
}

func (h *blockingTrimNBDHost) Trim(_ string, _ uint64) (uint64, error) {
	select {
	case h.trimStarted <- struct{}{}:
	default:
	}
	<-h.trimRelease
	return 0, nil
}

func (h *blockingTrimNBDHost) RemountReadOnly(target string) error {
	h.sfMu.Lock()
	if h.remountErr != nil {
		err := h.remountErr
		h.sfMu.Unlock()
		return err
	}
	h.remountedRO[target] = true
	h.sfMu.Unlock()
	h.mu.Lock()
	h.readOnly[target] = true
	h.mu.Unlock()
	return nil
}

func (h *blockingTrimNBDHost) FenceBlockDevice(devPath string) error {
	h.sfMu.Lock()
	if h.fencedDevs == nil {
		h.fencedDevs = map[string]bool{}
	}
	h.fencedDevs[devPath] = true
	h.sfMu.Unlock()
	return nil
}

func (h *blockingTrimNBDHost) CheckFSHealth(_ string, _ FSType) error {
	h.sfMu.Lock()
	defer h.sfMu.Unlock()
	return h.fsHealthErr
}

// TestNodeCloseDoesNotBlockOnActiveFITRIM verifies that an in-flight periodic
// FITRIM ioctl cannot stall NodeServer.Close() and prevent CloseNBD() from
// flushing dirty NBD coalescer stripes before kubelet SIGKILL.
func TestNodeCloseDoesNotBlockOnActiveFITRIM(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-trim-shutdown",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamIOBackend: string(IOBackendNBD),
			ParamDirectIO:  string(loopdev.DirectIORequired),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	origMin := minTrimInterval
	minTrimInterval = 10 * time.Millisecond
	t.Cleanup(func() { minTrimInterval = origMin })

	host := newBlockingTrimNBDHost()
	defer close(host.trimRelease)

	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		Host:               host,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(ctx); err != nil {
		t.Fatal(err)
	}

	volCtx := resp.GetVolume().GetVolumeContext()
	volCtx[ParamTrimInterval] = "20ms"
	target := filepath.Join(t.TempDir(), "target")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         resp.GetVolume().GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    volCtx,
	}); err != nil {
		t.Fatal(err)
	}

	// Wait until periodic FITRIM is actively running and blocked inside Trim().
	select {
	case <-host.trimStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("periodic FITRIM did not start")
	}

	// Close() MUST finish promptly without waiting for Trim() and MUST call CloseNBD().
	closedCh := make(chan struct{})
	go func() {
		node.Close()
		close(closedCh)
	}()
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("NodeServer.Close() blocked on in-flight periodic FITRIM")
	}
	host.nbdMu.Lock()
	nbdClosed := host.closed
	host.nbdMu.Unlock()
	if !nbdClosed {
		t.Fatal("CloseNBD was not called during NodeServer.Close()")
	}
}

// TestNBDReconnectBackgroundRetrySucceeds verifies that a transient NBD
// reconnect failure during Start() is retried in the background and clears
// nbdReconnectFailed once storage/NBD becomes available again.
func TestNBDReconnectBackgroundRetrySucceeds(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-retry",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:          testPoolShared,
			ParamIOBackend:     string(IOBackendNBD),
			ParamDirectIO:      string(loopdev.DirectIORequired),
			ParamWriteCoalesce: string(nbddev.CoalesceSync),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	target := filepath.Join(t.TempDir(), "target")
	host := newFakeNBDHost()
	node1 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := node1.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         resp.GetVolume().GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    resp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	node1.Close()

	// Inject a transient error during Start(), then clear it so background retry succeeds.
	host.nbdMu.Lock()
	host.reconnectErr = errors.New("transient GPFS timeout")
	host.nbdMu.Unlock()

	node2 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		NBDDeadConnTimeout: 10 * time.Second,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node2.Close()

	id, _ := ParseVolumeID(resp.GetVolume().GetVolumeId())
	v := node2.get(id)
	if v == nil || v.WriteCoalesce != nbddev.CoalesceSync {
		t.Fatalf("expected WriteCoalesce=%q preserved across restart, got %+v", nbddev.CoalesceSync, v)
	}

	// Clear the transient error and wait for background retry to recover the device.
	host.nbdMu.Lock()
	host.reconnectErr = nil
	host.nbdMu.Unlock()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		v.mu.Lock()
		failed := v.nbdReconnectFailed
		v.mu.Unlock()
		if !failed && v.heartbeat.Load() != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	v.mu.Lock()
	failed := v.nbdReconnectFailed
	v.mu.Unlock()
	if failed || v.heartbeat.Load() == nil {
		t.Fatalf("background NBD reconnect retry did not recover volume (failed=%v, hb=%v)", failed, v.heartbeat.Load())
	}
}

// TestEncryptedFSInitMarkerPreventsDestructiveReformat verifies that once an
// encrypted volume's inner filesystem has been initialized (.fs.initialized),
// a damaged primary superblock returns codes.DataLoss instead of running mkfs.
func TestEncryptedFSInitMarkerPreventsDestructiveReformat(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk("pvc-luks-guard", CreateImageOptions{SkipFormat: true})
	a, _, fc, _ := e.node(testNodeA)

	var sbReadErr atomic.Bool
	origReadSB := a.readDevSB
	a.readDevSB = func(dev string) (Superblock, error) {
		if sbReadErr.Load() {
			return Superblock{}, errUnrecognizedFS
		}
		if origReadSB != nil {
			return origReadSB(dev)
		}
		return Superblock{FSType: FSTypeExt4, BlockSize: 4096, BlocksCount: uint64(MinVolumeSize / 4096)}, nil
	}

	target := filepath.Join(t.TempDir(), "luks-tgt")
	volCtx := map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue}
	if _, err := a.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    volCtx,
		Secrets:          map[string]string{secretKeyPassphrase: "s3cr3t"},
	}); err != nil {
		t.Fatalf("initial encrypted publish failed: %v", err)
	}
	// Verify .fs.initialized marker was persisted.
	marker := filepath.Join(volumeDir(e.pool, "pvc-luks-guard"), FSInitMarkerName)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected %s to exist after encrypted format: %v", marker, err)
	}
	if _, err := a.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volID,
		TargetPath: target,
	}); err != nil {
		t.Fatalf("unpublish: %v", err)
	}

	// Simulate damaged primary superblock on an already LUKS-formatted volume:
	// fakeHost allocates /dev/loop1 on the second publish, so mark it LUKS-formatted
	// (matching the real backing disk.img header). Publish MUST fail with DataLoss
	// and MUST NOT invoke mkfs again!
	fc.mu.Lock()
	fc.formatted["/dev/loop1"] = true
	fc.mu.Unlock()
	sbReadErr.Store(true)
	_, pubErr := a.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    volCtx,
		Secrets:          map[string]string{secretKeyPassphrase: "s3cr3t"},
	})
	if status.Code(pubErr) != codes.DataLoss {
		t.Fatalf("publish with corrupted superblock on initialized LUKS volume = %v, want codes.DataLoss", pubErr)
	}
}

// TestLiveFreezeFailClosedAndOptInUnfrozen verifies that live snapshots/clones
// fail closed when freeze ack times out (and on raw block volumes), while
// explicit allowUnfrozenLiveCopy=true opts in to unfrozen copy.
func TestLiveFreezeFailClosedAndOptInUnfrozen(t *testing.T) {
	e := newEnv(t)
	e.ctrl.FreezeWait = 60 * time.Millisecond
	e.ctrl.FreezeTimeout = time.Second

	// 1. Live filesystem volume with an active write lock & fresh lease, no node agent running.
	vol, _ := e.create("pvc-live-fc", 0, nil)
	img := imagePath(e.pool, "pvc-live-fc")
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockFile(f, true); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := writeLease(leasePath(e.pool, "pvc-live-fc"), &Lease{Node: testNodeA, Heartbeat: e.clockNow()}); err != nil {
		t.Fatal(err)
	}

	// Default allowLiveCopy without allowUnfrozenLiveCopy MUST abort when node doesn't ack.
	_, snapErr := e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-fc",
		SourceVolumeId: vol.GetVolumeId(),
		Parameters:     map[string]string{ParamSnapshotStrategy: string(StrategyCopy), ParamAllowLiveCopy: strTrue},
	})
	if status.Code(snapErr) != codes.Aborted {
		t.Fatalf("live snapshot without freeze ack = %v, want codes.Aborted", snapErr)
	}

	// Explicit allowUnfrozenLiveCopy=true succeeds.
	snapResp, err := e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-unfrozen",
		SourceVolumeId: vol.GetVolumeId(),
		Parameters: map[string]string{
			ParamSnapshotStrategy:      string(StrategyCopy),
			ParamAllowLiveCopy:         strTrue,
			ParamAllowUnfrozenLiveCopy: strTrue,
		},
	})
	if err != nil || !snapResp.GetSnapshot().GetReadyToUse() {
		t.Fatalf("opt-in unfrozen live snapshot failed: %v", err)
	}

	// 2. Live raw block volume refuses live copy without allowUnfrozenLiveCopy=true.
	blkCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	blkResp, err := e.ctrl.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-live-blk",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{blkCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatal(err)
	}
	bf, err := os.OpenFile(imagePath(e.pool, "pvc-live-blk"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockFile(bf, true); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bf.Close() }()
	_, blkSnapErr := e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-blk-live",
		SourceVolumeId: blkResp.GetVolume().GetVolumeId(),
		Parameters:     map[string]string{ParamSnapshotStrategy: string(StrategyCopy), ParamAllowLiveCopy: strTrue},
	})
	if status.Code(blkSnapErr) != codes.FailedPrecondition {
		t.Fatalf("live raw block snapshot without allowUnfrozenLiveCopy = %v, want codes.FailedPrecondition", blkSnapErr)
	}
}

// TestNodeSelfFencingBlocksNBDAndRemountsLoopRO verifies active self-fencing
// before LeaseTTL when lease renewals fail continuously.
func TestNodeSelfFencingBlocksNBDAndRemountsLoopRO(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	nbdResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "sf-nbd",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamIOBackend: string(IOBackendNBD)},
	})
	if err != nil {
		t.Fatal(err)
	}
	loopResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "sf-loop",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamIOBackend: string(IOBackendLoop)},
	})
	if err != nil {
		t.Fatal(err)
	}

	host := newBlockingTrimNBDHost()
	close(host.trimRelease)
	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		Host:               host,
		Runner:             runner,
		LeaseInterval:      25 * time.Millisecond,
		LeaseTTL:           80 * time.Millisecond,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	tNBD := filepath.Join(t.TempDir(), "t-nbd")
	tLoop := filepath.Join(t.TempDir(), "t-loop")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         nbdResp.GetVolume().GetVolumeId(),
		TargetPath:       tNBD,
		VolumeCapability: rwCap,
		VolumeContext:    nbdResp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         loopResp.GetVolume().GetVolumeId(),
		TargetPath:       tLoop,
		VolumeCapability: rwCap,
		VolumeContext:    loopResp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate pool becoming unreachable for lease writes by replacing .nodes with read-only permissions
	// or removing pool directory permissions.
	if err := os.Chmod(nodesDir(poolDir), 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(nodesDir(poolDir), 0o755) })

	// Wait for self-fence threshold to trigger (< 1.5s).
	nbdID, _ := ParseVolumeID(nbdResp.GetVolume().GetVolumeId())
	loopID, _ := ParseVolumeID(loopResp.GetVolume().GetVolumeId())
	nbdVol := node.get(nbdID)
	loopVol := node.get(loopID)
	// Because selfFenceThreshold enforces min 1s floor, directly invoke fencePoolVolumes
	// via maybeSelfFencePool with shifted lastRenewMono to keep the unit test fast (<50ms).
	ap := &agentPool{root: poolDir, lastRenewMono: node.monoNow() - int64(2*time.Second)}
	node.maybeSelfFencePool(poolDir, ap)

	if !nbdVol.selfFenced.Load() || !loopVol.selfFenced.Load() {
		t.Fatalf("expected both volumes self-fenced: nbd=%v loop=%v", nbdVol.selfFenced.Load(), loopVol.selfFenced.Load())
	}
	host.nbdMu.Lock()
	fencedNBD := host.fenced[nbdVol.Device]
	host.nbdMu.Unlock()
	if !fencedNBD {
		t.Fatalf("expected FenceNBD called on %s", nbdVol.Device)
	}
	host.sfMu.Lock()
	remounted := host.remountedRO[loopVol.Mount]
	host.sfMu.Unlock()
	if !remounted {
		t.Fatalf("expected RemountReadOnly called on %s", loopVol.Mount)
	}

	// Stats and metrics must surface self_fenced condition, and republish must be refused.
	stats, err := node.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: nbdResp.GetVolume().GetVolumeId(), VolumePath: tNBD})
	if err != nil || !stats.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("expected Abnormal stats for self-fenced volume, got %+v, %v", stats, err)
	}
	snap := node.MetricSnapshot()
	if snap.AbnormalByReason[reasonSelfFenced] != 2 {
		t.Fatalf("AbnormalByReason[self_fenced] = %d, want 2", snap.AbnormalByReason[reasonSelfFenced])
	}
	_, repubErr := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         nbdResp.GetVolume().GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "t-nbd-2"),
		VolumeCapability: rwCap,
		VolumeContext:    nbdResp.GetVolume().GetVolumeContext(),
	})
	if status.Code(repubErr) != codes.FailedPrecondition {
		t.Fatalf("republish on self-fenced volume = %v, want FailedPrecondition", repubErr)
	}
}

// TestSoftDeleteTrashRetentionAndRestore verifies TrashRetention soft-delete,
// InspectPools trash reporting, RestoreTrashEntry recovery, and CleanPoolTrash.
func TestSoftDeleteTrashRetentionAndRestore(t *testing.T) {
	e := newEnv(t)
	e.ctrl.TrashRetention = 24 * time.Hour

	vol, _ := e.create("pvc-trash-1", 0, nil)
	if _, err := e.ctrl.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("DeleteVolume to trash: %v", err)
	}
	if _, err := os.Stat(volumeDir(e.pool, "pvc-trash-1")); !os.IsNotExist(err) {
		t.Fatal("volume dir should be moved out of canonical path")
	}

	reports, err := InspectPools(e.pools, DefaultLeaseTTL, true, e.clockNow())
	if err != nil || len(reports) != 1 || len(reports[0].Trash) != 1 {
		t.Fatalf("expected 1 trash entry in InspectPools, got %+v, %v", reports, err)
	}
	entry := reports[0].Trash[0]
	if entry.VolumeName != "pvc-trash-1" {
		t.Fatalf("unexpected trash entry: %+v", entry)
	}

	// CleanPoolTrash before retention expires must keep the entry.
	if n, err := CleanPoolTrash(e.pool, 24*time.Hour, e.clockNow().Add(time.Hour)); err != nil || n != 0 {
		t.Fatalf("premature trash purge: n=%d err=%v", n, err)
	}

	// RestoreTrashEntry recovers the volume back to its canonical path.
	restored, err := RestoreTrashEntry(e.pool, entry.EntryName)
	if err != nil || restored.String() != vol.GetVolumeId() {
		t.Fatalf("RestoreTrashEntry = %v, %v", restored, err)
	}
	if _, err := os.Stat(imagePath(e.pool, "pvc-trash-1")); err != nil {
		t.Fatalf("restored disk.img missing: %v", err)
	}

	// Delete again and advance past retention: CleanPoolTrash purges permanently.
	if _, err := e.ctrl.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
	if n, err := CleanPoolTrash(e.pool, 24*time.Hour, e.clockNow().Add(25*time.Hour)); err != nil || n != 1 {
		t.Fatalf("expired trash purge: n=%d err=%v", n, err)
	}
}

// TestPreallocateVolumeCreateAndExpand verifies thick-provisioned volume
// metadata persistence, reserve floor validation, and expansion.
func TestPreallocateVolumeCreateAndExpand(t *testing.T) {
	e := newEnv(t)
	e.ctrl.PoolReservePercent = 10
	resp, err := e.ctrl.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-prealloc",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamPreallocate: strTrue},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := resp.GetVolume()

	meta, err := readJSON[volumeMeta](volumeMetaPath(e.pool, "pvc-prealloc"))
	if err != nil || !meta.Preallocate {
		t.Fatalf("expected Preallocate=true in volume.json, got %+v, %v", meta, err)
	}
	if vol.GetVolumeContext()[ParamPreallocate] != strTrue {
		t.Fatalf("expected preallocate=true in volume context, got %v", vol.GetVolumeContext())
	}
	if _, err := e.ctrl.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      vol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize + sizeAlign},
	}); err != nil {
		t.Fatalf("ControllerExpandVolume preallocated: %v", err)
	}
}

// TestSnapshotDeleteFencedDuringRestore verifies DeleteSnapshot refuses to
// remove a file snapshot while a shared OFD lock is held on its disk.img.
func TestSnapshotDeleteFencedDuringRestore(t *testing.T) {
	e := newEnv(t)
	vol, _ := e.create("pvc-snap-src", 0, nil)
	snap, err := e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-in-use",
		SourceVolumeId: vol.GetVolumeId(),
	})
	if err != nil {
		t.Fatal(err)
	}
	sid, _ := ParseSnapshotID(snap.GetSnapshot().GetSnapshotId())
	f, err := os.OpenFile(snapshotImagePath(e.pool, sid), os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockFile(f, false); err != nil {
		t.Fatal(err)
	}
	_, delErr := e.ctrl.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: snap.GetSnapshot().GetSnapshotId()})
	_ = f.Close()
	if status.Code(delErr) != codes.FailedPrecondition {
		t.Fatalf("DeleteSnapshot while locked = %v, want codes.FailedPrecondition", delErr)
	}
	if _, err := e.ctrl.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: snap.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatalf("DeleteSnapshot after unlock failed: %v", err)
	}
}

const testBootID1 = "boot-1"

// TestSharedFSServerClockResistsClientSkew verifies that leaseAliveWithClock
// evaluates node-lease freshness against shared filesystem mtime rather than
// trusting severely skewed client wall clocks.
func TestSharedFSServerClockResistsClientSkew(t *testing.T) {
	dir := t.TempDir()
	// Node A's local clock is 2 hours behind, yet it JUST renewed .nodes/node-a.lease.
	if err := writeNodeLease(dir, &NodeLease{
		Node:      testNodeA,
		BootID:    testBootID1,
		Heartbeat: time.Now().Add(-2 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	claim := &Lease{
		Node:      testNodeA,
		BootID:    testBootID1,
		Heartbeat: time.Now().Add(-2 * time.Hour),
	}
	if !leaseAliveWithClock(dir, claim, time.Now(), DefaultLeaseTTL, nil, true) {
		t.Fatal("freshly renewed node lease must be treated as alive despite -2h client clock skew")
	}

	// Now age the node lease file mtime past TTL while giving its JSON a +2h future timestamp.
	if err := writeNodeLease(dir, &NodeLease{
		Node:      testNodeA,
		BootID:    testBootID1,
		Heartbeat: time.Now().Add(2 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-2 * DefaultLeaseTTL)
	if err := os.Chtimes(nodeLeasePath(dir, testNodeA), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if leaseAliveWithClock(dir, claim, time.Now(), DefaultLeaseTTL, nil, true) {
		t.Fatal("stale node lease file mtime must expire despite +2h skewed future JSON timestamp")
	}
}

// TestXFSForcedShutdownAndNodeHealthy verifies XFS forced shutdown detection
// in NodeGetVolumeStats/MetricSnapshot and NodeServer.Healthy NBD checks.
func TestXFSForcedShutdownAndNodeHealthy(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &featureRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	xfsCap := makeMountCap(string(FSTypeXFS), nil, false)
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "xfs-shut",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamFsType:    string(FSTypeXFS),
			ParamIOBackend: string(IOBackendNBD),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	host := newBlockingTrimNBDHost()
	close(host.trimRelease)
	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		Host:               host,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	target := filepath.Join(t.TempDir(), "xfs-t")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         resp.GetVolume().GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: xfsCap,
		VolumeContext:    resp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}

	if err := node.Healthy(); err != nil {
		t.Fatalf("Healthy() = %v, want nil", err)
	}

	// Simulate XFS forced shutdown (EIO on CheckFSHealth).
	host.sfMu.Lock()
	host.fsHealthErr = syscall.EIO
	host.sfMu.Unlock()

	stats, err := node.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId:   resp.GetVolume().GetVolumeId(),
		VolumePath: target,
	})
	if err != nil || !stats.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("expected Abnormal stats on XFS forced shutdown, got %+v, %v", stats, err)
	}
	snap := node.MetricSnapshot()
	if snap.AbnormalByReason[reasonFSShutdown] != 1 {
		t.Fatalf("AbnormalByReason[fs_shutdown] = %d, want 1", snap.AbnormalByReason[reasonFSShutdown])
	}

	// Simulate NBD backend becoming unavailable with active NBD volume.
	host.nbdAvailErr = nbddev.ErrNBDUnavailable
	if err := node.Healthy(); err == nil {
		t.Fatal("Healthy() should fail when NBD becomes unavailable with active NBD volumes")
	}
}
