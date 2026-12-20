//go:build linux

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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

// TestE2EHardeningInvalidInputsAndCLIGuards verifies all newly hardened negative
// contracts over real gRPC and the compiled loop-csi binary:
//   - unsafe ext4 mountOptions (barrier=0, nobarrier, data=writeback) rejected
//   - invalid writeCoalesce / preallocate / allowUnfrozenLiveCopy / ioBackend rejected
//   - invalid CLI flags (leaseTTL <= nbdDeadConnTimeout, negative trash/budget,
//     traversal --restore-trash, relative pool-mounter paths) rejected with non-zero exit
//   - live raw-block snapshot/clone fails closed by default (zero leaked dirs)
//     and succeeds with intact data when allowUnfrozenLiveCopy=true
func TestE2EHardeningInvalidInputsAndCLIGuards(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	bin := buildLoopCSIBinary(t)

	verifyUnsafeMountOptionsAndParamsRejected(t, c)
	verifyInvalidCLIFlagsRejected(t, bin, c.pool.Path)
	verifyLiveBlockFailClosedAndOptIn(t, c)

	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyUnsafeMountOptionsAndParamsRejected(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	for _, flag := range []string{"barrier=0", "nobarrier", "data=writeback"} {
		capWithFlag := e2eMountCap(string(FSTypeExt4), []string{flag}, false)
		_, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               "pvc-unsafe-" + strings.ReplaceAll(flag, "=", "-"),
			VolumeCapabilities: []*csi.VolumeCapability{capWithFlag},
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			Parameters:         map[string]string{ParamPool: testPoolE2E},
		})
		wantCode(t, err, codes.InvalidArgument, "CreateVolume unsafe mount option "+flag)
	}

	for _, tc := range []struct {
		name   string
		params map[string]string
	}{
		{"invalid writeCoalesce", map[string]string{ParamPool: testPoolE2E, ParamWriteCoalesce: "bogus"}},
		{"invalid preallocate", map[string]string{ParamPool: testPoolE2E, ParamPreallocate: "maybe"}},
		{"invalid allowUnfrozenLiveCopy", map[string]string{ParamPool: testPoolE2E, ParamAllowUnfrozenLiveCopy: "nope"}},
		{"invalid ioBackend", map[string]string{ParamPool: testPoolE2E, ParamIOBackend: "scsi"}},
	} {
		_, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               "pvc-bad-" + strings.ReplaceAll(tc.name, " ", "-"),
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			Parameters:         tc.params,
		})
		wantCode(t, err, codes.InvalidArgument, "CreateVolume "+tc.name)
	}

	_, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-bad-unfrozen-flag",
		SourceVolumeId: testPoolE2E + "/missing",
		Parameters:     map[string]string{ParamAllowUnfrozenLiveCopy: "not-a-bool"},
	})
	wantCode(t, err, codes.InvalidArgument, "CreateSnapshot invalid allowUnfrozenLiveCopy")
}

func verifyInvalidCLIFlagsRejected(t *testing.T, bin, poolDir string) {
	t.Helper()
	const flagAllowUnshared = "--allow-unshared-pools"
	poolArg := testPoolE2E + "=" + poolDir
	badCLI := []struct {
		name string
		args []string
	}{
		{
			name: "lease-ttl <= nbd-dead-conn-timeout",
			args: []string{
				"--mode=node", "--node-id=n1", "--pool=" + poolArg, flagAllowUnshared,
				"--lease-interval=5s", "--lease-ttl=30s", "--nbd-dead-conn-timeout=60s",
			},
		},
		{
			name: "negative trash-retention",
			args: []string{
				"--mode=controller", "--pool=" + poolArg, flagAllowUnshared,
				"--trash-retention=-1s",
			},
		},
		{
			name: "negative nbd-coalesce-memory-limit",
			args: []string{
				"--mode=node", "--node-id=n1", "--pool=" + poolArg, flagAllowUnshared,
				"--nbd-coalesce-memory-limit=-1Mi",
			},
		},
		{
			name: "traversal restore-trash",
			args: []string{
				"inspect", flagAllowUnshared, "--pool=" + poolArg,
				"--restore-trash", "../escape",
			},
		},
		{
			name: "relative pool-mounter source",
			args: []string{
				"pool-mounter", "--pool=gpfs", "--source=rel/path", "--target=/tmp/pm-bad",
			},
		},
	}
	for _, tc := range badCLI {
		out, err := exec.Command(bin, tc.args...).CombinedOutput()
		if err == nil {
			t.Errorf("CLI case %q unexpectedly succeeded (output:\n%s)", tc.name, out)
		}
	}
}

func verifyLiveBlockFailClosedAndOptIn(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	blkCap := e2eBlockCap(false)
	blkVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-live-blk-guard", blkCap, map[string]string{
		ParamPool:       testPoolE2E,
		ParamVolumeMode: string(VolModeBlock),
	})
	tp := c.target("live-blk")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: blkVol.GetVolumeId(), TargetPath: tp, VolumeCapability: blkCap, VolumeContext: blkVol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	pattern := make1(8192)
	writeBlockPattern(t, tp, pattern)

	// Default fail-closed: live snapshot and live clone of mounted raw block volume refused.
	_, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-live-blk-refused", SourceVolumeId: blkVol.GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue, ParamSnapshotStrategy: string(StrategyCopy)},
	})
	wantCode(t, err, codes.FailedPrecondition, "live raw block snapshot without allowUnfrozenLiveCopy")
	_, err = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-live-blk-clone-refused", VolumeCapabilities: []*csi.VolumeCapability{blkCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamVolumeMode: string(VolModeBlock), ParamAllowLiveClone: strTrue, ParamCloneStrategy: string(StrategyCopy)},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: blkVol.GetVolumeId()},
		}},
	})
	wantCode(t, err, codes.FailedPrecondition, "live raw block clone without allowUnfrozenLiveCopy")

	// Explicit opt-in allowUnfrozenLiveCopy=true succeeds and preserves block payload.
	snapOK, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-live-blk-optin", SourceVolumeId: blkVol.GetVolumeId(),
		Parameters: map[string]string{
			ParamAllowLiveCopy:         strTrue,
			ParamAllowUnfrozenLiveCopy: strTrue,
			ParamSnapshotStrategy:      string(StrategyCopy),
		},
	})
	if err != nil {
		t.Fatalf("live raw block snapshot with allowUnfrozenLiveCopy=true: %v", err)
	}
	cloneOK, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-live-blk-clone-optin", VolumeCapabilities: []*csi.VolumeCapability{blkCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters: map[string]string{
			ParamPool:                  testPoolE2E,
			ParamVolumeMode:            string(VolModeBlock),
			ParamAllowLiveClone:        strTrue,
			ParamAllowUnfrozenLiveCopy: strTrue,
			ParamCloneStrategy:         string(StrategyCopy),
		},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: blkVol.GetVolumeId()},
		}},
	})
	if err != nil {
		t.Fatalf("live raw block clone with allowUnfrozenLiveCopy=true: %v", err)
	}
	tClone := c.target("live-blk-clone")
	if _, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: cloneOK.GetVolume().GetVolumeId(), TargetPath: tClone, VolumeCapability: blkCap, VolumeContext: cloneOK.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := readBlockPattern(t, tClone, len(pattern)); !bytes.Equal(got, pattern) {
		t.Fatal("live raw block opt-in clone payload mismatch")
	}

	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: cloneOK.GetVolume().GetVolumeId(), TargetPath: tClone}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: blkVol.GetVolumeId(), TargetPath: tp}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapOK.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{cloneOK.GetVolume().GetVolumeId(), blkVol.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestE2ESnapshotLockMetaLockAndMultiControllerGC verifies the three new
// cross-operation concurrency locks on real Linux OFD locks:
//  1. Shared/exclusive OFD lock between snapshot restore and DeleteSnapshot
//  2. Per-volume .meta.lock across concurrent ExpandVolume and ModifyVolume
//  3. Multi-controller .gc.lock leader election cleaning staging, trash, and orphan ephemerals
func TestE2ESnapshotLockMetaLockAndMultiControllerGC(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:         e2eCustomDriver,
		allowUnshared:      true,
		copyBandwidthLimit: 8 << 20, // 8 MiB/s so 16 MiB restore runs ~2s for concurrent delete contention
		trashRetention:     time.Hour,
	})
	verifySnapshotRestoreVsDeleteLock(t, c)
	verifyConcurrentExpandAndModifyMetaLock(t, c)
	verifyMultiControllerConcurrentGC(t, c)
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifySnapshotRestoreVsDeleteLock(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	src := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-snaplock-src", rwCap, map[string]string{ParamPool: testPoolE2E})
	tp := c.target("snaplock-seed")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: src.GetVolumeId(), TargetPath: tp, VolumeCapability: rwCap, VolumeContext: src.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	payload := make1(16 << 20)
	if err := os.WriteFile(filepath.Join(tp, "big.bin"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: src.GetVolumeId(), TargetPath: tp}); err != nil {
		t.Fatal(err)
	}

	snapResp, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-lock-e2e", SourceVolumeId: src.GetVolumeId(),
		Parameters: map[string]string{ParamSnapshotStrategy: string(StrategyCopy)},
	})
	if err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	snapID := snapResp.GetSnapshot().GetSnapshotId()

	// Start throttled restore (holds shared OFD lock on snapshot disk.img).
	snapImg := snapshotImagePath(c.pool, SnapshotID{Pool: testPoolE2E, Name: "snap-lock-e2e"})
	var restoreResp *csi.CreateVolumeResponse
	var restoreErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		restoreResp, restoreErr = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name: "pvc-snaplock-restored", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			Parameters:    map[string]string{ParamPool: testPoolE2E},
			VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID},
			}},
		})
	})

	// Deterministically wait until the restore goroutine acquires its shared OFD
	// lock on snapImg before attempting DeleteSnapshot, avoiding any startup race.
	lockedByRestore := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if held, _, pErr := probeLock(snapImg); pErr == nil && held {
			lockedByRestore = true
			break
		}
	}
	if !lockedByRestore {
		wg.Wait()
		t.Fatalf("restore never held observable OFD lock on %s (restoreErr=%v)", snapImg, restoreErr)
	}
	// Use a peer ControllerServer (simulating an HA second controller replica)
	// so DeleteSnapshot bypasses c.ctrlSrv's in-process snapLock and directly
	// hits the cross-process kernel OFD F_RDLCK/F_WRLCK conflict.
	peerCtrl := &ControllerServer{
		DriverName:         e2eCustomDriver,
		Pools:              c.pools,
		LeaseTTL:           DefaultLeaseTTL,
		Log:                testr.New(t).WithName("controller-snap-peer"),
		AllowUnsharedPools: true,
	}
	_, delErr := peerCtrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID})
	wantCode(t, delErr, codes.FailedPrecondition, "peer controller DeleteSnapshot during active restore")
	wg.Wait()
	if restoreErr != nil {
		t.Fatalf("throttled restore failed: %v", restoreErr)
	}

	// Verify restored data is intact and DeleteSnapshot now succeeds cleanly.
	tRes := c.target("snaplock-verify")
	if _, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: restoreResp.GetVolume().GetVolumeId(), TargetPath: tRes, VolumeCapability: rwCap, VolumeContext: restoreResp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(tRes, "big.bin")); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("restored payload mismatch: err=%v len=%d", err, len(got))
	}
	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: restoreResp.GetVolume().GetVolumeId(), TargetPath: tRes}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID}); err != nil {
		t.Fatalf("DeleteSnapshot after restore completed: %v", err)
	}
	// Cleanly remove the two test volumes without trash retention interfering.
	c.ctrlSrv.TrashRetention = 0
	for _, id := range []string{restoreResp.GetVolume().GetVolumeId(), src.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
	c.ctrlSrv.TrashRetention = time.Hour
}

func verifyConcurrentExpandAndModifyMetaLock(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	vol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-metalock-race", rwCap, map[string]string{ParamPool: testPoolE2E})

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	// 4 concurrent attribute modifications + 4 concurrent monotonic expands.
	for i := range 4 {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			_, err := c.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
				VolumeId: vol.GetVolumeId(),
				MutableParameters: map[string]string{
					ParamTrimMinLength: fmt.Sprintf("%d", (1+idx)<<20),
					ParamTrimInterval:  fmt.Sprintf("%dm", 5+idx),
				},
			})
			if err != nil {
				errs <- fmt.Errorf("modify[%d]: %w", idx, err)
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			sz := int64(2+idx) << 30
			_, err := c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
				VolumeId:      vol.GetVolumeId(),
				CapacityRange: &csi.CapacityRange{RequiredBytes: sz},
			})
			if err != nil {
				errs <- fmt.Errorf("expand[%d]: %w", idx, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Verify both volume.json and attrs.json are valid, uncorrupted JSON with final capacity 5 GiB.
	vDir := volumeDir(c.pool, "pvc-metalock-race")
	metaBytes, err := os.ReadFile(filepath.Join(vDir, VolumeMetaName))
	if err != nil {
		t.Fatal(err)
	}
	var meta volumeMeta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatalf("volume.json corrupted after concurrent meta writes: %v", err)
	}
	if meta.CapacityBytes != 5<<30 {
		t.Fatalf("volume.json capacity = %d, want %d", meta.CapacityBytes, int64(5<<30))
	}
	attrsBytes, err := os.ReadFile(filepath.Join(vDir, AttrsFileName))
	if err != nil {
		t.Fatal(err)
	}
	var attrs VolumeAttrs
	if err := json.Unmarshal(attrsBytes, &attrs); err != nil {
		t.Fatalf("attrs.json corrupted after concurrent meta writes: %v", err)
	}

	c.ctrlSrv.TrashRetention = 0
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
	c.ctrlSrv.TrashRetention = time.Hour
}

func verifyMultiControllerConcurrentGC(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx

	// Create 1 active volume (must survive) and 1 soft-deleted volume (to be aged into expired trash).
	liveVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-gc-live", rwCap, map[string]string{ParamPool: testPoolE2E})
	delVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-gc-trashed", rwCap, map[string]string{ParamPool: testPoolE2E})
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: delVol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}

	oldTS := time.Now().Add(-3 * time.Hour)
	// Age trash entry by rewriting its <unixSec> deletion timestamp prefix.
	trashEntries, err := ListPoolTrash(c.pool)
	if err != nil || len(trashEntries) != 1 {
		t.Fatalf("ListPoolTrash = %+v, %v; want 1", trashEntries, err)
	}
	origTrashPath := filepath.Join(trashDir(c.pool.Path), trashEntries[0].EntryName)
	_, rest, _ := strings.Cut(trashEntries[0].EntryName, "-")
	agedTrashName := fmt.Sprintf("%d-%s", oldTS.Unix(), rest)
	trashPath := filepath.Join(trashDir(c.pool.Path), agedTrashName)
	if err := os.Rename(origTrashPath, trashPath); err != nil {
		t.Fatal(err)
	}

	// Seed an expired .staging temp file and an abandoned ephemeral directory.
	staging := filepath.Join(c.pool.Path, StagingDir)
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	staleTmp := filepath.Join(staging, ".disk.img.creating-gc-race")
	if err := os.WriteFile(staleTmp, []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(staleTmp, oldTS, oldTS)

	abandonedEph := ephemeralVolumeDir(c.pool, "csi-gc-race-orphan")
	if err := os.MkdirAll(abandonedEph, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(abandonedEph, ImageName), make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(filepath.Join(abandonedEph, ImageName), oldTS, oldTS)
	_ = os.Chtimes(abandonedEph, oldTS, oldTS)

	// Run two independent ControllerServer instances concurrently against the same pool.
	c.ctrlSrv.OrphanMinAge = time.Hour
	c.ctrlSrv.OrphanEphemeralGrace = time.Hour
	ctrl2 := &ControllerServer{
		DriverName:           e2eCustomDriver,
		Pools:                c.pools,
		LeaseTTL:             DefaultLeaseTTL,
		OrphanMinAge:         time.Hour,
		OrphanEphemeralGrace: time.Hour,
		TrashRetention:       time.Hour,
		Log:                  testr.New(t).WithName("controller-peer"),
		AllowUnsharedPools:   true,
	}
	now := time.Now()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.ctrlSrv.gcPool(c.pool, time.Hour, now) }()
	go func() { defer wg.Done(); ctrl2.gcPool(c.pool, time.Hour, now) }()
	wg.Wait()

	// All 3 expired artifacts must be gone; the active volume must remain intact.
	for _, gone := range []string{trashPath, staleTmp, abandonedEph} {
		if _, err := os.Lstat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("multi-controller GC did not clean %s: %v", gone, err)
		}
	}
	if _, err := os.Stat(imagePath(c.pool, "pvc-gc-live")); err != nil {
		t.Fatalf("multi-controller GC harmed active volume: %v", err)
	}

	c.ctrlSrv.TrashRetention = 0
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: liveVol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
}

// TestE2ELUKSInitMarkerPreventsDestructiveReformat verifies on a real Linux
// kernel with real cryptsetup/dm-crypt that once an encrypted ext4 volume has
// been initialized (.fs.initialized written), corrupting its inner primary
// superblock causes NodePublishVolume to fail closed with codes.DataLoss rather
// than destructively re-running mkfs, and leaves zero leaked mappers/loops/mounts.
func TestE2ELUKSInitMarkerPreventsDestructiveReformat(t *testing.T) {
	if _, err := exec.LookPath(cmdCryptset); err != nil {
		t.Skip("cryptsetup not installed")
	}
	if _, err := os.Stat("/dev/mapper/control"); err != nil {
		t.Skip("/dev/mapper/control unavailable")
	}
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	ctx := c.ctx
	secrets := map[string]string{e2eSecretKey: testCryptPassphrase}

	vol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-luks-init-guard", rwCap, map[string]string{
		ParamPool:      testPoolE2E,
		ParamEncrypted: strTrue,
	})
	tp1 := c.target("luks-guard-1")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp1, VolumeCapability: rwCap,
		VolumeContext: vol.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		if isDMCryptUnsupported(err) {
			_, _ = c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()})
			t.Skipf("dm-crypt unavailable in container kernel: %v", err)
		}
		t.Fatalf("initial publish encrypted volume: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tp1, "precious.txt"), []byte("must-never-reformat"), 0o600); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	marker := filepath.Join(volumeDir(c.pool, "pvc-luks-init-guard"), FSInitMarkerName)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected %s marker after encrypted volume initialization: %v", marker, err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp1,
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate inner superblock corruption while keeping the outer LUKS2 header valid.
	corruptInnerSuperblockInLUKS(t, imagePath(c.pool, "pvc-luks-init-guard"), testCryptPassphrase)

	// Re-publishing MUST fail closed with DataLoss rather than calling mkfs.ext4.
	tp2 := c.target("luks-guard-2")
	_, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp2, VolumeCapability: rwCap,
		VolumeContext: vol.GetVolumeContext(), Secrets: secrets,
	})
	wantCode(t, err, codes.DataLoss, "corrupted initialized encrypted volume must refuse destructive mkfs")

	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
	mapperPrefix := fmt.Sprintf("loop-csi-%s-", shortDriverHash(e2eCustomDriver))
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, mapperPrefix)
}

func corruptInnerSuperblockInLUKS(t *testing.T, imgPath, passphrase string) {
	t.Helper()
	f, err := os.OpenFile(imgPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	dev, devFile, err := loopdev.AttachFile(f, loopdev.Options{DirectIO: loopdev.DirectIOOff})
	_ = f.Close()
	if err != nil {
		t.Fatalf("attach loop for LUKS corruption: %v", err)
	}
	defer func() {
		_ = loopdev.Detach(dev.Path)
		_ = devFile.Close()
	}()

	const tmpMapper = "loop-csi-e2e-corrupt-sb"
	openCmd := exec.Command(cmdCryptset, "open", "--type", "luks2", "--key-file", "-", dev.Path, tmpMapper)
	openCmd.Stdin = strings.NewReader(passphrase)
	if out, err := openCmd.CombinedOutput(); err != nil {
		t.Fatalf("cryptsetup open: %v\n%s", err, out)
	}
	defer func() { _ = exec.Command(cmdCryptset, "close", tmpMapper).Run() }()

	mf, err := os.OpenFile(filepath.Join("/dev/mapper", tmpMapper), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mf.WriteAt(make([]byte, sbSize), sbOffset); err != nil {
		_ = mf.Close()
		t.Fatal(err)
	}
	if err := mf.Sync(); err != nil {
		_ = mf.Close()
		t.Fatal(err)
	}
	_ = mf.Close()
}

// TestE2ESelfFencingAndServerClockSkew verifies real-kernel active self-fencing:
//   - Bind-mounting <pool>/.nodes read-only (MS_RDONLY, enforced even for root)
//     forces sustained lease renewal failure on nodeA.
//   - nodeA automatically remounts its active ext4 RW volume read-only before
//     LeaseTTL expires (subsequent writes fail with EROFS), reports Abnormal
//     "self-fenced" via NodeGetVolumeStats, and exposes
//     loop_csi_node_abnormal_volumes{reason="self_fenced"} 1 in /metrics.
//   - Also validates shared-FS server-clock resistance to extreme client NTP skew.
func TestE2ESelfFencingAndServerClockSkew(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
		leaseInterval: 100 * time.Millisecond,
		leaseTTL:      900 * time.Millisecond,
		selfFence:     true,
	})
	ctx := c.ctx

	vol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-selffence-e2e", rwCap, map[string]string{ParamPool: testPoolE2E})
	tp := c.target("selffence-mnt")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish volume for self-fence: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tp, "before.txt"), []byte("writable-before-fence"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Ensure .nodes directory exists and bind-mount it MS_RDONLY so even root gets EROFS on renewal.
	nd := nodesDir(c.pool.Path)
	if err := os.MkdirAll(nd, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(nd, nd, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind-mount .nodes: %v", err)
	}
	nodesUnmounted := false
	unmountNodes := func() {
		if !nodesUnmounted {
			_ = unix.Unmount(nd, unix.MNT_DETACH)
			nodesUnmounted = true
		}
	}
	t.Cleanup(unmountNodes)
	if err := unix.Mount("", nd, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		t.Fatalf("remount .nodes MS_RDONLY: %v", err)
	}

	// Wait for nodeA to trigger active self-fencing and report abnormal stats.
	fenced := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		st, err := c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
			VolumeId: vol.GetVolumeId(), VolumePath: tp,
		})
		if err == nil && st.GetVolumeCondition().GetAbnormal() &&
			strings.Contains(st.GetVolumeCondition().GetMessage(), "self-fenced") {
			fenced = true
			break
		}
	}
	if !fenced {
		t.Fatal("nodeA did not self-fence volume after sustained lease renewal failures")
	}

	// Verify real kernel mount rejects writes with EROFS.
	if wErr := os.WriteFile(filepath.Join(tp, "blocked.txt"), []byte("split-brain"), 0o644); !errors.Is(wErr, syscall.EROFS) {
		t.Fatalf("expected EROFS write error on self-fenced mount, got %v", wErr)
	}

	// Verify Prometheus metrics expose self_fenced abnormal volume and renewal failures.
	metricsBody := waitForHTTP200(t, c.nodeMetric+"/metrics", 5*time.Second)
	if !strings.Contains(metricsBody, `loop_csi_node_abnormal_volumes{reason="self_fenced"} 1`) {
		t.Errorf("node /metrics missing self_fenced abnormal gauge:\n%s", metricsBody)
	}
	if !strings.Contains(metricsBody, "loop_csi_lease_renewal_failures_total") {
		t.Errorf("node /metrics missing lease renewal failures counter")
	}

	// Restore .nodes writability, cleanly unpublish & delete, and verify server-clock skew handling.
	unmountNodes()
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp,
	}); err != nil {
		t.Fatalf("unpublish after self-fence: %v", err)
	}
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}

	// Server-clock skew verification on the real pool filesystem.
	if err := writeNodeLease(c.pool.Path, &NodeLease{
		Node:      "skew-node",
		BootID:    "boot-skew-1",
		Heartbeat: time.Now().Add(-3 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	skewClaim := &Lease{Node: "skew-node", BootID: "boot-skew-1", Heartbeat: time.Now().Add(-3 * time.Hour)}
	if !leaseAliveWithClock(c.pool.Path, skewClaim, time.Now(), DefaultLeaseTTL, nil, true) {
		t.Fatal("fresh mtime lease must be alive despite -3h client clock skew")
	}
	expiredTS := time.Now().Add(-2 * DefaultLeaseTTL)
	if err := os.Chtimes(nodeLeasePath(c.pool.Path, "skew-node"), expiredTS, expiredTS); err != nil {
		t.Fatal(err)
	}
	if leaseAliveWithClock(c.pool.Path, skewClaim, time.Now(), DefaultLeaseTTL, nil, true) {
		t.Fatal("expired mtime lease must not be alive")
	}
	_ = os.Remove(nodeLeasePath(c.pool.Path, "skew-node"))

	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

// TestE2EMultiVolumeSIGKILLConcurrentRecoveryAndGracefulStop spawns real
// compiled loop-csi controller and node subprocesses, publishes 4 diverse
// volumes concurrently on node-a (ext4 + trimInterval, xfs/ext4, raw block,
// raw RO), SIGKILLs node-a, confirms cross-node fencing on all 4, restarts
// node-a to exercise concurrent recoverAll(), verifies swift SIGTERM graceful
// shutdown, and tears down cleanly with zero leaks.
func TestE2EMultiVolumeSIGKILLConcurrentRecoveryAndGracefulStop(t *testing.T) {
	env := startCrashSubprocessEnv(t)
	ctx := context.Background()
	blkCap := e2eBlockCap(false)

	vExt4 := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-multi-rec-ext4", rwCap, map[string]string{
		ParamPool:         testPoolE2E,
		ParamTrimInterval: "1m",
	})
	secondFS := string(FSTypeExt4)
	if _, err := exec.LookPath(cmdMkfsXFS); err == nil {
		secondFS = string(FSTypeXFS)
	}
	cap2 := e2eMountCap(secondFS, nil, false)
	vSecond := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-multi-rec-fs2", cap2, map[string]string{
		ParamPool:   testPoolE2E,
		ParamFsType: secondFS,
	})
	vBlk := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-multi-rec-blk", blkCap, map[string]string{
		ParamPool:       testPoolE2E,
		ParamVolumeMode: string(VolModeBlock),
	})
	vRaw := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-multi-rec-raw", rwCap, map[string]string{
		ParamPool:         testPoolE2E,
		ParamReadOnlyMode: string(ReadOnlyRaw),
	})

	// Seed vRaw before read-only publish.
	tRawSeed := filepath.Join(env.targetRoot, "raw-seed")
	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vRaw.GetVolumeId(), TargetPath: tRawSeed, VolumeCapability: rwCap, VolumeContext: vRaw.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tRawSeed, "raw.txt"), []byte("multi-rec-raw\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := env.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vRaw.GetVolumeId(), TargetPath: tRawSeed}); err != nil {
		t.Fatal(err)
	}

	tExt4 := filepath.Join(env.targetRoot, "m-ext4")
	tFS2 := filepath.Join(env.targetRoot, "m-fs2")
	tBlk := filepath.Join(env.targetRoot, "m-blk")
	tRaw := filepath.Join(env.targetRoot, "m-raw")
	roCap := e2eMountCap(string(FSTypeExt4), nil, true)

	for _, p := range []struct {
		v  *csi.Volume
		tp string
		vc *csi.VolumeCapability
		ro bool
	}{
		{vExt4, tExt4, rwCap, false},
		{vSecond, tFS2, cap2, false},
		{vBlk, tBlk, blkCap, false},
		{vRaw, tRaw, roCap, true},
	} {
		if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: p.v.GetVolumeId(), TargetPath: p.tp, VolumeCapability: p.vc, Readonly: p.ro, VolumeContext: p.v.GetVolumeContext(),
		}); err != nil {
			t.Fatalf("publish %s: %v", p.v.GetVolumeId(), err)
		}
	}
	if err := os.WriteFile(filepath.Join(tExt4, "f.txt"), []byte("ext4-ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tFS2, "f.txt"), []byte("fs2-ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	blkData := make1(4096)
	writeBlockPattern(t, tBlk, blkData)

	// Hard SIGKILL node-a, verify all 4 remain fenced on node-b.
	env.nodeAProc.killHard()
	for _, fc := range []struct {
		name string
		v    *csi.Volume
		vc   *csi.VolumeCapability
	}{
		{"ext4", vExt4, rwCap},
		{"fs2", vSecond, cap2},
		{"blk", vBlk, blkCap},
		{"raw", vRaw, rwCap},
	} {
		_, err := env.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: fc.v.GetVolumeId(), TargetPath: filepath.Join(env.targetRoot, "fence-"+fc.name),
			VolumeCapability: fc.vc, VolumeContext: fc.v.GetVolumeContext(),
		})
		wantCode(t, err, codes.FailedPrecondition, "fenced during SIGKILL for "+fc.name)
	}

	// Restart node-a -> concurrent recoverAll() must recover all 4 volumes cleanly.
	env.nodeAProc.start()
	waitForCSIReady(t, env.nodeAID, 15*time.Second)

	for _, check := range []struct {
		id string
		tp string
	}{
		{vExt4.GetVolumeId(), tExt4},
		{vSecond.GetVolumeId(), tFS2},
		{vBlk.GetVolumeId(), tBlk},
		{vRaw.GetVolumeId(), tRaw},
	} {
		if st, err := env.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
			VolumeId: check.id, VolumePath: check.tp,
		}); err != nil || st.GetVolumeCondition().GetAbnormal() {
			t.Fatalf("post-SIGKILL recovery stats(%s) = %+v, %v", check.id, st, err)
		}
	}

	// Verify swift graceful SIGTERM shutdown (< 4s, not blocked by periodic trim goroutines).
	termStart := time.Now()
	env.nodeAProc.stopGraceful()
	if dur := time.Since(termStart); dur > 4*time.Second {
		t.Fatalf("graceful SIGTERM took %s (> 4s)", dur)
	}

	// Restart once more, verify all 4 payloads intact, unpublish & delete all 4.
	env.nodeAProc.start()
	waitForCSIReady(t, env.nodeAID, 15*time.Second)

	if got, err := os.ReadFile(filepath.Join(tExt4, "f.txt")); err != nil || string(got) != "ext4-ok" {
		t.Fatalf("ext4 data after SIGKILL+SIGTERM = %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(tFS2, "f.txt")); err != nil || string(got) != "fs2-ok" {
		t.Fatalf("fs2 data after SIGKILL+SIGTERM = %q, %v", got, err)
	}
	if got := readBlockPattern(t, tBlk, len(blkData)); !bytes.Equal(got, blkData) {
		t.Fatal("blk data corrupted after SIGKILL+SIGTERM")
	}
	for _, u := range []struct{ id, tp string }{
		{vExt4.GetVolumeId(), tExt4},
		{vSecond.GetVolumeId(), tFS2},
		{vBlk.GetVolumeId(), tBlk},
		{vRaw.GetVolumeId(), tRaw},
	} {
		if _, err := env.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: u.id, TargetPath: u.tp}); err != nil {
			t.Fatalf("unpublish %s: %v", u.id, err)
		}
	}
	for _, id := range []string{vExt4.GetVolumeId(), vSecond.GetVolumeId(), vBlk.GetVolumeId(), vRaw.GetVolumeId()} {
		if _, err := env.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume(%s): %v", id, err)
		}
	}
	assertZeroLeaks(t, []string{env.poolDir}, []string{env.stateA, env.stateB}, []string{env.targetRoot}, "")
}
