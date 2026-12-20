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
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr/testr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

// TestE2EInvalidInputAndSecurityBoundaries exercises negative CSI contracts,
// malformed/traversal inputs, parameter guards, cross-FS mismatches, unshared
// local pool refusal, symlink target rejection, and busy-volume delete fencing
// over real gRPC Unix domain sockets.
func TestE2EInvalidInputAndSecurityBoundaries(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	verifyControllerInvalidInputs(t, c)
	verifyVolumeAndNodeNegativeGuards(t, c)

	// Unshared local pool refused when AllowUnsharedPools=false (real Linux statfs guard).
	localDir := newE2EPoolDir(t, "local-refused")
	localPools, err := NewPools([]Pool{{Name: "local", Path: localDir}})
	if err != nil {
		t.Fatal(err)
	}
	strictCtrl := &ControllerServer{Pools: localPools, Log: testr.New(t), AllowUnsharedPools: false}
	_, err = strictCtrl.CreateVolume(c.ctx, &csi.CreateVolumeRequest{
		Name:               "pvc-on-local-disk",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:         map[string]string{ParamPool: "local"},
	})
	wantCode(t, err, codes.FailedPrecondition, "CreateVolume on unshared local ext4 pool")

	assertZeroLeaks(t, []string{c.pool.Path, localDir}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyControllerInvalidInputs(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	for _, tc := range []struct {
		name string
		req  *csi.CreateVolumeRequest
		code codes.Code
	}{
		{
			name: "empty name",
			req:  &csi.CreateVolumeRequest{VolumeCapabilities: []*csi.VolumeCapability{rwCap}, Parameters: map[string]string{ParamPool: testPoolE2E}},
			code: codes.InvalidArgument,
		},
		{
			name: "traversal name",
			req:  &csi.CreateVolumeRequest{Name: "../escape", VolumeCapabilities: []*csi.VolumeCapability{rwCap}, Parameters: map[string]string{ParamPool: testPoolE2E}},
			code: codes.InvalidArgument,
		},
		{
			name: "unknown parameter",
			req:  &csi.CreateVolumeRequest{Name: "pvc-bad-p", VolumeCapabilities: []*csi.VolumeCapability{rwCap}, Parameters: map[string]string{ParamPool: testPoolE2E, "directIo": "required"}},
			code: codes.InvalidArgument,
		},
		{
			name: "unknown pool",
			req:  &csi.CreateVolumeRequest{Name: "pvc-bad-pool", VolumeCapabilities: []*csi.VolumeCapability{rwCap}, Parameters: map[string]string{ParamPool: "nonexistent"}},
			code: codes.InvalidArgument,
		},
		{
			name: "invalid fsType",
			req:  &csi.CreateVolumeRequest{Name: "pvc-bad-fs", VolumeCapabilities: []*csi.VolumeCapability{rwCap}, Parameters: map[string]string{ParamPool: testPoolE2E, ParamFsType: "btrfs"}},
			code: codes.InvalidArgument,
		},
		{
			name: "limit smaller than required",
			req: &csi.CreateVolumeRequest{
				Name: "pvc-bad-cap", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30, LimitBytes: 1 << 30},
				Parameters:    map[string]string{ParamPool: testPoolE2E},
			},
			code: codes.OutOfRange,
		},
		{
			name: "missing snapshot source",
			req: &csi.CreateVolumeRequest{
				Name: "pvc-nosnap", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				Parameters: map[string]string{ParamPool: testPoolE2E},
				VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: testPoolE2E + "/snap/does-not-exist"},
				}},
			},
			code: codes.NotFound,
		},
		{
			name: "missing volume source",
			req: &csi.CreateVolumeRequest{
				Name: "pvc-novol", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				Parameters: map[string]string{ParamPool: testPoolE2E},
				VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
					Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: testPoolE2E + "/does-not-exist"},
				}},
			},
			code: codes.NotFound,
		},
	} {
		_, err := c.ctrl.CreateVolume(ctx, tc.req)
		wantCode(t, err, tc.code, "CreateVolume "+tc.name)
	}

	_, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{})
	wantCode(t, err, codes.InvalidArgument, "DeleteVolume empty ID")
	_, err = c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{})
	wantCode(t, err, codes.InvalidArgument, "DeleteSnapshot empty ID")
	_, err = c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{})
	wantCode(t, err, codes.InvalidArgument, "ControllerExpandVolume empty ID")
	_, err = c.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{VolumeCapabilities: []*csi.VolumeCapability{rwCap}})
	wantCode(t, err, codes.InvalidArgument, "ValidateVolumeCapabilities empty ID")
	_, err = c.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: testPoolE2E + "/missing", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
	})
	wantCode(t, err, codes.NotFound, "ValidateVolumeCapabilities missing vol")
	_, err = c.ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{StartingToken: "not-a-valid-token"})
	wantCode(t, err, codes.Aborted, "ListVolumes bad token")
	_, err = c.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{StartingToken: "not-a-valid-token"})
	wantCode(t, err, codes.Aborted, "ListSnapshots bad token")
	_, err = c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "bad-snap-param", SourceVolumeId: testPoolE2E + "/missing", Parameters: map[string]string{"bogus": "1"},
	})
	wantCode(t, err, codes.InvalidArgument, "CreateSnapshot unknown param")
}

func verifyVolumeAndNodeNegativeGuards(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	vResp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-neg-base", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30}, Parameters: map[string]string{ParamPool: testPoolE2E},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := vResp.GetVolume()

	_, err = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-neg-base", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: 4 << 30}, Parameters: map[string]string{ParamPool: testPoolE2E},
	})
	wantCode(t, err, codes.AlreadyExists, "CreateVolume incompatible size")

	_, err = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-neg-xfs-clone", VolumeCapabilities: []*csi.VolumeCapability{e2eMountCap(string(FSTypeXFS), nil, false)},
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamFsType: string(FSTypeXFS)},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	wantCode(t, err, codes.InvalidArgument, "cross-FS clone ext4->xfs")

	// Shrink with explicit LimitBytes < current size must fail OutOfRange;
	// RequiredBytes <= current size with LimitBytes == 0 is idempotent OK.
	_, err = c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30, LimitBytes: 1 << 30},
	})
	wantCode(t, err, codes.OutOfRange, "ControllerExpandVolume shrink below current size")
	if noOpExp, noOpErr := c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30},
	}); noOpErr != nil || noOpExp.GetCapacityBytes() != 2<<30 {
		t.Fatalf("ControllerExpandVolume idempotent <= current size = %+v, %v", noOpExp, noOpErr)
	}

	_, err = c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: "", TargetPath: c.target("empty-id"), VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.InvalidArgument, "NodePublishVolume empty ID")
	_, err = c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: "relative/target", VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.InvalidArgument, "NodePublishVolume relative target")

	symTarget := c.target("symlink-target")
	if err := os.Symlink(t.TempDir(), symTarget); err != nil {
		t.Fatal(err)
	}
	_, err = c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: symTarget, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.InvalidArgument, "NodePublishVolume symlink target")
	_ = os.Remove(symTarget)

	_, err = c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId(), VolumePath: c.target("unpub")})
	wantCode(t, err, codes.NotFound, "NodeGetVolumeStats unpublished")
	_, err = c.nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: vol.GetVolumeId(), VolumePath: c.target("unpub")})
	wantCode(t, err, codes.NotFound, "NodeExpandVolume unpublished")

	tGood := c.target("neg-good")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tGood, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	unpublished := false
	t.Cleanup(func() {
		if !unpublished {
			_, _ = c.nodeA.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: tGood})
		}
	})
	_, err = c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()})
	wantCode(t, err, codes.FailedPrecondition, "DeleteVolume while published")

	wrongPath := t.TempDir()
	_, err = c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId(), VolumePath: wrongPath})
	wantCode(t, err, codes.NotFound, "NodeGetVolumeStats foreign volume_path")
	_, err = c.nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: vol.GetVolumeId(), VolumePath: wrongPath})
	wantCode(t, err, codes.NotFound, "NodeExpandVolume foreign volume_path")

	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: tGood}); err != nil {
		t.Fatal(err)
	}
	unpublished = true
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
}

// TestE2EConcurrencyAndRaces hammers real-kernel concurrency paths:
//   - parallel CreateVolume idempotency storm
//   - parallel cold-start template creation storm
//   - cross-node concurrent RW NodePublishVolume contention (strictly 1 winner)
//   - concurrent live snapshot + delete + stats contention
func TestE2EConcurrencyAndRaces(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:         e2eCustomDriver,
		allowUnshared:      true,
		imageTemplates:     true,
		freezePollInterval: 25 * time.Millisecond,
	})
	verifyConcurrentCreateIdempotency(t, c)
	verifyConcurrentTemplateColdStart(t, c)
	verifyCrossNodePublishAndSnapshotRaces(t, c)
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyConcurrentCreateIdempotency(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	const workers = 8
	var wg sync.WaitGroup
	ids := make([]string, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r, err := c.ctrl.CreateVolume(c.ctx, &csi.CreateVolumeRequest{
				Name: "pvc-race-idem", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize}, Parameters: map[string]string{ParamPool: testPoolE2E},
			})
			errs[idx] = err
			if r != nil {
				ids[idx] = r.GetVolume().GetVolumeId()
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent CreateVolume[%d]: %v", i, err)
		}
		if ids[i] != ids[0] || ids[i] == "" {
			t.Fatalf("concurrent CreateVolume[%d] id = %q, want %q", i, ids[i], ids[0])
		}
	}
	if _, err := c.ctrl.DeleteVolume(c.ctx, &csi.DeleteVolumeRequest{VolumeId: ids[0]}); err != nil {
		t.Fatal(err)
	}
}

func verifyConcurrentTemplateColdStart(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	const tplN = 6
	var wg sync.WaitGroup
	tplVols := make([]*csi.Volume, tplN)
	tplErrs := make([]error, tplN)
	for i := range tplN {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r, err := c.ctrl.CreateVolume(c.ctx, &csi.CreateVolumeRequest{
				Name: fmt.Sprintf("pvc-race-tpl-%d", idx), VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize}, Parameters: map[string]string{ParamPool: testPoolE2E},
			})
			tplErrs[idx] = err
			if r != nil {
				tplVols[idx] = r.GetVolume()
			}
		}(i)
	}
	wg.Wait()
	seenUUIDs := make(map[string]string, tplN)
	for i, err := range tplErrs {
		if err != nil {
			t.Fatalf("concurrent template CreateVolume[%d]: %v", i, err)
		}
		name := fmt.Sprintf("pvc-race-tpl-%d", i)
		u := ext4UUIDOf(t, imagePath(c.pool, name))
		if prev, dup := seenUUIDs[u]; dup {
			t.Fatalf("template race duplicate UUID %s between %s and %s", u, prev, name)
		}
		seenUUIDs[u] = name
	}
	for i, v := range tplVols {
		tp := c.target(fmt.Sprintf("tpl-mnt-%d", i))
		if _, err := c.nodeA.NodePublishVolume(c.ctx, &csi.NodePublishVolumeRequest{
			VolumeId: v.GetVolumeId(), TargetPath: tp, VolumeCapability: rwCap, VolumeContext: v.GetVolumeContext(),
		}); err != nil {
			t.Fatalf("publish tpl vol %d: %v", i, err)
		}
		if _, err := c.nodeA.NodeUnpublishVolume(c.ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: v.GetVolumeId(), TargetPath: tp}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ctrl.DeleteVolume(c.ctx, &csi.DeleteVolumeRequest{VolumeId: v.GetVolumeId()}); err != nil {
			t.Fatal(err)
		}
	}
}

func verifyCrossNodePublishAndSnapshotRaces(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	raceVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-cross-node-race", rwCap, map[string]string{ParamPool: testPoolE2E})

	var wg sync.WaitGroup
	for round := range 3 {
		tA, tB := c.target(fmt.Sprintf("race-a-%d", round)), c.target(fmt.Sprintf("race-b-%d", round))
		start := make(chan struct{})
		var errA, errB error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, errA = c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
				VolumeId: raceVol.GetVolumeId(), TargetPath: tA, VolumeCapability: rwCap, VolumeContext: raceVol.GetVolumeContext(),
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, errB = c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
				VolumeId: raceVol.GetVolumeId(), TargetPath: tB, VolumeCapability: rwCap, VolumeContext: raceVol.GetVolumeContext(),
			})
		}()
		close(start)
		wg.Wait()

		switch {
		case errA == nil && errB != nil:
			wantCode(t, errB, codes.FailedPrecondition, fmt.Sprintf("round %d nodeB loser", round))
			if err := os.WriteFile(filepath.Join(tA, "winner"), []byte("A"), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: raceVol.GetVolumeId(), TargetPath: tA}); err != nil {
				t.Fatal(err)
			}
		case errB == nil && errA != nil:
			wantCode(t, errA, codes.FailedPrecondition, fmt.Sprintf("round %d nodeA loser", round))
			if err := os.WriteFile(filepath.Join(tB, "winner"), []byte("B"), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: raceVol.GetVolumeId(), TargetPath: tB}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("round %d expected strictly 1 winner and 1 refusal, got errA=%v errB=%v", round, errA, errB)
		}
	}

	tCont := c.target("race-contend")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: raceVol.GetVolumeId(), TargetPath: tCont, VolumeCapability: rwCap, VolumeContext: raceVol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tCont, "contend.txt"), []byte("contend-ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	var snapResp *csi.CreateSnapshotResponse
	var snapErr, delErr, statsErr error
	wg.Add(3)
	go func() {
		defer wg.Done()
		snapResp, snapErr = c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			Name: "snap-race-contend", SourceVolumeId: raceVol.GetVolumeId(),
			Parameters: map[string]string{ParamAllowLiveCopy: strTrue},
		})
	}()
	go func() {
		defer wg.Done()
		_, delErr = c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: raceVol.GetVolumeId()})
	}()
	go func() {
		defer wg.Done()
		_, statsErr = c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: raceVol.GetVolumeId(), VolumePath: tCont})
	}()
	wg.Wait()
	if snapErr != nil {
		t.Fatalf("concurrent live CreateSnapshot: %v", snapErr)
	}
	wantCode(t, delErr, codes.FailedPrecondition, "concurrent DeleteVolume while mounted")
	if statsErr != nil {
		t.Fatalf("concurrent NodeGetVolumeStats: %v", statsErr)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: raceVol.GetVolumeId(), TargetPath: tCont}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapResp.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: raceVol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
}

// TestE2ETimeoutCancelAndDisconnectCleanup covers:
//   - unresponsive/wedged holder node freeze-ack timeout (Aborted + freeze.req unlinked + zero partial artifacts)
//   - mid-copy client disconnect/context cancellation during snapshot and clone (zero temp/partial leaks)
//   - uncommitted sharded disk.img discard on CreateVolume
//   - OFD-locked temp file protection vs unlocked orphan temp & abandoned ephemeral GC
func TestE2ETimeoutCancelAndDisconnectCleanup(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:           e2eCustomDriver,
		allowUnshared:        true,
		freezeWait:           300 * time.Millisecond,
		freezeTimeout:        2 * time.Second,
		freezePollInterval:   25 * time.Millisecond,
		copyBandwidthLimit:   4 << 20, // 4 MiB/s: fast for 1 MiB fallback, throttled for 16 MiB cancel
		orphanMinAge:         time.Hour,
		orphanEphemeralGrace: time.Hour,
	})
	vol := verifyWedgedHolderFreezeTimeoutCleanup(t, c)
	verifyMidCopyCancelCleanup(t, c, vol)
	verifyUncommittedOrphanAndGCCleanup(t, c)

	if _, err := c.ctrl.DeleteVolume(c.ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyWedgedHolderFreezeTimeoutCleanup(t *testing.T, c *e2eGRPCCluster) *csi.Volume {
	t.Helper()
	ctx := c.ctx
	vol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-wedged-holder", rwCap, map[string]string{ParamPool: testPoolE2E})
	tWedge := c.target("wedged")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tWedge, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tWedge, "small.bin"), make1(1<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	// Wedge node-a's goroutines while keeping kernel mount & OFD lock held.
	c.nodeASrv.Close()
	recovered := false
	t.Cleanup(func() {
		if recovered {
			return
		}
		rec := &NodeServer{
			DriverName: e2eCustomDriver, NodeID: testNodeA, Pools: c.pools, StateDir: c.stateDirs[0],
			Host: LinuxHost{}, LeaseInterval: 300 * time.Millisecond, Log: testr.New(t).WithName("nodeA-cleanup"),
			AllowUnsharedPools: true,
		}
		if rec.Start(context.Background()) == nil {
			_, _ = rec.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: tWedge})
			rec.Close()
		}
	})

	// When allowLiveCopy/allowLiveClone is set and the holder node is wedged,
	// FreezeWait expires cleanly, unlinks freeze.req immediately, and FAILS
	// CLOSED (Aborted) by default so a wedged node never silently produces a
	// torn snapshot or clone.
	_, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-wedged-failclosed", SourceVolumeId: vol.GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue},
	})
	wantCode(t, err, codes.Aborted, "live snapshot on wedged node must fail closed by default")
	_, err = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-wedged-clone-failclosed", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamAllowLiveClone: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	wantCode(t, err, codes.Aborted, "live clone on wedged node must fail closed by default")

	// With explicit opt-in allowUnfrozenLiveCopy=true, FreezeWait expiry still
	// cleans up freeze.req and completes an unfrozen copy.
	snapFall, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-wedged-fallback", SourceVolumeId: vol.GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue, ParamAllowUnfrozenLiveCopy: strTrue},
	})
	if err != nil {
		t.Fatalf("live snapshot fallback on wedged node: %v", err)
	}
	cloneFall, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-wedged-clone-fallback", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamAllowLiveClone: strTrue, ParamAllowUnfrozenLiveCopy: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	if err != nil {
		t.Fatalf("live clone fallback on wedged node: %v", err)
	}

	inboxDir := nodeInboxDir(c.pool.Path, testNodeA)
	if entries, rErr := os.ReadDir(inboxDir); rErr == nil {
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".freeze.req") {
				t.Fatalf("timed-out freeze.req was not cleaned up: %s", e.Name())
			}
		}
	}
	if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapFall.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: cloneFall.GetVolume().GetVolumeId()}); err != nil {
		t.Fatal(err)
	}

	// Recover node-a, verify external FIFREEZE refusal (Aborted) leaves zero partial artifacts,
	// then cleanly unpublish.
	recNodeA := &NodeServer{
		DriverName: e2eCustomDriver, NodeID: testNodeA, Pools: c.pools, StateDir: c.stateDirs[0],
		Host: LinuxHost{}, LeaseInterval: 300 * time.Millisecond, FreezePollInterval: 25 * time.Millisecond,
		Log: testr.New(t).WithName("nodeA-recovered"), AllowUnsharedPools: true,
	}
	if err := recNodeA.Start(ctx); err != nil {
		t.Fatalf("recover nodeA after wedge: %v", err)
	}
	defer recNodeA.Close()

	if err := loopdev.Freeze(tWedge); err != nil {
		t.Fatalf("external freeze: %v", err)
	}
	_, prefrozenCloneErr := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-prefrozen-clone-abort", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamAllowLiveClone: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	if thawErr := loopdev.Thaw(tWedge); thawErr != nil {
		t.Fatalf("external thaw: %v", thawErr)
	}
	wantCode(t, prefrozenCloneErr, codes.Aborted, "live clone of externally frozen mount")
	if _, lErr := os.Lstat(volumeDir(c.pool, "pvc-prefrozen-clone-abort")); !errors.Is(lErr, os.ErrNotExist) {
		t.Fatalf("partial cloned volume dir left after aborted freeze: %v", lErr)
	}

	// Write a 16 MiB file before unpublishing so subsequent throttled (4 MiB/s)
	// snapshot/clone copies take ~4s and deterministically hit the 250ms cancel timeout.
	if err := os.WriteFile(filepath.Join(tWedge, "payload.bin"), make1(16<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	if _, err := recNodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: tWedge}); err != nil {
		t.Fatalf("unpublish after recovery: %v", err)
	}
	recovered = true
	return vol
}

func verifyMidCopyCancelCleanup(t *testing.T, c *e2eGRPCCluster, vol *csi.Volume) {
	t.Helper()
	ctx := c.ctx

	cancelCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, err := c.ctrl.CreateSnapshot(cancelCtx, &csi.CreateSnapshotRequest{
		Name: "snap-mid-cancel", SourceVolumeId: vol.GetVolumeId(),
		Parameters: map[string]string{ParamSnapshotStrategy: string(StrategyCopy)},
	})
	cancel()
	if code := status.Code(err); code != codes.DeadlineExceeded && code != codes.Canceled && code != codes.Internal {
		t.Fatalf("cancelled snapshot err = %v (code %s), want cancellation error", err, code)
	}

	cancelCtx2, cancel2 := context.WithTimeout(ctx, 250*time.Millisecond)
	_, err = c.ctrl.CreateVolume(cancelCtx2, &csi.CreateVolumeRequest{
		Name: "pvc-clone-mid-cancel", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize}, Parameters: map[string]string{ParamPool: testPoolE2E},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	cancel2()
	if code := status.Code(err); code != codes.DeadlineExceeded && code != codes.Canceled && code != codes.Internal {
		t.Fatalf("cancelled clone err = %v (code %s), want cancellation error", err, code)
	}

	// Wait briefly for server-side gRPC handler cancellation defers to finish unlinking temp files.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snaps, _ := enumerateLayout(c.pool.Path, ShardSnapshotsDir)
		_, cloneStatErr := os.Lstat(volumeDir(c.pool, "pvc-clone-mid-cancel"))
		staging, _ := os.ReadDir(filepath.Join(c.pool.Path, StagingDir))
		if len(snaps) == 0 && errors.Is(cloneStatErr, os.ErrNotExist) && len(staging) == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	if snaps, _ := enumerateLayout(c.pool.Path, ShardSnapshotsDir); len(snaps) != 0 {
		t.Fatalf("partial snapshot left after mid-copy cancel: %v", snaps)
	}
	if _, lErr := os.Lstat(volumeDir(c.pool, "pvc-clone-mid-cancel")); !errors.Is(lErr, os.ErrNotExist) {
		t.Fatalf("partial cloned volume left after mid-copy cancel: %v", lErr)
	}
	if staging, _ := os.ReadDir(filepath.Join(c.pool.Path, StagingDir)); len(staging) != 0 {
		t.Fatalf("temp files left in .staging after mid-copy cancel: %v", staging)
	}
}

func verifyUncommittedOrphanAndGCCleanup(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	orphanDir := shardedPath(c.pool.Path, VolumesDir, "pvc-uncommitted-e2e")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := []byte("UNCOMMITTED-ORPHAN-SENTINEL-DATA")
	orphanImg := filepath.Join(orphanDir, ImageName)
	if err := os.WriteFile(orphanImg, sentinel, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(orphanImg, 2*MinVolumeSize); err != nil {
		t.Fatal(err)
	}
	cleanResp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-uncommitted-e2e", VolumeCapabilities: []*csi.VolumeCapability{e2eBlockCap(false)},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize, LimitBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatalf("CreateVolume over uncommitted sharded orphan: %v", err)
	}
	head := make([]byte, len(sentinel))
	fChk, err := os.Open(imagePath(c.pool, "pvc-uncommitted-e2e"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fChk.ReadAt(head, 0)
	_ = fChk.Close()
	if bytes.Equal(head, sentinel) {
		t.Fatal("CreateVolume leaked uncommitted orphan disk.img data instead of discarding it")
	}
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: cleanResp.GetVolume().GetVolumeId()}); err != nil {
		t.Fatal(err)
	}

	stagingDir := filepath.Join(c.pool.Path, StagingDir)
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	oldTS := now.Add(-2 * time.Hour)
	unlockedTmp := filepath.Join(stagingDir, ".disk.img.creating-unlocked")
	lockedTmp := filepath.Join(stagingDir, ".disk.img.copying-locked")
	if err := os.WriteFile(unlockedTmp, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(unlockedTmp, oldTS, oldTS)
	lf, err := os.OpenFile(lockedTmp, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = lf.Close()
		_ = os.Remove(lockedTmp)
	}()
	if err := lockFile(lf, true); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(lockedTmp, oldTS, oldTS)
	if removed, err := CleanPoolTempFiles(c.pool, time.Hour, now, nil); err != nil || removed != 1 {
		t.Fatalf("CleanPoolTempFiles = (%d, %v), want (1, nil)", removed, err)
	}
	if _, err := os.Lstat(unlockedTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unlocked stale temp still exists: %v", err)
	}
	if _, err := os.Lstat(lockedTmp); err != nil {
		t.Fatalf("actively OFD-locked temp was wrongly removed: %v", err)
	}

	abandonedEph := ephemeralVolumeDir(c.pool, "csi-abandoned-orphan")
	if err := os.MkdirAll(abandonedEph, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(abandonedEph, ImageName), make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(filepath.Join(abandonedEph, ImageName), oldTS, oldTS)
	_ = os.Chtimes(abandonedEph, oldTS, oldTS)

	liveEphTarget := c.target("live-eph-gc")
	const liveEphID = "csi-live-ephemeral-gc"
	if _, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: liveEphID, TargetPath: liveEphTarget, VolumeCapability: rwCap,
		VolumeContext: map[string]string{csiParamEphemeral: strTrue, ParamPool: testPoolE2E, ParamEphemeralSize: e2eSize1Gi},
	}); err != nil {
		t.Fatalf("publish live ephemeral on nodeB: %v", err)
	}
	if reaped, err := CleanOrphanEphemeral(c.pool, time.Hour, now); err != nil || reaped != 1 {
		t.Fatalf("CleanOrphanEphemeral = (%d, %v), want (1, nil)", reaped, err)
	}
	if _, err := os.Lstat(abandonedEph); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned ephemeral dir was not reaped: %v", err)
	}
	if _, err := os.Lstat(ephemeralVolumeDir(c.pool, sanitizeEphemeralName(liveEphID))); err != nil {
		t.Fatalf("live locked ephemeral dir was wrongly reaped: %v", err)
	}
	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: liveEphID, TargetPath: liveEphTarget}); err != nil {
		t.Fatal(err)
	}
}

type crashSubprocessEnv struct {
	poolDir    string
	stateA     string
	stateB     string
	targetRoot string
	ctrlProc   *e2eSubprocess
	nodeAProc  *e2eSubprocess
	ctrl       csi.ControllerClient
	nodeAID    csi.IdentityClient
	nodeA      csi.NodeClient
	nodeB      csi.NodeClient
}

func startCrashSubprocessEnv(t *testing.T) *crashSubprocessEnv {
	t.Helper()
	bin := buildLoopCSIBinary(t)
	poolDir := newE2EPoolDir(t, "subprocess-crash")
	sockDir := t.TempDir()
	stateA := filepath.Join(t.TempDir(), "state-a")
	stateB := filepath.Join(t.TempDir(), "state-b")
	ctrlSock := filepath.Join(sockDir, "ctrl.sock")
	nodeASock := filepath.Join(sockDir, "node-a.sock")
	nodeBSock := filepath.Join(sockDir, "node-b.sock")
	poolFlag := testPoolE2E + "=" + poolDir
	const subDriver = "crash.e2e.loop.csi.scclabs.dev"

	ctrlProc := startE2ESubprocess(t, bin, "controller", ctrlSock,
		"--driver-name="+subDriver, "--mode=controller", "--endpoint=unix://"+ctrlSock,
		"--pool="+poolFlag, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s", "--freeze-poll-interval=25ms",
	)
	nodeAProc := startE2ESubprocess(t, bin, "node-a", nodeASock,
		"--driver-name="+subDriver, "--mode=node", "--node-id="+testNodeA,
		"--endpoint=unix://"+nodeASock, "--state-dir="+stateA,
		"--pool="+poolFlag, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s", "--freeze-poll-interval=25ms",
	)
	_ = startE2ESubprocess(t, bin, "node-b", nodeBSock,
		"--driver-name="+subDriver, "--mode=node", "--node-id="+e2eNodeB,
		"--endpoint=unix://"+nodeBSock, "--state-dir="+stateB,
		"--pool="+poolFlag, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s", "--freeze-poll-interval=25ms",
	)

	ctrlConn := dialUnixCSI(t, ctrlSock)
	nodeAConn := dialUnixCSI(t, nodeASock)
	nodeBConn := dialUnixCSI(t, nodeBSock)
	ctrlID := csi.NewIdentityClient(ctrlConn)
	nodeAID := csi.NewIdentityClient(nodeAConn)
	nodeBID := csi.NewIdentityClient(nodeBConn)
	waitForCSIReady(t, ctrlID, 15*time.Second)
	waitForCSIReady(t, nodeAID, 15*time.Second)
	waitForCSIReady(t, nodeBID, 15*time.Second)

	return &crashSubprocessEnv{
		poolDir: poolDir, stateA: stateA, stateB: stateB, targetRoot: t.TempDir(),
		ctrlProc: ctrlProc, nodeAProc: nodeAProc,
		ctrl: csi.NewControllerClient(ctrlConn), nodeAID: nodeAID,
		nodeA: csi.NewNodeClient(nodeAConn), nodeB: csi.NewNodeClient(nodeBConn),
	}
}

// TestE2EProcessCrashRestartRecoveryAndCleanup spawns real compiled `loop-csi`
// controller and node OS subprocesses, SIGKILLs node-a mid-flight across RW
// ext4, raw block, and readOnlyMode=raw volumes, verifies OFD fencing persists
// while dead, restarts node-a to prove full state & lease recovery, tests
// crash-recovery auto-teardown when targets disappear externally, and tests
// e2fsck -p repair of a dirty ext4 error superblock.
func TestE2EProcessCrashRestartRecoveryAndCleanup(t *testing.T) {
	env := startCrashSubprocessEnv(t)
	ctx := context.Background()

	blkCap := e2eBlockCap(false)
	fsVol := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-crash-fs", rwCap, map[string]string{ParamPool: testPoolE2E})
	blkVol := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-crash-blk", blkCap, map[string]string{ParamPool: testPoolE2E, ParamVolumeMode: string(VolModeBlock)})
	rawVol := mustCreateGRPCVol(t, ctx, env.ctrl, "pvc-crash-raw", rwCap, map[string]string{ParamPool: testPoolE2E, ParamReadOnlyMode: string(ReadOnlyRaw)})

	verifySubprocessSIGKILLAndRecovery(t, ctx, env, fsVol, blkVol, rawVol, blkCap)
	verifyCrashOrphanTargetAutoTeardownAndFsck(t, ctx, env, fsVol)

	for _, id := range []string{fsVol.GetVolumeId(), blkVol.GetVolumeId(), rawVol.GetVolumeId()} {
		if _, err := env.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume(%s): %v (ctrl log:\n%s)", id, err, env.ctrlProc.readLog())
		}
	}
	assertZeroLeaks(t, []string{env.poolDir}, []string{env.stateA, env.stateB}, []string{env.targetRoot}, "")
}

func verifySubprocessSIGKILLAndRecovery(t *testing.T, ctx context.Context, env *crashSubprocessEnv, fsVol, blkVol, rawVol *csi.Volume, blkCap *csi.VolumeCapability) {
	t.Helper()
	tRawInit := filepath.Join(env.targetRoot, "raw-init")
	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: rawVol.GetVolumeId(), TargetPath: tRawInit, VolumeCapability: rwCap, VolumeContext: rawVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("seed rawVol: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tRawInit, "raw.txt"), []byte("survives-sigkill\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := env.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: rawVol.GetVolumeId(), TargetPath: tRawInit}); err != nil {
		t.Fatal(err)
	}

	tFS := filepath.Join(env.targetRoot, "crash-fs")
	tBlk := filepath.Join(env.targetRoot, "crash-blk")
	tRaw := filepath.Join(env.targetRoot, "crash-raw")
	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: fsVol.GetVolumeId(), TargetPath: tFS, VolumeCapability: rwCap, VolumeContext: fsVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish fsVol: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tFS, "fs.txt"), []byte("fs-before-kill\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: blkVol.GetVolumeId(), TargetPath: tBlk, VolumeCapability: blkCap, VolumeContext: blkVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish blkVol: %v", err)
	}
	blkPattern := make1(4096)
	writeBlockPattern(t, tBlk, blkPattern)

	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: rawVol.GetVolumeId(), TargetPath: tRaw, VolumeCapability: e2eMountCap(string(FSTypeExt4), nil, true),
		Readonly: true, VolumeContext: rawVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish rawVol RO: %v", err)
	}

	// Hard SIGKILL of node-a subprocess.
	env.nodeAProc.killHard()

	for _, fc := range []struct {
		name string
		vol  *csi.Volume
		cap  *csi.VolumeCapability
	}{
		{"fsVol", fsVol, rwCap},
		{"blkVol", blkVol, blkCap},
		{"rawVol", rawVol, rwCap},
	} {
		_, err := env.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: fc.vol.GetVolumeId(), TargetPath: filepath.Join(env.targetRoot, "b-"+fc.name+"-fenced"),
			VolumeCapability: fc.cap, VolumeContext: fc.vol.GetVolumeContext(),
		})
		wantCode(t, err, codes.FailedPrecondition, "node-b fenced on "+fc.name+" while node-a is SIGKILLed")
	}
	if err := os.WriteFile(filepath.Join(tFS, "while-dead.txt"), []byte("still-mounted\n"), 0o644); err != nil {
		t.Fatalf("fsVol unwritable during node-a outage: %v", err)
	}

	// Restart node-a subprocess and verify lease renewal + recovery + clean unpublish + takeover.
	env.nodeAProc.start()
	waitForCSIReady(t, env.nodeAID, 15*time.Second)

	nlPath := nodeLeasePath(env.poolDir, testNodeA)
	l1, err := readLease(nlPath)
	if err != nil {
		t.Fatalf("read node lease after restart: %v", err)
	}
	leaseAdvanced := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if l2, rErr := readLease(nlPath); rErr == nil && l2.Heartbeat.After(l1.Heartbeat) {
			leaseAdvanced = true
			break
		}
	}
	if !leaseAdvanced {
		t.Fatalf("restarted node-a did not advance node lease heartbeat (log:\n%s)", env.nodeAProc.readLog())
	}
	if stFS, err := env.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: fsVol.GetVolumeId(), VolumePath: tFS}); err != nil || stFS.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("recovered fsVol stats = %+v, %v", stFS, err)
	}
	for _, u := range []struct{ id, target string }{
		{fsVol.GetVolumeId(), tFS},
		{blkVol.GetVolumeId(), tBlk},
		{rawVol.GetVolumeId(), tRaw},
	} {
		if _, err := env.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: u.id, TargetPath: u.target}); err != nil {
			t.Fatalf("unpublish %s after restart: %v", u.id, err)
		}
	}

	tBlkB := filepath.Join(env.targetRoot, "takeover-blk")
	if _, err := env.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: blkVol.GetVolumeId(), TargetPath: tBlkB, VolumeCapability: blkCap, VolumeContext: blkVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("node-b takeover blkVol: %v", err)
	}
	if got := readBlockPattern(t, tBlkB, len(blkPattern)); !bytes.Equal(got, blkPattern) {
		t.Fatal("blkVol data corrupted across node-a SIGKILL + restart + node-b takeover")
	}
	if _, err := env.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: blkVol.GetVolumeId(), TargetPath: tBlkB}); err != nil {
		t.Fatal(err)
	}
}

func verifyCrashOrphanTargetAutoTeardownAndFsck(t *testing.T, ctx context.Context, env *crashSubprocessEnv, fsVol *csi.Volume) {
	t.Helper()
	tOrphan := filepath.Join(env.targetRoot, "orphan-crash")
	if _, err := env.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: fsVol.GetVolumeId(), TargetPath: tOrphan, VolumeCapability: rwCap, VolumeContext: fsVol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	env.nodeAProc.killHard()
	if err := syscall.Unmount(tOrphan, 0); err != nil {
		t.Fatalf("simulate external target unmount: %v", err)
	}
	_ = os.Remove(tOrphan)

	env.nodeAProc.start()
	waitForCSIReady(t, env.nodeAID, 15*time.Second)

	fsImg := imagePath(Pool{Name: testPoolE2E, Path: env.poolDir}, "pvc-crash-fs")
	if loops, _ := loopdev.FindByBackingFile(fsImg); len(loops) != 0 {
		t.Fatalf("recover() did not detach orphaned loop devices after crash: %+v", loops)
	}
	if held, _, _ := probeLock(fsImg); held {
		t.Fatal("recover() did not release OFD lock after orphaned target crash")
	}

	markExt4SuperblockErrors(t, fsImg)
	if sbDirty, err := readSuperblock(fsImg); err != nil || !sbDirty.Errors {
		t.Fatalf("expected sb.Errors=true before repair mount, got %+v, %v", sbDirty, err)
	}
	tRepair := filepath.Join(env.targetRoot, "repaired-b")
	if _, err := env.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: fsVol.GetVolumeId(), TargetPath: tRepair, VolumeCapability: rwCap, VolumeContext: fsVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish after sbStateErrors (e2fsck -p repair): %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(tRepair, "while-dead.txt")); err != nil || string(got) != "still-mounted\n" {
		t.Fatalf("data after crash + e2fsck repair = %q, %v", got, err)
	}
	if _, err := env.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: fsVol.GetVolumeId(), TargetPath: tRepair}); err != nil {
		t.Fatal(err)
	}
}

func writeBlockPattern(t *testing.T, dev string, pattern []byte) {
	t.Helper()
	f, err := os.OpenFile(dev, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(pattern, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func readBlockPattern(t *testing.T, dev string, n int) []byte {
	t.Helper()
	f, err := os.Open(dev)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, n)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	return buf
}

func mustCreateGRPCVol(t *testing.T, ctx context.Context, ctrl csi.ControllerClient, name string, vc *csi.VolumeCapability, params map[string]string) *csi.Volume {
	t.Helper()
	r, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               name,
		VolumeCapabilities: []*csi.VolumeCapability{vc},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:         params,
	})
	if err != nil {
		t.Fatalf("CreateVolume(%s): %v", name, err)
	}
	return r.GetVolume()
}

// markExt4SuperblockErrors sets EXT2_ERROR_FS (sbStateErrors) in the primary
// ext4 superblock and updates its metadata_csum CRC32c checksum so e2fsck -p
// triggers cleanly on the next NodePublishVolume.
func markExt4SuperblockErrors(t *testing.T, img string) {
	t.Helper()
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sb := make([]byte, sbSize)
	if _, err := f.ReadAt(sb, sbOffset); err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	le.PutUint16(sb[offState:], le.Uint16(sb[offState:])|sbStateErrors)
	if le.Uint32(sb[ext4OffFeatureROCompat:])&ext4ROCompatMetadataCsum != 0 {
		le.PutUint32(sb[ext4OffChecksum:], ext4SuperblockCsum(sb))
	}
	if _, err := f.WriteAt(sb, sbOffset); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}
