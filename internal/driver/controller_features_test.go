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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
)

const (
	ctrlTestPoolAlpha = "ctrl-alpha"
	ctrlTestPoolBeta  = "ctrl-beta"
	ctrlTestNode2     = "ctrl-node-2"
	ctrlTestVol1      = "ctrl-vol-1"
	ctrlTestVol2      = "ctrl-vol-2"
	ctrlTestSnap1     = "ctrl-snap-1"
	ctrlTestSnap2     = "ctrl-snap-2"
)

type ctrlTestRunner struct {
	t     *testing.T
	mu    sync.Mutex
	calls []string
	errFn func(name string, args []string) error
}

func (r *ctrlTestRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	r.calls = append(r.calls, name+" "+strings.Join(args, " "))
	errFn := r.errFn
	r.mu.Unlock()
	if errFn != nil {
		if err := errFn(name, args); err != nil {
			return nil, err
		}
	}
	if len(args) > 0 {
		target := args[len(args)-1]
		switch name {
		case cmdMkfsExt4:
			st, err := os.Stat(target)
			if err != nil {
				return nil, err
			}
			mmp := slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, ParamMMP) })
			fakeSuperblock(r.t, target, st.Size(), mmp, false)
		case cmdMkfsXFS:
			st, err := os.Stat(target)
			if err != nil {
				return nil, err
			}
			fakeXFSSuperblock(r.t, target, 4096, uint64(st.Size()/4096))
		}
	}
	return nil, nil
}

func (r *ctrlTestRunner) hasCall(prefix, substr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.calls, func(c string) bool {
		return strings.HasPrefix(c, prefix) && (substr == "" || strings.Contains(c, substr))
	})
}

func (r *ctrlTestRunner) countCalls(prefix string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func newBlockCap(mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func newMountCap(fsType string, flags []string, mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{
			Mount: &csi.VolumeCapability_MountVolume{FsType: fsType, MountFlags: flags},
		},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func TestControllerGetCapabilitiesWave2(t *testing.T) {
	e := newEnv(t)
	resp, err := e.ctrl.ControllerGetCapabilities(context.Background(), &csi.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("ControllerGetCapabilities: %v", err)
	}
	got := make(map[csi.ControllerServiceCapability_RPC_Type]bool, len(resp.GetCapabilities()))
	for _, capItem := range resp.GetCapabilities() {
		if rpc := capItem.GetRpc(); rpc != nil {
			got[rpc.GetType()] = true
		}
	}
	want := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_GET_CAPACITY,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES,
		csi.ControllerServiceCapability_RPC_VOLUME_CONDITION,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csi.ControllerServiceCapability_RPC_MODIFY_VOLUME,
	}
	for _, w := range want {
		if !got[w] {
			t.Errorf("missing controller capability %v", w)
		}
	}
}

func TestValidateControllerCapability(t *testing.T) {
	wantCode(t, validateControllerCapability(nil, ""), codes.InvalidArgument, "nil capability")
	wantCode(t, validateControllerCapability(&csi.VolumeCapability{
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}, ""), codes.InvalidArgument, "missing access type")

	for _, mode := range []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
	} {
		if err := validateControllerCapability(newBlockCap(mode), ""); err != nil {
			t.Errorf("block cap mode %v rejected: %v", mode, err)
		}
	}
	wantCode(t, validateControllerCapability(newBlockCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER), ""),
		codes.InvalidArgument, "block RWX")

	if err := validateControllerCapability(newMountCap("", []string{mountOptRelatime, mountOptNodiratime},
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""); err != nil {
		t.Errorf("valid ext4 mount flags rejected: %v", err)
	}
	if err := validateControllerCapability(newMountCap(string(FSTypeXFS), []string{"allocsize=128k"},
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""); err != nil {
		t.Errorf("valid xfs mount flags rejected: %v", err)
	}
	wantCode(t, validateControllerCapability(newMountCap(string(FSTypeXFS), nil,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), FSTypeExt4),
		codes.InvalidArgument, "incompatible fsType")
	wantCode(t, validateControllerCapability(newMountCap(testFSBtrfs, nil,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""),
		codes.InvalidArgument, "unsupported fsType")
	wantCode(t, validateControllerCapability(newMountCap(string(FSTypeExt4), []string{"errors=panic"},
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""),
		codes.InvalidArgument, "unsafe ext4 mount flag")
	wantCode(t, validateControllerCapability(newMountCap(string(FSTypeExt4), []string{"noatime,rw"},
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""),
		codes.InvalidArgument, "comma mount flag")
	wantCode(t, validateControllerCapability(newMountCap(string(FSTypeXFS), []string{"commit=15"},
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), ""),
		codes.InvalidArgument, "ext4-only flag on xfs")
}

func TestGetCapacityAndTopology(t *testing.T) {
	ctx := context.Background()
	p1 := Pool{Name: ctrlTestPoolAlpha, Path: t.TempDir()}
	p2 := Pool{Name: ctrlTestPoolBeta, Path: t.TempDir()}
	pools, err := NewPools([]Pool{p1, p2})
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &ControllerServer{
		DriverName:         "custom.csi.scclabs.dev",
		Pools:              pools,
		EnableTopology:     true,
		PoolReservePercent: 10,
		OverprovisionRatio: 2.0,
		AllowUnsharedPools: true,
		Log:                logr.Discard(),
	}

	// Missing pool parameter when multiple pools exist -> InvalidArgument.
	_, err = ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{})
	wantCode(t, err, codes.InvalidArgument, "missing pool with multiple pools")

	// Unknown pool -> InvalidArgument.
	_, err = ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: "unknown-pool"},
	})
	wantCode(t, err, codes.InvalidArgument, "unknown pool")

	// Invalid VolumeCapabilities -> InvalidArgument.
	_, err = ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: ctrlTestPoolAlpha},
		VolumeCapabilities: []*csi.VolumeCapability{
			newMountCap(string(FSTypeExt4), nil, csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER),
		},
	})
	wantCode(t, err, codes.InvalidArgument, "unsupported capability in GetCapacity")

	// Topology mismatch -> 0 capacity without error.
	mismatch, err := ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: ctrlTestPoolAlpha},
		AccessibleTopology: &csi.Topology{
			Segments: map[string]string{TopologyKey(ctrl.DriverName, ctrlTestPoolBeta): testBoolTrue},
		},
	})
	if err != nil || mismatch.GetAvailableCapacity() != 0 {
		t.Fatalf("topology mismatch GetCapacity = %+v, %v; want 0", mismatch, err)
	}

	// Block capability on default filesystem StorageClass is rejected just like CreateVolume.
	_, err = ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters:         map[string]string{ParamPool: ctrlTestPoolAlpha},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
	})
	wantCode(t, err, codes.InvalidArgument, "block capability without volumeMode=block or allowBlockMode")

	// Matching topology -> positive capacity scaled by reserve and overprovision ratio.
	totalBytes, availBytes, err := statfsCapacity(p1.Path)
	if err != nil {
		t.Fatal(err)
	}
	wantAvail := int64(float64(max(availBytes-poolReserveBytes(totalBytes, 10), 0)) * 2.0)
	matchResp, err := ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: ctrlTestPoolAlpha, ParamVolumeMode: string(VolModeBlock)},
		AccessibleTopology: &csi.Topology{
			Segments: map[string]string{TopologyKey(ctrl.DriverName, ctrlTestPoolAlpha): testBoolTrue},
		},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
	})
	if err != nil {
		t.Fatalf("matching GetCapacity: %v", err)
	}
	if matchResp.GetMinimumVolumeSize().GetValue() != MinVolumeSize {
		t.Errorf("MinimumVolumeSize = %v, want %d", matchResp.GetMinimumVolumeSize(), MinVolumeSize)
	}
	// Allow tiny filesystem free-space jitter between consecutive Statfs calls.
	diff := matchResp.GetAvailableCapacity() - wantAvail
	if diff < -(16<<20) || diff > (16<<20) {
		t.Errorf("AvailableCapacity = %d, want ~%d", matchResp.GetAvailableCapacity(), wantAvail)
	}

	// Empty topology (non-nil Topology{}) returns positive capacity like nil.
	emptyTopoResp, err := ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters:         map[string]string{ParamPool: ctrlTestPoolAlpha},
		AccessibleTopology: &csi.Topology{},
	})
	if err != nil || emptyTopoResp.GetAvailableCapacity() <= 0 {
		t.Fatalf("empty topology GetCapacity = %+v, %v; want > 0", emptyTopoResp, err)
	}

	// Unusable pool -> 0 capacity without error.
	ctrl.AllowUnsharedPools = false
	unusableResp, err := ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: ctrlTestPoolAlpha},
	})
	if err != nil || unusableResp.GetAvailableCapacity() != 0 {
		t.Fatalf("unusable pool GetCapacity = %+v, %v; want 0", unusableResp, err)
	}
}

func TestCreateVolumeTopologyAndReserveFloor(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.ctrl.EnableTopology = true

	// Requisite that excludes pool -> ResourceExhausted.
	_, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "topo-miss",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Requisite: []*csi.Topology{
				{Segments: map[string]string{TopologyKey("", "other-pool"): testBoolTrue}},
			},
		},
	})
	wantCode(t, err, codes.ResourceExhausted, "topology requisite mismatch")

	// Matching requisite -> succeeds and returns AccessibleTopology.
	resp, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               ctrlTestVol1,
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		AccessibilityRequirements: &csi.TopologyRequirement{
			Requisite: []*csi.Topology{
				{Segments: map[string]string{TopologyKey("", testPoolShared): testBoolTrue}},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume with matching topology: %v", err)
	}
	topos := resp.GetVolume().GetAccessibleTopology()
	if len(topos) != 1 || topos[0].GetSegments()[TopologyKey("", testPoolShared)] != testBoolTrue {
		t.Fatalf("AccessibleTopology = %+v", topos)
	}

	// Reserve floor reached (100%) rejects new volumes with ResourceExhausted,
	// while idempotent retry of existing volume still succeeds.
	e.ctrl.PoolReservePercent = 100
	_, err = e.create("reserve-blocked", 0, nil)
	wantCode(t, err, codes.ResourceExhausted, "create below pool reserve floor")

	if _, err := e.create(ctrlTestVol1, 0, nil); err != nil {
		t.Fatalf("idempotent retry under reserve floor failed: %v", err)
	}

	// Expansion and new snapshots honor the reserve floor too (B-4); a
	// no-op expansion to the current size still succeeds.
	vid := VolumeID{Pool: testPoolShared, Name: ctrlTestVol1}
	st, err := os.Stat(imagePath(e.pool, ctrlTestVol1))
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.ctrl.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: vid.String(), CapacityRange: &csi.CapacityRange{RequiredBytes: st.Size() * 2},
	})
	wantCode(t, err, codes.ResourceExhausted, "expand below pool reserve floor")
	if _, err := e.ctrl.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: vid.String(), CapacityRange: &csi.CapacityRange{RequiredBytes: st.Size()},
	}); err != nil {
		t.Fatalf("no-op expand under reserve floor: %v", err)
	}
	_, err = e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{SourceVolumeId: vid.String(), Name: "snap-reserve"})
	wantCode(t, err, codes.ResourceExhausted, "snapshot below pool reserve floor")

	// Expansion persists the new capacity in volume.json.
	e.ctrl.PoolReservePercent = 0
	if _, err := e.ctrl.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: vid.String(), CapacityRange: &csi.CapacityRange{RequiredBytes: st.Size() * 2},
	}); err != nil {
		t.Fatal(err)
	}
	m, err := readJSON[volumeMeta](volumeMetaPath(e.pool, ctrlTestVol1))
	if err != nil || m.CapacityBytes != st.Size()*2 {
		t.Fatalf("volume.json capacity = %d, %v; want %d", m.CapacityBytes, err, st.Size()*2)
	}
}

func TestCreateVolumeBlockXFSInodesEncryptedAndMountFlags(t *testing.T) {
	ctx := context.Background()
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &ctrlTestRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}

	// 1. Block volume skips formatting and propagates volumeMode=block.
	blkResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-blk",
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamAllowBlockMode: strTrue},
	})
	if err != nil {
		t.Fatalf("CreateVolume block: %v", err)
	}
	if blkResp.GetVolume().GetVolumeContext()[ParamVolumeMode] != string(VolModeBlock) {
		t.Errorf("block VolumeContext = %v", blkResp.GetVolume().GetVolumeContext())
	}
	if runner.countCalls(cmdMkfsExt4) != 0 || runner.countCalls(cmdMkfsXFS) != 0 {
		t.Errorf("block volume unexpectedly formatted image: %v", runner.calls)
	}
	// Idempotent retry on block volume succeeds; Mount validation fails.
	if _, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-blk",
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamAllowBlockMode: strTrue},
	}); err != nil {
		t.Fatalf("block volume idempotent retry: %v", err)
	}
	vResp, err := ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           blkResp.GetVolume().GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
	})
	if err != nil || vResp.GetConfirmed() != nil || vResp.GetMessage() == "" {
		t.Fatalf("ValidateVolumeCapabilities(Mount on Block) = %+v, %v", vResp, err)
	}

	// Mixing Block and Mount capabilities -> InvalidArgument.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "vol-mix",
		VolumeCapabilities: []*csi.VolumeCapability{
			newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
			rwCap,
		},
		Parameters: map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.InvalidArgument, "mixed block and mount capabilities")

	// 2. XFS via Mount.FsType when SC fsType is omitted.
	xfsResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "vol-xfs-cap",
		VolumeCapabilities: []*csi.VolumeCapability{
			newMountCap(string(FSTypeXFS), []string{mountOptRelatime, "allocsize=256k"},
				csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		},
		Parameters: map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatalf("CreateVolume xfs via capability: %v", err)
	}
	if xfsResp.GetVolume().GetVolumeContext()[ParamFsType] != string(FSTypeXFS) {
		t.Errorf("xfs VolumeContext = %v", xfsResp.GetVolume().GetVolumeContext())
	}
	if ft, dErr := detectFSType(imagePath(pool, "vol-xfs-cap")); dErr != nil || ft != FSTypeXFS {
		t.Fatalf("detectFSType = %q, %v", ft, dErr)
	}

	// 3. ext4 with bytesPerInode and reservedBlocksPercentage.
	inodesResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-inodes",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:              testPoolShared,
			ParamBytesPerInode:     "32768",
			ParamReservedBlocksPct: "5",
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume bytesPerInode: %v", err)
	}
	if !runner.hasCall(cmdMkfsExt4, "-i 32768") || !runner.hasCall(cmdMkfsExt4, "-m 5") {
		t.Errorf("mkfs.ext4 missing -i/-m flags: %v", runner.calls)
	}
	if inodesResp.GetVolume().GetVolumeContext()[ParamBytesPerInode] != "32768" {
		t.Errorf("bytesPerInode missing in VolumeContext: %v", inodesResp.GetVolume().GetVolumeContext())
	}

	// ValidateVolumeCapabilities rejects Block on filesystem volume.
	fsValResp, err := ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           inodesResp.GetVolume().GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
	})
	if err != nil || fsValResp.GetConfirmed() != nil {
		t.Fatalf("ValidateVolumeCapabilities(Block on FS) = %+v, %v", fsValResp, err)
	}

	// 4. Encrypted skips formatting on controller.
	mkfsBefore := runner.countCalls(cmdMkfsExt4) + runner.countCalls(cmdMkfsXFS)
	encResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-enc",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamEncrypted: testBoolTrue,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume encrypted: %v", err)
	}
	if encResp.GetVolume().GetVolumeContext()[ParamEncrypted] != testBoolTrue {
		t.Errorf("encrypted VolumeContext = %v", encResp.GetVolume().GetVolumeContext())
	}
	if mkfsAfter := runner.countCalls(cmdMkfsExt4) + runner.countCalls(cmdMkfsXFS); mkfsAfter != mkfsBefore {
		t.Errorf("encrypted volume invoked mkfs on controller: %v", runner.calls)
	}

	// 5. Invalid MountFlags and conflicting fsType rejected.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "vol-bad-flags",
		VolumeCapabilities: []*csi.VolumeCapability{
			newMountCap(string(FSTypeExt4), []string{"uid=1000"},
				csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		},
		Parameters: map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.InvalidArgument, "unsafe MountFlags in CreateVolume")

	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "vol-fs-conflict",
		VolumeCapabilities: []*csi.VolumeCapability{
			newMountCap(string(FSTypeXFS), nil, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		},
		Parameters: map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeExt4)},
	})
	wantCode(t, err, codes.InvalidArgument, "conflicting fsType in CreateVolume")
}

func TestListVolumesAndPagination(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	p1 := Pool{Name: ctrlTestPoolAlpha, Path: t.TempDir()}
	p2 := Pool{Name: ctrlTestPoolBeta, Path: t.TempDir()}
	pools, err := NewPools([]Pool{p1, p2})
	if err != nil {
		t.Fatal(err)
	}
	runner := &ctrlTestRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		EnableTopology:     true,
		Log:                logr.Discard(),
		Now:                func() time.Time { return now },
		AllowUnsharedPools: true,
	}

	createInPool := func(poolName, volName string) {
		t.Helper()
		if _, cErr := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               volName,
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			Parameters:         map[string]string{ParamPool: poolName},
		}); cErr != nil {
			t.Fatalf("create %s/%s: %v", poolName, volName, cErr)
		}
	}
	createInPool(ctrlTestPoolBeta, "vol-b1")
	createInPool(ctrlTestPoolAlpha, "vol-a2")
	createInPool(ctrlTestPoolAlpha, "vol-a1")

	// Add non-volume directories that must be ignored.
	for _, ignoreDir := range []string{
		filepath.Join(p1.Path, "lost+found"),
		filepath.Join(p1.Path, ".hidden-dir"),
		filepath.Join(p1.Path, EphemeralDir, "ephem-ignored"),
		filepath.Join(p1.Path, SnapshotsDir, "snap-ignored"),
		filepath.Join(p1.Path, "incomplete-dir"),
	} {
		if mErr := os.MkdirAll(ignoreDir, 0o750); mErr != nil {
			t.Fatal(mErr)
		}
	}

	// Fresh lease on vol-a1, stale lease on vol-a2, missing disk.img on vol-b1.
	if err := writeLease(leasePath(p1, "vol-a1"), &Lease{
		Node:      ctrlTestNode2,
		VolumeID:  ctrlTestPoolAlpha + "/vol-a1",
		Heartbeat: now.Add(-5 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeLease(leasePath(p1, "vol-a2"), &Lease{
		Node:      ctrlTestNode2,
		VolumeID:  ctrlTestPoolAlpha + "/vol-a2",
		Heartbeat: now.Add(-2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(imagePath(p2, "vol-b1")); err != nil {
		t.Fatal(err)
	}

	allResp, err := ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	if len(allResp.GetEntries()) != 3 {
		t.Fatalf("len(ListVolumes) = %d, want 3", len(allResp.GetEntries()))
	}
	gotIDs := []string{
		allResp.GetEntries()[0].GetVolume().GetVolumeId(),
		allResp.GetEntries()[1].GetVolume().GetVolumeId(),
		allResp.GetEntries()[2].GetVolume().GetVolumeId(),
	}
	wantIDs := []string{ctrlTestPoolAlpha + "/vol-a1", ctrlTestPoolAlpha + "/vol-a2", ctrlTestPoolBeta + "/vol-b1"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("ListVolumes order = %v, want %v", gotIDs, wantIDs)
	}
	if !slices.Equal(allResp.GetEntries()[0].GetStatus().GetPublishedNodeIds(), []string{ctrlTestNode2}) {
		t.Errorf("vol-a1 published nodes = %v", allResp.GetEntries()[0].GetStatus().GetPublishedNodeIds())
	}
	if len(allResp.GetEntries()[1].GetStatus().GetPublishedNodeIds()) != 0 {
		t.Errorf("vol-a2 stale lease should not report published nodes: %v", allResp.GetEntries()[1].GetStatus().GetPublishedNodeIds())
	}
	if allResp.GetEntries()[0].GetStatus().GetVolumeCondition().GetAbnormal() {
		t.Errorf("vol-a1 unexpectedly abnormal: %+v", allResp.GetEntries()[0].GetStatus().GetVolumeCondition())
	}
	if !allResp.GetEntries()[2].GetStatus().GetVolumeCondition().GetAbnormal() {
		t.Errorf("vol-b1 missing disk.img should report Abnormal=true")
	}

	// Pagination via NextToken.
	p1Resp, err := ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: 2})
	if err != nil || len(p1Resp.GetEntries()) != 2 || p1Resp.GetNextToken() == "" {
		t.Fatalf("page 1 = %d entries, token=%q, err=%v", len(p1Resp.GetEntries()), p1Resp.GetNextToken(), err)
	}
	p2Resp, err := ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: 2, StartingToken: p1Resp.GetNextToken()})
	if err != nil || len(p2Resp.GetEntries()) != 1 || p2Resp.GetNextToken() != "" {
		t.Fatalf("page 2 = %d entries, token=%q, err=%v", len(p2Resp.GetEntries()), p2Resp.GetNextToken(), err)
	}
	if p2Resp.GetEntries()[0].GetVolume().GetVolumeId() != ctrlTestPoolBeta+"/vol-b1" {
		t.Errorf("page 2 item = %s", p2Resp.GetEntries()[0].GetVolume().GetVolumeId())
	}

	// Pagination via VolumeID string token.
	byIDResp, err := ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{StartingToken: ctrlTestPoolAlpha + "/vol-a1", MaxEntries: 1})
	if err != nil || len(byIDResp.GetEntries()) != 1 || byIDResp.GetEntries()[0].GetVolume().GetVolumeId() != ctrlTestPoolAlpha+"/vol-a2" {
		t.Fatalf("StartingToken by VolumeID = %+v, %v", byIDResp, err)
	}

	for _, badToken := range []string{"bad-token", "-1", "99"} {
		_, err = ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{StartingToken: badToken})
		wantCode(t, err, codes.Aborted, "invalid starting_token "+badToken)
	}
	_, err = ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: -1})
	wantCode(t, err, codes.InvalidArgument, "negative max_entries")
}

func TestListSnapshotsFiltersAndPagination(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)

	v1, err := e.create(ctrlTestVol1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := e.create(ctrlTestVol2, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: ctrlTestSnap1, SourceVolumeId: v1.GetVolumeId(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: ctrlTestSnap2, SourceVolumeId: v2.GetVolumeId(),
	}); err != nil {
		t.Fatal(err)
	}

	// Add synthetic CephFS snapshot and an ancestor _snap entry (must be skipped).
	cephSnapDir := filepath.Join(volumeDir(e.pool, ctrlTestVol1), CephSnapDir, "ceph-s1")
	if err := os.MkdirAll(cephSnapDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cephSnapDir, ImageName), []byte("snap-img"), 0o600); err != nil {
		t.Fatal(err)
	}
	ancestorSnap := filepath.Join(volumeDir(e.pool, ctrlTestVol1), CephSnapDir, "_ancestor")
	if err := os.MkdirAll(ancestorSnap, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ancestorSnap, ImageName), []byte("ignored"), 0o600); err != nil {
		t.Fatal(err)
	}

	e.ctrl.ProbeCephSnapshots = func(Pool) bool { return true }
	all, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{})
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if len(all.GetEntries()) != 3 {
		t.Fatalf("len(ListSnapshots) = %d, want 3", len(all.GetEntries()))
	}

	// Filter by SnapshotId.
	byID, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{
		SnapshotId: testPoolShared + "/snap/" + ctrlTestSnap2,
	})
	if err != nil || len(byID.GetEntries()) != 1 || byID.GetEntries()[0].GetSnapshot().GetSourceVolumeId() != v2.GetVolumeId() {
		t.Fatalf("ListSnapshots by SnapshotId = %+v, %v", byID, err)
	}
	miss, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: testPoolShared + "/snap/missing"})
	if err != nil || len(miss.GetEntries()) != 0 {
		t.Fatalf("ListSnapshots missing ID = %+v, %v", miss, err)
	}

	// Filter by SourceVolumeId (should include both file snap and CephFS snap of v1).
	byVol, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SourceVolumeId: v1.GetVolumeId()})
	if err != nil || len(byVol.GetEntries()) != 2 {
		t.Fatalf("ListSnapshots by SourceVolumeId = %+v, %v", byVol, err)
	}

	// Pagination.
	pg1, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 2})
	if err != nil || len(pg1.GetEntries()) != 2 || pg1.GetNextToken() == "" {
		t.Fatalf("snapshot page 1 = %+v, %v", pg1, err)
	}
	pg2, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 2, StartingToken: pg1.GetNextToken()})
	if err != nil || len(pg2.GetEntries()) != 1 || pg2.GetNextToken() != "" {
		t.Fatalf("snapshot page 2 = %+v, %v", pg2, err)
	}

	_, err = e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{StartingToken: "invalid-snap-token"})
	wantCode(t, err, codes.Aborted, "invalid snapshot starting_token")
}

func TestControllerModifyVolume(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	vol, err := e.create("vol-modify", 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	_, err = e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: vol.GetVolumeId(),
		MutableParameters: map[string]string{
			ParamIOPSLimit:     "1000",
			ParamBPSLimit:      "8Mi",
			ParamTrimInterval:  "5m",
			ParamTrimOnUnmount: testBoolFalse,
			ParamTrimMinLength: "4096",
		},
	})
	if err != nil {
		t.Fatalf("ControllerModifyVolume initial: %v", err)
	}

	// Second call updates only readIopsLimit and must preserve prior fields.
	e.advance(time.Minute)
	_, err = e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: vol.GetVolumeId(),
		MutableParameters: map[string]string{
			ParamReadIOPSLimit: "250",
		},
	})
	if err != nil {
		t.Fatalf("ControllerModifyVolume merge: %v", err)
	}

	attrs, err := readVolumeAttrs(attrsFilePath(e.pool, "vol-modify"))
	if err != nil || attrs == nil {
		t.Fatalf("readVolumeAttrs = %+v, %v", attrs, err)
	}
	if attrs.ReadIOPSLimit == nil || *attrs.ReadIOPSLimit != 250 ||
		attrs.WriteIOPSLimit == nil || *attrs.WriteIOPSLimit != 1000 ||
		attrs.ReadBPSLimit == nil || *attrs.ReadBPSLimit != 8<<20 ||
		attrs.WriteBPSLimit == nil || *attrs.WriteBPSLimit != 8<<20 ||
		attrs.TrimInterval == nil || *attrs.TrimInterval != "5m0s" ||
		attrs.TrimOnUnmount == nil || *attrs.TrimOnUnmount ||
		attrs.TrimMinLength == nil || *attrs.TrimMinLength != 4096 {
		t.Fatalf("merged attrs = %+v", attrs)
	}

	// Reject immutable parameters, missing volume, and empty volume ID.
	_, err = e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId:          vol.GetVolumeId(),
		MutableParameters: map[string]string{ParamFsType: string(FSTypeXFS)},
	})
	wantCode(t, err, codes.InvalidArgument, "immutable fsType rejected")

	_, err = e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId:          "",
		MutableParameters: map[string]string{ParamIOPSLimit: "200"},
	})
	wantCode(t, err, codes.InvalidArgument, "empty volume_id rejected")

	_, err = e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId:          testPoolShared + "/does-not-exist",
		MutableParameters: map[string]string{ParamIOPSLimit: "300"},
	})
	wantCode(t, err, codes.NotFound, "missing volume rejected")
}

func TestLiveCloneAndUUIDRegeneration(t *testing.T) {
	ctx := context.Background()
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &ctrlTestRunner{t: t}
	metrics := NewMetrics()
	now := time.Now()
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Metrics:            metrics,
		Log:                logr.Discard(),
		Now:                func() time.Time { return now },
		AllowUnsharedPools: true,
	}

	srcResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-live-src",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatal(err)
	}

	ha := newFakeHost()
	n := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), testNodeA),
		Host:               ha,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		FreezePollInterval: 10 * time.Millisecond,
		Log:                logr.Discard(),
		Now:                func() time.Time { return now },
		AllowUnsharedPools: true,
	}
	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	target := filepath.Join(t.TempDir(), "mnt")
	if err := publish(n, srcResp.GetVolume(), target, false); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unpublish(n, srcResp.GetVolume(), target) })

	cloneSrc := &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: srcResp.GetVolume().GetVolumeId()},
		},
	}

	// Without AllowLiveClone, StrategyCopy and StrategyAuto (when reflink unsupported) fail with FailedPrecondition.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:                "clone-copy-refused",
		VolumeCapabilities:  []*csi.VolumeCapability{rwCap},
		Parameters:          map[string]string{ParamPool: testPoolShared, ParamCloneStrategy: string(StrategyCopy)},
		VolumeContentSource: cloneSrc,
	})
	wantCode(t, err, codes.FailedPrecondition, "live clone StrategyCopy without AllowLiveClone")

	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:                "clone-auto-refused",
		VolumeCapabilities:  []*csi.VolumeCapability{rwCap},
		Parameters:          map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: cloneSrc,
	})
	wantCode(t, err, codes.FailedPrecondition, "live clone StrategyAuto without reflink or AllowLiveClone")

	// With AllowLiveClone=true, node freezes/thaws and tune2fs regenerates UUID.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "clone-live-ok",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:           testPoolShared,
			ParamAllowLiveClone: testBoolTrue,
		},
		VolumeContentSource: cloneSrc,
	})
	if err != nil {
		t.Fatalf("live clone with AllowLiveClone: %v", err)
	}
	if !ha.has("freeze") {
		t.Fatalf("expected freeze during live clone, host calls=%v", ha.calls)
	}
	if !runner.hasCall(cmdTune2fs, imagePath(pool, "clone-live-ok")) {
		t.Errorf("expected tune2fs UUID regeneration on ext4 clone, calls=%v", runner.calls)
	}

	// XFS stopped clone calls xfs_admin -U generate.
	xfsCap := newMountCap(string(FSTypeXFS), nil, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	xfsSrc, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-xfs-src",
		VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-xfs-clone",
		VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: xfsSrc.GetVolume().GetVolumeId()},
			},
		},
	})
	if err != nil {
		t.Fatalf("xfs clone: %v", err)
	}
	if !runner.hasCall(cmdXFSAdmin, imagePath(pool, "vol-xfs-clone")) {
		t.Errorf("expected xfs_admin UUID regeneration on xfs clone, calls=%v", runner.calls)
	}

	// Verify controller metrics recorded lock conflicts, freeze, and snapshot/clone ops.
	mfs, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(mfs))
	for _, mf := range mfs {
		names = append(names, mf.GetName())
	}
	for _, wantMetric := range []string{
		"loop_csi_lock_conflicts_total",
		"loop_csi_freeze_operations_total",
		"loop_csi_snapshot_operations_total",
	} {
		if !slices.Contains(names, wantMetric) {
			t.Errorf("missing metric %q in gathered families %v", wantMetric, names)
		}
	}
}

func TestErrFreezeExpiredAndCancelMapping(t *testing.T) {
	ctx := context.Background()
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &ctrlTestRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		FreezeTimeout:      60 * time.Millisecond,
		FreezeWait:         time.Second,
		CopyBandwidthLimit: 4096, // 4 KiB/s forces 256 KiB copy to exceed 60ms freeze window.
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}

	const expireVol = "vol-expire"
	volResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               expireVol,
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatal(err)
	}
	img := imagePath(pool, expireVol)
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, wErr := f.WriteAt(bytes.Repeat([]byte{0x3c}, 256<<10), 4096); wErr != nil {
		_ = f.Close()
		t.Fatal(wErr)
	}
	if cErr := f.Close(); cErr != nil {
		t.Fatal(cErr)
	}
	// Mark volume leased by a node so live copy triggers freeze.
	if err := writeLease(leasePath(pool, expireVol), &Lease{
		Node:      testNodeA,
		VolumeID:  volResp.GetVolume().GetVolumeId(),
		Heartbeat: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate node acknowledging freeze but timing out while copy is still running.
	stopAck := startMockFreezeAck(t, volumeDir(pool, expireVol))
	_, snapErr := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-expire",
		SourceVolumeId: volResp.GetVolume().GetVolumeId(),
		Parameters:     map[string]string{ParamAllowLiveCopy: testBoolTrue},
	})
	stopAck()
	wantCode(t, snapErr, codes.Aborted, "CreateSnapshot ErrFreezeExpired mapped to Aborted")

	// Simulate early thaw (ack deleted before copy completes) on live clone -> Aborted.
	ctrlEarly := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		FreezeTimeout:      5 * time.Second,
		FreezeWait:         time.Second,
		CopyBandwidthLimit: 256 << 10,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	volDir := volumeDir(pool, expireVol)
	earlyCtx, stopEarly := context.WithCancel(ctx)
	t.Cleanup(stopEarly)
	doneEarly := make(chan struct{})
	go func() {
		defer close(doneEarly)
		for earlyCtx.Err() == nil {
			b, rErr := os.ReadFile(freezeReqPath(volDir))
			if rErr == nil {
				var req freezeRequest
				if json.Unmarshal(b, &req) == nil && req.ID != "" {
					ackBytes, _ := json.Marshal(freezeAck{ID: req.ID, Node: testNodeA})
					_ = writeFileAtomic(freezeAckPath(volDir), ackBytes)
					time.Sleep(150 * time.Millisecond)
					_ = os.Remove(freezeAckPath(volDir))
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	_, cloneErr := ctrlEarly.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-expire-clone",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:           testPoolShared,
			ParamAllowLiveClone: testBoolTrue,
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: volResp.GetVolume().GetVolumeId()},
			},
		},
	})
	stopEarly()
	<-doneEarly
	wantCode(t, cloneErr, codes.Aborted, "live clone ErrFreezeExpired mapped to Aborted")

	// Cancelled caller context maps to codes.Canceled.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, cErr := ctrlEarly.CreateSnapshot(cancelCtx, &csi.CreateSnapshotRequest{
		Name:           "snap-cancel",
		SourceVolumeId: volResp.GetVolume().GetVolumeId(),
		Parameters:     map[string]string{ParamAllowLiveCopy: testBoolTrue},
	})
	wantCode(t, cErr, codes.Canceled, "cancelled CreateSnapshot mapped to Canceled")
}

func TestControllerStartGCAndPoolMetricSamples(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	goodPool := Pool{Name: ctrlTestPoolAlpha, Path: t.TempDir()}
	badPool := Pool{Name: ctrlTestPoolBeta, Path: filepath.Join(t.TempDir(), "missing-pool-dir")}
	pools, err := NewPools([]Pool{badPool, goodPool})
	if err != nil {
		t.Fatal(err)
	}
	metrics := NewMetrics()
	ctrl := &ControllerServer{
		Pools:                 pools,
		OrphanCleanupInterval: 15 * time.Millisecond,
		OrphanMinAge:          time.Hour,
		Metrics:               metrics,
		Log:                   logr.Discard(),
		Now:                   func() time.Time { return now },
		AllowUnsharedPools:    true,
	}

	// PoolMetricSamples returns deterministic sorted list with usability and capacity.
	samples := ctrl.PoolMetricSamples()
	if len(samples) != 2 {
		t.Fatalf("len(PoolMetricSamples) = %d, want 2", len(samples))
	}
	if samples[0].Pool != ctrlTestPoolAlpha || !samples[0].Usable || samples[0].TotalBytes <= 0 {
		t.Errorf("sample[0] = %+v", samples[0])
	}
	if samples[1].Pool != ctrlTestPoolBeta || samples[1].Usable || samples[1].TotalBytes != 0 {
		t.Errorf("sample[1] = %+v", samples[1])
	}

	// Create stale and fresh orphan files in goodPool.
	volDir := filepath.Join(goodPool.Path, "gc-vol")
	staleFile := filepath.Join(volDir, ".disk.img.creating-stale")
	freshFile := filepath.Join(volDir, ".disk.img.creating-fresh")
	writeFileWithAge(t, staleFile, []byte("old"), now.Add(-2*time.Hour))
	writeFileWithAge(t, freshFile, []byte("new"), now.Add(-5*time.Minute))

	// Zero interval returns immediately.
	ctrlZero := &ControllerServer{Pools: pools, OrphanCleanupInterval: 0}
	ctrlZero.StartGC(context.Background())

	gcCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctrl.StartGC(gcCtx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, sErr := os.Stat(staleFile); os.IsNotExist(sErr) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if _, sErr := os.Stat(staleFile); !os.IsNotExist(sErr) {
		t.Errorf("stale orphan file survived StartGC: %v", sErr)
	}
	if _, fErr := os.Stat(freshFile); fErr != nil {
		t.Errorf("fresh temp file was removed by StartGC: %v", fErr)
	}

	body := scrapeMetricsOK(t, newMetricsHandler(metrics.Registry()), metricsTestPath)
	if !strings.Contains(body, "loop_csi_orphan_files_cleaned_total 1") {
		t.Errorf("expected orphan metric count 1 in:\n%s", body)
	}
}

func TestRegenerateFSUUIDLegacyFallback(t *testing.T) {
	ctx := context.Background()
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &ctrlTestRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}

	extSrc, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "legacy-ext4-src",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatal(err)
	}
	xfsCap := newMountCap(string(FSTypeXFS), nil, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)
	xfsSrc, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "legacy-xfs-src",
		VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	if err != nil {
		t.Fatal(err)
	}

	runner.errFn = func(name string, _ []string) error {
		switch name {
		case cmdTune2fs:
			return errors.New("This operation requires a freshly checked filesystem. Please run e2fsck -f on the filesystem.")
		case cmdXFSAdmin:
			return errors.New("xfs_admin failed")
		default:
			return nil
		}
	}

	if _, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "legacy-ext4-clone",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: extSrc.GetVolume().GetVolumeId()},
			},
		},
	}); err != nil {
		t.Fatalf("expected graceful ext4 legacy UUID fallback, got: %v", err)
	}

	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "legacy-xfs-clone",
		VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: xfsSrc.GetVolume().GetVolumeId()},
			},
		},
	})
	wantCode(t, err, codes.Internal, "XFS UUID regeneration failure must not be ignored")
}
