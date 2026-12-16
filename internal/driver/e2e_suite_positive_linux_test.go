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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
)

// TestE2EGRPCFullContractAndCLI drives real Identity, Controller, and Node
// gRPC services over Unix domain sockets, validates every CSI contract RPC
// (info, capabilities, probe, capacity, pagination, idempotency, expand,
// live modify, snapshots, stats), scrapes /healthz and /metrics, and runs the
// compiled loop-csi inspect CLI against the live pool.
func TestE2EGRPCFullContractAndCLI(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:         e2eCustomDriver,
		enableTopology:     true,
		allowUnshared:      true,
		maxVolumesPerNode:  128,
		poolReservePercent: 10,
		overprovisionRatio: 2.0,
		leaseInterval:      200 * time.Millisecond,
		freezePollInterval: 25 * time.Millisecond,
	})
	bin := buildLoopCSIBinary(t)
	topoKey := TopologyKey(e2eCustomDriver, testPoolE2E)

	verifyIdentityAndCapacityContract(t, c, topoKey)
	vols := verifyVolumeCreateValidateListContract(t, c, topoKey)
	t0 := verifyLiveMountModifyExpandContract(t, c, vols[0])
	snaps := verifySnapshotListContract(t, c, vols)
	verifyMetricsAndInspectCLI(t, c, bin, vols, "pvc-contract-2")
	teardownContractResources(t, c, vols, snaps, t0)

	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyIdentityAndCapacityContract(t *testing.T, c *e2eGRPCCluster, topoKey string) {
	t.Helper()
	ctx := c.ctx
	info, err := c.ctrlID.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil || info.GetName() != e2eCustomDriver || info.GetVendorVersion() != e2eVersion {
		t.Fatalf("GetPluginInfo = %+v, %v", info, err)
	}
	pcaps, err := c.ctrlID.GetPluginCapabilities(ctx, &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetPluginCapabilities: %v", err)
	}
	var hasCtrlSvc, hasOnlineExpand, hasTopo bool
	for _, cap := range pcaps.GetCapabilities() {
		switch cap.GetService().GetType() {
		case csi.PluginCapability_Service_CONTROLLER_SERVICE:
			hasCtrlSvc = true
		case csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS:
			hasTopo = true
		}
		if cap.GetVolumeExpansion().GetType() == csi.PluginCapability_VolumeExpansion_ONLINE {
			hasOnlineExpand = true
		}
	}
	if !hasCtrlSvc || !hasOnlineExpand || !hasTopo {
		t.Fatalf("GetPluginCapabilities missing caps: ctrl=%v expand=%v topo=%v", hasCtrlSvc, hasOnlineExpand, hasTopo)
	}
	if ccaps, err := c.ctrl.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{}); err != nil || len(ccaps.GetCapabilities()) < 7 {
		t.Fatalf("ControllerGetCapabilities = %+v, %v", ccaps, err)
	}
	ncaps, err := c.nodeA.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("NodeGetCapabilities: %v", err)
	}
	var hasExpand, hasStats, hasCond bool
	for _, cap := range ncaps.GetCapabilities() {
		switch cap.GetRpc().GetType() {
		case csi.NodeServiceCapability_RPC_EXPAND_VOLUME:
			hasExpand = true
		case csi.NodeServiceCapability_RPC_GET_VOLUME_STATS:
			hasStats = true
		case csi.NodeServiceCapability_RPC_VOLUME_CONDITION:
			hasCond = true
		}
	}
	if !hasExpand || !hasStats || !hasCond {
		t.Fatalf("NodeGetCapabilities missing expected RPCs: %+v", ncaps)
	}
	ninfo, err := c.nodeA.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil || ninfo.GetNodeId() != testNodeA || ninfo.GetMaxVolumesPerNode() != 128 ||
		ninfo.GetAccessibleTopology().GetSegments()[topoKey] != strTrue {
		t.Fatalf("NodeGetInfo unexpected: %+v, %v", ninfo, err)
	}
	capResp, err := c.ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters:         map[string]string{ParamPool: testPoolE2E},
		AccessibleTopology: &csi.Topology{Segments: map[string]string{topoKey: strTrue}},
	})
	if err != nil || capResp.GetAvailableCapacity() <= 0 {
		t.Fatalf("GetCapacity = %+v, %v", capResp, err)
	}
	zeroCap, err := c.ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters:         map[string]string{ParamPool: testPoolE2E},
		AccessibleTopology: &csi.Topology{Segments: map[string]string{topoKey: testBoolFalse}},
	})
	if err != nil || zeroCap.GetAvailableCapacity() != 0 {
		t.Fatalf("GetCapacity mismatched topology = %+v, %v; want 0", zeroCap, err)
	}
}

func verifyVolumeCreateValidateListContract(t *testing.T, c *e2eGRPCCluster, topoKey string) []*csi.Volume {
	t.Helper()
	ctx := c.ctx
	volNames := []string{"pvc-contract-1", "pvc-contract-2", "pvc-contract-3"}
	vols := make([]*csi.Volume, 0, len(volNames))
	for _, name := range volNames {
		resp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               name,
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			Parameters:         map[string]string{ParamPool: testPoolE2E},
		})
		if err != nil {
			t.Fatalf("CreateVolume(%s): %v", name, err)
		}
		v := resp.GetVolume()
		if len(v.GetAccessibleTopology()) == 0 || v.GetAccessibleTopology()[0].GetSegments()[topoKey] != strTrue {
			t.Fatalf("CreateVolume(%s) missing topology %s: %+v", name, topoKey, v.GetAccessibleTopology())
		}
		vols = append(vols, v)
	}
	idemResp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               volNames[0],
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:         map[string]string{ParamPool: testPoolE2E},
	})
	if err != nil || idemResp.GetVolume().GetVolumeId() != vols[0].GetVolumeId() {
		t.Fatalf("CreateVolume idempotent = %+v, %v", idemResp, err)
	}
	valOK, err := c.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           vols[0].GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap, e2eMountCap(string(FSTypeExt4), nil, true)},
		VolumeContext:      vols[0].GetVolumeContext(),
	})
	if err != nil || valOK.GetConfirmed() == nil {
		t.Fatalf("ValidateVolumeCapabilities valid = %+v, %v", valOK, err)
	}
	valBad, err := c.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           vols[0].GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{e2eBlockCap(false)},
		VolumeContext:      vols[0].GetVolumeContext(),
	})
	if err != nil || valBad.GetConfirmed() != nil {
		t.Fatalf("ValidateVolumeCapabilities block on fs vol = %+v, %v; want unconfirmed", valBad, err)
	}

	var listedVols []string
	for token := ""; ; {
		lr, err := c.ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{MaxEntries: 2, StartingToken: token})
		if err != nil {
			t.Fatalf("ListVolumes(token=%q): %v", token, err)
		}
		for _, e := range lr.GetEntries() {
			listedVols = append(listedVols, e.GetVolume().GetVolumeId())
		}
		if lr.GetNextToken() == "" {
			break
		}
		token = lr.GetNextToken()
	}
	if len(listedVols) != len(vols) {
		t.Fatalf("ListVolumes paginated got %d entries (%v), want %d", len(listedVols), listedVols, len(vols))
	}
	return vols
}

func verifyLiveMountModifyExpandContract(t *testing.T, c *e2eGRPCCluster, vol *csi.Volume) string {
	t.Helper()
	ctx := c.ctx
	t0 := c.target("contract-0")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: t0, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	if err := os.WriteFile(filepath.Join(t0, "hello.txt"), []byte("grpc-contract-ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stats, err := c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId(), VolumePath: t0})
	if err != nil || stats.GetVolumeCondition().GetAbnormal() || len(stats.GetUsage()) < 2 || stats.GetUsage()[0].GetTotal() <= 0 {
		t.Fatalf("NodeGetVolumeStats = %+v, %v", stats, err)
	}

	if _, err := c.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: vol.GetVolumeId(),
		MutableParameters: map[string]string{
			ParamTrimOnUnmount: testBoolFalse,
			ParamTrimMinLength: "2097152",
			ParamTrimInterval:  "15m",
		},
	}); err != nil {
		t.Fatalf("ControllerModifyVolume: %v", err)
	}
	vid0, _ := ParseVolumeID(vol.GetVolumeId())
	reloaded := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(30 * time.Millisecond) {
		nv := c.nodeASrv.get(vid0)
		if nv == nil {
			continue
		}
		nv.mu.Lock()
		ok := !nv.TrimOnUnmount && nv.TrimMinLength == 2097152 && nv.TrimInterval == 15*time.Minute
		nv.mu.Unlock()
		if ok {
			reloaded = true
			break
		}
	}
	if !reloaded {
		t.Fatalf("node-a did not hot-reload attrs.json after ControllerModifyVolume")
	}

	expResp, err := c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	})
	if err != nil || !expResp.GetNodeExpansionRequired() || expResp.GetCapacityBytes() != 2<<30 {
		t.Fatalf("ControllerExpandVolume = %+v, %v", expResp, err)
	}
	if _, err := c.nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: t0, CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err != nil {
		t.Fatalf("NodeExpandVolume: %v", err)
	}
	statsAfter, err := c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId(), VolumePath: t0})
	if err != nil || statsAfter.GetUsage()[0].GetTotal() < 1800<<20 {
		t.Fatalf("NodeGetVolumeStats after expand = %+v, %v", statsAfter, err)
	}
	return t0
}

func verifySnapshotListContract(t *testing.T, c *e2eGRPCCluster, vols []*csi.Volume) []*csi.Snapshot {
	t.Helper()
	ctx := c.ctx
	snap1, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-contract-1", SourceVolumeId: vols[0].GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue},
	})
	if err != nil || !snap1.GetSnapshot().GetReadyToUse() {
		t.Fatalf("CreateSnapshot(snap-contract-1) = %+v, %v", snap1, err)
	}
	snap1Idem, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-contract-1", SourceVolumeId: vols[0].GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue},
	})
	if err != nil || snap1Idem.GetSnapshot().GetSnapshotId() != snap1.GetSnapshot().GetSnapshotId() {
		t.Fatalf("CreateSnapshot idempotent = %+v, %v", snap1Idem, err)
	}
	snap2, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "snap-contract-2", SourceVolumeId: vols[1].GetVolumeId()})
	if err != nil {
		t.Fatal(err)
	}
	snap3, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "snap-contract-3", SourceVolumeId: vols[1].GetVolumeId()})
	if err != nil {
		t.Fatal(err)
	}
	if byID, err := c.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: snap1.GetSnapshot().GetSnapshotId()}); err != nil || len(byID.GetEntries()) != 1 {
		t.Fatalf("ListSnapshots(byID) = %+v, %v", byID, err)
	}
	if bySrc, err := c.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SourceVolumeId: vols[1].GetVolumeId()}); err != nil || len(bySrc.GetEntries()) != 2 {
		t.Fatalf("ListSnapshots(bySrc) = %+v, %v; want 2", bySrc, err)
	}
	var allSnaps []string
	for token := ""; ; {
		ls, err := c.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 2, StartingToken: token})
		if err != nil {
			t.Fatalf("ListSnapshots(token=%q): %v", token, err)
		}
		for _, e := range ls.GetEntries() {
			allSnaps = append(allSnaps, e.GetSnapshot().GetSnapshotId())
		}
		if ls.GetNextToken() == "" {
			break
		}
		token = ls.GetNextToken()
	}
	if len(allSnaps) != 3 {
		t.Fatalf("ListSnapshots paginated = %v, want 3", allSnaps)
	}
	return []*csi.Snapshot{snap1.GetSnapshot(), snap2.GetSnapshot(), snap3.GetSnapshot()}
}

func verifyMetricsAndInspectCLI(t *testing.T, c *e2eGRPCCluster, bin string, vols []*csi.Volume, staleVolName string) {
	t.Helper()
	ctrlMetricsBody := waitForHTTP200(t, c.ctrlMetric+"/metrics", 5*time.Second)
	for _, want := range []string{"loop_csi_rpc_requests_total", "loop_csi_pool_bytes_total", "loop_csi_pool_bytes_available", "loop_csi_pool_usable"} {
		if !strings.Contains(ctrlMetricsBody, want) {
			t.Errorf("controller /metrics missing %q", want)
		}
	}
	nodeMetricsBody := waitForHTTP200(t, c.nodeMetric+"/metrics", 5*time.Second)
	for _, want := range []string{"loop_csi_rpc_requests_total", "loop_csi_node_published_volumes"} {
		if !strings.Contains(nodeMetricsBody, want) {
			t.Errorf("node /metrics missing %q", want)
		}
	}
	staleTmp := filepath.Join(volumeDir(c.pool, staleVolName), ".disk.img.creating-cli-stale")
	if err := os.WriteFile(staleTmp, []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(staleTmp, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	inspectOut, err := exec.Command(bin, "inspect", "--allow-unshared-pools", "--json", "--pool", testPoolE2E+"="+c.pool.Path).CombinedOutput()
	if err != nil {
		t.Fatalf("loop-csi inspect --json: %v\n%s", err, inspectOut)
	}
	var cliReports []PoolReport
	if err := json.Unmarshal(inspectOut, &cliReports); err != nil || len(cliReports) != 1 || len(cliReports[0].Volumes) != len(vols) {
		t.Fatalf("CLI inspect decoded = %+v, err=%v", cliReports, err)
	}
	if cleanOut, err := exec.Command(bin, "inspect", "--allow-unshared-pools", "--clean-temp", "--min-age", "1h", "--pool", testPoolE2E+"="+c.pool.Path).CombinedOutput(); err != nil {
		t.Fatalf("loop-csi inspect --clean-temp: %v\n%s", err, cleanOut)
	}
	if _, err := os.Lstat(staleTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CLI inspect --clean-temp did not remove %s: %v", staleTmp, err)
	}
}

func teardownContractResources(t *testing.T, c *e2eGRPCCluster, vols []*csi.Volume, snaps []*csi.Snapshot, t0 string) {
	t.Helper()
	ctx := c.ctx
	for range 2 {
		if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vols[0].GetVolumeId(), TargetPath: t0}); err != nil {
			t.Fatalf("NodeUnpublishVolume: %v", err)
		}
	}
	for _, s := range snaps {
		if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: s.GetSnapshotId()}); err != nil {
			t.Fatalf("DeleteSnapshot(%s): %v", s.GetSnapshotId(), err)
		}
	}
	if _, err := c.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snaps[0].GetSnapshotId()}); err != nil {
		t.Fatalf("idempotent DeleteSnapshot: %v", err)
	}
	for _, v := range vols {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: v.GetVolumeId()}); err != nil {
			t.Fatalf("DeleteVolume(%s): %v", v.GetVolumeId(), err)
		}
	}
	if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vols[0].GetVolumeId()}); err != nil {
		t.Fatalf("idempotent DeleteVolume: %v", err)
	}
}

// TestE2EMultiTargetSharingAndReadOnlyLifecycle verifies same-node RW sharing,
// SINGLE_NODE_SINGLE_WRITER enforcement, cross-node + multi-target RO mount
// and raw-mode reader lifecycles, reader fencing of writers, offline copies
// while readers exist, and mountGroup (fsGroup) application on raw volumes.
func TestE2EMultiTargetSharingAndReadOnlyLifecycle(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	vol := verifyMultiTargetRWAndSinglePodMode(t, c)
	snapRO, cloneRO := verifyMultiNodeReadOnlyLifecycle(t, c, vol)
	rawVol := verifyMultiTargetRawReaderWithMountGroup(t, c)

	if _, err := c.ctrl.DeleteSnapshot(c.ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapRO.GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{vol.GetVolumeId(), cloneRO.GetVolumeId(), rawVol.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(c.ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func verifyMultiTargetRWAndSinglePodMode(t *testing.T, c *e2eGRPCCluster) *csi.Volume {
	t.Helper()
	ctx := c.ctx
	vol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-multi-target", rwCap, map[string]string{ParamPool: testPoolE2E})

	multiCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: string(FSTypeExt4)}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER},
	}
	singlePodCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: string(FSTypeExt4)}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER},
	}

	t1, t2 := c.target("rw-1"), c.target("rw-2")
	for _, tp := range []string{t1, t2} {
		if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), TargetPath: tp, VolumeCapability: multiCap, VolumeContext: vol.GetVolumeContext(),
		}); err != nil {
			t.Fatalf("publish rw %s: %v", tp, err)
		}
	}
	if err := os.WriteFile(filepath.Join(t1, "shared.txt"), []byte("from-t1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(t2, "shared.txt")); err != nil || string(got) != "from-t1" {
		t.Fatalf("t2 read = %q, %v", got, err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: t1}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(t2, "after-t1.txt"), []byte("still-alive"), 0o644); err != nil {
		t.Fatalf("t2 write after t1 unpublish: %v", err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: t2}); err != nil {
		t.Fatal(err)
	}

	ts1, ts2 := c.target("single-1"), c.target("single-2")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: ts1, VolumeCapability: singlePodCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish single-pod ts1: %v", err)
	}
	_, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: ts2, VolumeCapability: singlePodCap, VolumeContext: vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.FailedPrecondition, "second target on SINGLE_NODE_SINGLE_WRITER")
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: ts1}); err != nil {
		t.Fatal(err)
	}
	return vol
}

func verifyMultiNodeReadOnlyLifecycle(t *testing.T, c *e2eGRPCCluster, vol *csi.Volume) (*csi.Snapshot, *csi.Volume) {
	t.Helper()
	ctx := c.ctx
	roCap := e2eMountCap(string(FSTypeExt4), nil, true)
	roA1, roA2, roB := c.target("ro-a1"), c.target("ro-a2"), c.target("ro-b")
	for _, tc := range []struct {
		node   csi.NodeClient
		target string
	}{{c.nodeA, roA1}, {c.nodeA, roA2}, {c.nodeB, roB}} {
		if _, err := tc.node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), TargetPath: tc.target, VolumeCapability: roCap, Readonly: true, VolumeContext: vol.GetVolumeContext(),
		}); err != nil {
			t.Fatalf("publish RO %s: %v", tc.target, err)
		}
		if got, err := os.ReadFile(filepath.Join(tc.target, "after-t1.txt")); err != nil || string(got) != "still-alive" {
			t.Fatalf("RO read %s = %q, %v", tc.target, got, err)
		}
		if err := os.WriteFile(filepath.Join(tc.target, "ro-nope"), []byte("x"), 0o644); err == nil {
			t.Fatalf("RO target %s was writable", tc.target)
		}
	}
	_, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: c.target("rw-blocked"), VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.FailedPrecondition, "RW writer while RO readers exist")

	snapRO, err := c.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "snap-during-ro", SourceVolumeId: vol.GetVolumeId()})
	if err != nil {
		t.Fatalf("non-live snapshot while RO readers exist: %v", err)
	}
	cloneRO, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-clone-during-ro", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}},
	})
	if err != nil {
		t.Fatalf("non-live clone while RO readers exist: %v", err)
	}

	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: roA1}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(roA2, "after-t1.txt")); err != nil || string(got) != "still-alive" {
		t.Fatalf("roA2 broken after roA1 unpublish: %q, %v", got, err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: roA2}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: roB}); err != nil {
		t.Fatal(err)
	}
	rwAfter := c.target("rw-after-ro")
	if _, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: rwAfter, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("writer after RO readers left: %v", err)
	}
	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: vol.GetVolumeId(), TargetPath: rwAfter}); err != nil {
		t.Fatal(err)
	}
	return snapRO.GetSnapshot(), cloneRO.GetVolume()
}

func verifyMultiTargetRawReaderWithMountGroup(t *testing.T, c *e2eGRPCCluster) *csi.Volume {
	t.Helper()
	ctx := c.ctx
	rawVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-multi-raw", rwCap, map[string]string{
		ParamPool: testPoolE2E, ParamReadOnlyMode: string(ReadOnlyRaw),
	})
	rawW := c.target("raw-init-w")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: rawVol.GetVolumeId(), TargetPath: rawW, VolumeCapability: rwCap, VolumeContext: rawVol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rawW, "marker"), []byte("raw-multi-ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: rawVol.GetVolumeId(), TargetPath: rawW}); err != nil {
		t.Fatal(err)
	}

	rawGroupCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{
			FsType:           string(FSTypeExt4),
			VolumeMountGroup: "2345",
		}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY},
	}
	rA1, rA2, rB := c.target("raw-a1"), c.target("raw-a2"), c.target("raw-b")
	for _, tc := range []struct {
		node   csi.NodeClient
		target string
	}{{c.nodeA, rA1}, {c.nodeA, rA2}, {c.nodeB, rB}} {
		if _, err := tc.node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: rawVol.GetVolumeId(), TargetPath: tc.target, VolumeCapability: rawGroupCap, Readonly: true, VolumeContext: rawVol.GetVolumeContext(),
		}); err != nil {
			t.Fatalf("raw publish %s: %v", tc.target, err)
		}
		diskPath := filepath.Join(tc.target, ImageName)
		if out, err := exec.Command("debugfs", "-R", "cat /marker", diskPath).Output(); err != nil || string(out) != "raw-multi-ok\n" {
			t.Fatalf("debugfs %s = %q, %v", diskPath, out, err)
		}
		if _, err := os.Lstat(filepath.Join(tc.target, VolumeMetaName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("raw target %s exposed sibling %s", tc.target, VolumeMetaName)
		}
		if f, wErr := os.OpenFile(diskPath, os.O_RDWR, 0); wErr == nil {
			_ = f.Close()
			t.Fatalf("raw target %s was writable", diskPath)
		}
	}
	var rawSt syscall.Stat_t
	if err := syscall.Stat(imagePath(c.pool, "pvc-multi-raw"), &rawSt); err != nil || rawSt.Gid != 2345 {
		t.Fatalf("raw image GID = %d (err=%v), want 2345", rawSt.Gid, err)
	}
	_, err := c.nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: rawVol.GetVolumeId(), TargetPath: c.target("raw-w-blocked"), VolumeCapability: rwCap, VolumeContext: rawVol.GetVolumeContext(),
	})
	wantCode(t, err, codes.FailedPrecondition, "writer while raw readers exist")

	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: rawVol.GetVolumeId(), TargetPath: rA1}); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("debugfs", "-R", "cat /marker", filepath.Join(rA2, ImageName)).Output(); err != nil || string(out) != "raw-multi-ok\n" {
		t.Fatalf("rA2 broken after rA1 unpublish: %q, %v", out, err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: rawVol.GetVolumeId(), TargetPath: rA2}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeB.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: rawVol.GetVolumeId(), TargetPath: rB}); err != nil {
		t.Fatal(err)
	}
	return rawVol
}

// TestE2EInlineEphemeralAndMultiPool exercises real-kernel CSI inline ephemeral
// volumes (lifecycle, size cap, immediate cleanup on unpublish) and multi-pool
// topology routing & cross-pool name collision enforcement.
func TestE2EInlineEphemeralAndMultiPool(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:       e2eCustomDriver,
		extraPools:       []string{e2ePoolA, e2ePoolB},
		enableTopology:   true,
		allowUnshared:    true,
		maxEphemeralSize: 2 << 30,
	})
	ctx := c.ctx

	_, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: "csi-eph-too-big", TargetPath: c.target("eph-over"), VolumeCapability: rwCap,
		VolumeContext: map[string]string{csiParamEphemeral: strTrue, ParamPool: e2ePoolA, ParamEphemeralSize: e2eSize4Gi},
	})
	wantCode(t, err, codes.OutOfRange, "inline ephemeral exceeding max size")

	ephTarget := c.target("eph-ok")
	const ephID = "csi-e2e-inline-vol-01"
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: ephID, TargetPath: ephTarget, VolumeCapability: rwCap,
		VolumeContext: map[string]string{csiParamEphemeral: strTrue, ParamPool: e2ePoolA, ParamEphemeralSize: e2eSize1Gi},
	}); err != nil {
		t.Fatalf("publish inline ephemeral: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ephTarget, "scratch.dat"), []byte("ephemeral-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if st, err := c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: ephID, VolumePath: ephTarget}); err != nil || st.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("inline ephemeral stats = %+v, %v", st, err)
	}
	ephDir := ephemeralVolumeDir(c.pools[e2ePoolA], sanitizeEphemeralName(ephID))
	if _, err := os.Stat(filepath.Join(ephDir, ImageName)); err != nil {
		t.Fatalf("expected inline ephemeral image at %s: %v", ephDir, err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: ephID, TargetPath: ephTarget}); err != nil {
		t.Fatalf("unpublish inline ephemeral: %v", err)
	}
	if _, err := os.Lstat(ephDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ephemeral dir %s not cleaned on unpublish: %v", ephDir, err)
	}

	vA := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-shared-name", rwCap, map[string]string{ParamPool: e2ePoolA})
	_, err = c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-shared-name", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize}, Parameters: map[string]string{ParamPool: e2ePoolB},
	})
	wantCode(t, err, codes.AlreadyExists, "cross-pool volume name collision")

	vB := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-only-b", rwCap, map[string]string{ParamPool: e2ePoolB})
	if vA.GetAccessibleTopology()[0].GetSegments()[TopologyKey(e2eCustomDriver, e2ePoolA)] != strTrue ||
		vB.GetAccessibleTopology()[0].GetSegments()[TopologyKey(e2eCustomDriver, e2ePoolB)] != strTrue {
		t.Fatalf("unexpected multi-pool topologies: A=%+v B=%+v", vA.GetAccessibleTopology(), vB.GetAccessibleTopology())
	}

	tA, tB := c.target("mp-a"), c.target("mp-b")
	for _, tc := range []struct {
		v *csi.Volume
		p string
	}{{vA, tA}, {vB, tB}} {
		if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: tc.v.GetVolumeId(), TargetPath: tc.p, VolumeCapability: rwCap, VolumeContext: tc.v.GetVolumeContext(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tc.p, "pool"), []byte(tc.v.GetVolumeId()), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: tc.v.GetVolumeId(), TargetPath: tc.p}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: tc.v.GetVolumeId()}); err != nil {
			t.Fatal(err)
		}
	}
	assertZeroLeaks(t, []string{c.pool.Path, c.pools[e2ePoolA].Path, c.pools[e2ePoolB].Path}, c.stateDirs, []string{c.targetRoot}, "")
}

// TestE2ELiveCloneAndEncryptedClone verifies live volume-to-volume cloning
// (ext4 under real kernel FIFREEZE) and LUKS2-encrypted XFS volume cloning
// with deferred uuid.pending settlement and concurrent mounting.
func TestE2ELiveCloneAndEncryptedClone(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:         e2eCustomDriver,
		allowUnshared:      true,
		freezePollInterval: 25 * time.Millisecond,
	})
	verifyLiveExt4Clone(t, c)
	verifyEncryptedXFSClone(t, c)

	mapperPrefix := fmt.Sprintf("loop-csi-%s-", shortDriverHash(e2eCustomDriver))
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, mapperPrefix)
}

func verifyLiveExt4Clone(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	ctx := c.ctx
	src := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-live-clone-src", rwCap, map[string]string{ParamPool: testPoolE2E})
	tSrc := c.target("live-clone-src")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: src.GetVolumeId(), TargetPath: tSrc, VolumeCapability: rwCap, VolumeContext: src.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tSrc, "live.txt"), []byte("live-clone-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	_, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-live-clone-refused", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize}, Parameters: map[string]string{ParamPool: testPoolE2E},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: src.GetVolumeId()},
		}},
	})
	if err != nil {
		wantCode(t, err, codes.FailedPrecondition, "live clone without allowLiveClone")
	} else {
		_, _ = c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: testPoolE2E + "/pvc-live-clone-refused"})
	}

	cloneResp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-live-clone-dst", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamAllowLiveClone: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: src.GetVolumeId()},
		}},
	})
	if err != nil {
		t.Fatalf("live clone ext4: %v", err)
	}
	clone := cloneResp.GetVolume()
	tClone := c.target("live-clone-dst")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: clone.GetVolumeId(), TargetPath: tClone, VolumeCapability: rwCap, VolumeContext: clone.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish live clone next to source: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(tClone, "live.txt")); err != nil || string(got) != "live-clone-data" {
		t.Fatalf("live clone data = %q, %v", got, err)
	}
	if ext4UUIDOf(t, imagePath(c.pool, "pvc-live-clone-src")) == ext4UUIDOf(t, imagePath(c.pool, "pvc-live-clone-dst")) {
		t.Fatal("live clone shares ext4 UUID with source")
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: clone.GetVolumeId(), TargetPath: tClone}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: src.GetVolumeId(), TargetPath: tSrc}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{clone.GetVolumeId(), src.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
}

func verifyEncryptedXFSClone(t *testing.T, c *e2eGRPCCluster) {
	t.Helper()
	if _, err := exec.LookPath(cmdMkfsXFS); err != nil {
		return
	}
	if _, err := exec.LookPath(cmdCryptset); err != nil {
		return
	}
	if _, err := os.Stat("/dev/mapper/control"); err != nil {
		return
	}
	ctx := c.ctx
	xfsCap := e2eMountCap(string(FSTypeXFS), nil, false)
	secrets := map[string]string{e2eSecretKey: testCryptPassphrase}
	encSrc := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-enc-xfs-src", xfsCap, map[string]string{
		ParamPool: testPoolE2E, ParamFsType: string(FSTypeXFS), ParamEncrypted: strTrue,
	})
	tEncSrc := c.target("enc-xfs-src")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: encSrc.GetVolumeId(), TargetPath: tEncSrc, VolumeCapability: xfsCap,
		VolumeContext: encSrc.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		if isDMCryptUnsupported(err) {
			_, _ = c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: encSrc.GetVolumeId()})
			return
		}
		t.Fatalf("publish encrypted XFS src: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tEncSrc, "enc.txt"), []byte(e2eSecretMarker), 0o600); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: encSrc.GetVolumeId(), TargetPath: tEncSrc}); err != nil {
		t.Fatal(err)
	}

	encCloneResp, err := c.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-enc-xfs-clone", VolumeCapabilities: []*csi.VolumeCapability{xfsCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		Parameters:    map[string]string{ParamPool: testPoolE2E, ParamFsType: string(FSTypeXFS), ParamEncrypted: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: encSrc.GetVolumeId()},
		}},
	})
	if err != nil {
		t.Fatalf("clone encrypted XFS: %v", err)
	}
	encClone := encCloneResp.GetVolume()
	pendingMarker := filepath.Join(volumeDir(c.pool, "pvc-enc-xfs-clone"), UUIDPendingName)
	if _, err := os.Lstat(pendingMarker); err != nil {
		t.Fatalf("expected %s on cloned encrypted XFS volume: %v", UUIDPendingName, err)
	}

	tEncSrc2, tEncClone := c.target("enc-xfs-src2"), c.target("enc-xfs-clone")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: encSrc.GetVolumeId(), TargetPath: tEncSrc2, VolumeCapability: xfsCap,
		VolumeContext: encSrc.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		t.Fatalf("re-publish encrypted XFS src: %v", err)
	}
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: encClone.GetVolumeId(), TargetPath: tEncClone, VolumeCapability: xfsCap,
		VolumeContext: encClone.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		t.Fatalf("publish encrypted XFS clone alongside source: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(tEncClone, "enc.txt")); err != nil || string(got) != e2eSecretMarker {
		t.Fatalf("encrypted XFS clone data = %q, %v", got, err)
	}
	if _, err := os.Lstat(pendingMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uuid.pending not removed after encrypted XFS clone publish: %v", err)
	}
	assertFileLacksPlaintext(t, imagePath(c.pool, "pvc-enc-xfs-clone"), []byte(e2eSecretMarker))

	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: encClone.GetVolumeId(), TargetPath: tEncClone}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: encSrc.GetVolumeId(), TargetPath: tEncSrc2}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{encClone.GetVolumeId(), encSrc.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
}

func shortDriverHash(driverName string) string {
	cm := NewCryptManagerForDriver(driverName)
	sample := cm.MapperName(VolumeID{Pool: "p", Name: "v"})
	if idx := strings.LastIndexByte(sample, '-'); idx > 0 {
		return strings.TrimPrefix(sample[:idx], "loop-csi-")
	}
	return ""
}
