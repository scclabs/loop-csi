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
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

func TestAuditNBDReleaseLoopsAndLiveDeviceOwnership(t *testing.T) {
	ctx := t.Context()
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
	volA, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-own-a",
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
	volB, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-own-b",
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

	host := newFakeNBDHost()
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

	targetA := filepath.Join(t.TempDir(), "target-a")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volA.GetVolume().GetVolumeId(),
		TargetPath:       targetA,
		VolumeCapability: rwCap,
		VolumeContext:    volA.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	idA, _ := ParseVolumeID(volA.GetVolume().GetVolumeId())
	vA := node.get(idA)
	if vA == nil || vA.Device == "" {
		t.Fatalf("missing vA state: %+v", vA)
	}

	// Simulate stale state for volB pointing at the exact same NBD device now
	// owned by live volA: releaseLoops(staleB) MUST NOT detach volA's NBD!
	staleB := &nodeVolume{
		VolumeID: volB.GetVolume().GetVolumeId(),
		Backend:  IOBackendNBD,
		Device:   vA.Device,
		Image:    imagePath(pool, "nbd-own-b"),
	}
	if detached, err := node.releaseLoops(staleB, logr.Discard()); err != nil || detached {
		t.Fatalf("releaseLoops(staleB) = (%v, %v), want (false, nil)", detached, err)
	}
	if matched, _ := host.NBDMatches(vA.Device, vA.Image); !matched {
		t.Fatal("stale volB releaseLoops detached live volA's NBD device")
	}

	// liveDevice(staleB) MUST return an error instead of returning vA.Device.
	if dev, err := node.liveDevice(staleB); err == nil {
		t.Fatalf("liveDevice(staleB) unexpectedly returned %q without error", dev)
	}
}

func TestAuditNBDRecoverReconnectsBeforeTeardownAndChecksLease(t *testing.T) {
	ctx := t.Context()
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
	createResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-teardown-rec",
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
	vol := createResp.GetVolume()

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
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    vol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	node1.Close()

	// Simulate target unmounted while node plugin was down (len(live) == 0),
	// while v.Mount is still mounted on the paused NBD device.
	_ = host.Unmount(target)

	node2 := &NodeServer{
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
	if err := node2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node2.Close()

	if host.reconnects != 1 {
		t.Fatalf("expected NBD reconnect before teardown with len(live)==0, got reconnects=%d", host.reconnects)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	if node2.get(id) != nil {
		t.Fatal("expected volume with no live targets to be torn down")
	}

	// Lease conflict during reconnect must refuse reconnect and not start heartbeat.
	vol2, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-lease-conflict",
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
	target2 := filepath.Join(t.TempDir(), "target2")
	if _, err := node2.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol2.GetVolume().GetVolumeId(),
		TargetPath:       target2,
		VolumeCapability: rwCap,
		VolumeContext:    vol2.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	id2, _ := ParseVolumeID(vol2.GetVolume().GetVolumeId())
	leaseFile := leasePath(pool, id2.Name)
	node2.Close()

	// Another node now holds a fresh lease on the volume.
	if err := writeLease(leaseFile, &Lease{Node: "node-b", Heartbeat: time.Now().UTC(), VolumeID: id2.String()}); err != nil {
		t.Fatal(err)
	}
	reconnectsBefore := host.reconnects
	node3 := &NodeServer{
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
	if err := node3.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node3.Close()
	if host.reconnects != reconnectsBefore {
		t.Fatalf("expected reconnect refused when another node holds lease, got %d -> %d", reconnectsBefore, host.reconnects)
	}
	if v := node3.get(id2); v != nil && v.heartbeat.Load() != nil {
		t.Fatal("heartbeat started despite failed NBD reconnect")
	}
}

func TestAuditMountInfoEmergencyRO(t *testing.T) {
	line := []byte("42 1 7:0 / /var/lib/kubelet/plugins/loop/mounts/v rw,relatime shared:1 - ext4 /dev/loop0 rw,errors=remount-ro,emergency_ro")
	mp, st, ok := mountLineState(line)
	if !ok || string(mp) != "/var/lib/kubelet/plugins/loop/mounts/v" {
		t.Fatalf("mountLineState = (%q, %+v, %v)", mp, st, ok)
	}
	if !st.Mounted || !st.ReadOnly {
		t.Fatalf("expected emergency_ro to set ReadOnly=true, got %+v", st)
	}
}

func TestAuditLegacyFreezeWindowAndNodeID(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-legacy-win", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	img := imagePath(e.pool, "pvc-legacy-win")

	// 1. Negative LegacyFreezeWindow disables legacy freeze.req polling.
	nodeNeg := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           filepath.Join(t.TempDir(), "s1"),
		Host:               newFakeHost(),
		LegacyFreezeWindow: -1,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := nodeNeg.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer nodeNeg.Close()
	fwNeg := nodeNeg.volumeFreezeWatcher(&nodeVolume{VolumeID: vol.GetVolumeId(), Image: img})
	if fwNeg.legacyActive(time.Now()) {
		t.Fatal("negative LegacyFreezeWindow must disable legacyActive")
	}

	// 2. Non-DNS NodeID keeps legacy freeze.req polling active even past window.
	nodeBadID := &NodeServer{
		NodeID:             "UPPER_NODE",
		Pools:              e.pools,
		StateDir:           filepath.Join(t.TempDir(), "s2"),
		Host:               newFakeHost(),
		LegacyFreezeWindow: time.Millisecond,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := nodeBadID.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer nodeBadID.Close()
	fwBadID := nodeBadID.volumeFreezeWatcher(&nodeVolume{VolumeID: vol.GetVolumeId(), Image: img})
	if !fwBadID.legacyActive(time.Now().Add(time.Hour)) {
		t.Fatal("non-DNS NodeID without inbox must keep legacy freeze polling active")
	}

	// 3. Ephemeral volumes disable freeze polling completely.
	fwEph := nodeNeg.volumeFreezeWatcher(&nodeVolume{VolumeID: "eph-1", Image: img, Ephemeral: true})
	if fwEph.legacyActive(time.Now()) || !fwEph.disabled {
		t.Fatal("ephemeral volume should disable freeze watcher")
	}
}

func TestAuditScanInboxCleansStaleFreezeFiles(t *testing.T) {
	e := newEnv(t)
	node, _ := e.node(testNodeA)
	if err := ensureNodeDirs(e.pool.Path, testNodeA); err != nil {
		t.Fatal(err)
	}
	stale := inboxFreezePath(e.pool.Path, testNodeA, "orphan-vol")
	if err := writeFileAtomic(stale, []byte(`{"id":"stale","durationMs":1000}`)); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-5 * time.Minute)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	p := &agentPool{root: e.pool.Path, vols: map[string]*nodeVolume{}, active: 1}
	node.scanInbox(p)
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("expected stale orphan .freeze file to be removed, stat err=%v", err)
	}
}

func TestAuditXFSIdempotencyAndSnapshotMetaSecurity(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	ctrl := &ControllerServer{
		Pools:              e.pools,
		Runner:             &ctrlTestRunner{t: t},
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}

	// Create XFS source volume and snapshot.
	xfsVol, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "xfs-idem-src",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 2 * MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	if err != nil {
		t.Fatal(err)
	}
	snapResp, err := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "xfs-idem-snap",
		SourceVolumeId: xfsVol.GetVolume().GetVolumeId(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Restore XFS snapshot without explicit fsType AND without CapacityRange
	// (source is 2 GiB > default 1 GiB MinVolumeSize).
	restoreReq := &csi.CreateVolumeRequest{
		Name:               "xfs-idem-restored",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapResp.GetSnapshot().GetSnapshotId()},
			},
		},
	}
	r1, err := ctrl.CreateVolume(ctx, restoreReq)
	if err != nil {
		t.Fatalf("first restore without explicit fsType/capacity: %v", err)
	}
	if r1.GetVolume().GetCapacityBytes() != 2*MinVolumeSize {
		t.Fatalf("restored capacity = %d, want %d", r1.GetVolume().GetCapacityBytes(), 2*MinVolumeSize)
	}
	if r1.GetVolume().GetVolumeContext()[ParamFsType] != string(FSTypeXFS) {
		t.Fatalf("first restore context fsType = %q, want xfs", r1.GetVolume().GetVolumeContext()[ParamFsType])
	}

	// CSI idempotency retry with identical request MUST succeed and preserve fsType=xfs.
	r2, err := ctrl.CreateVolume(ctx, restoreReq)
	if err != nil {
		t.Fatalf("idempotent restore retry failed: %v", err)
	}
	if r2.GetVolume().GetVolumeContext()[ParamFsType] != string(FSTypeXFS) {
		t.Fatalf("retry restore context fsType = %q, want xfs", r2.GetVolume().GetVolumeContext()[ParamFsType])
	}

	// H1: Sharded volume missing volume.json must fail CreateSnapshot with NotFound
	// rather than recording a Block volume as unencrypted Filesystem.
	blkResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-missing-meta",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(volumeMetaPath(e.pool, "blk-missing-meta")); err != nil {
		t.Fatal(err)
	}
	_, err = ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "blk-missing-meta-snap",
		SourceVolumeId: blkResp.GetVolume().GetVolumeId(),
	})
	wantCode(t, err, codes.NotFound, "snapshot of sharded volume without volume.json")
}

func TestAuditControllerCSIComplianceAndPagination(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	v1, err := e.create("pvc-csi-1", 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	// M5: ControllerExpandVolume requires CapacityRange.
	_, err = e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: v1.GetVolumeId(),
	})
	wantCode(t, err, codes.InvalidArgument, "ControllerExpandVolume missing capacity_range")

	// M5: CreateSnapshot returns NotFound for unknown/unparseable source_volume_id,
	// InvalidArgument for empty source_volume_id.
	_, err = e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "s-empty", SourceVolumeId: ""})
	wantCode(t, err, codes.InvalidArgument, "CreateSnapshot empty source_volume_id")
	_, err = e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "s-bad", SourceVolumeId: "no-such-vol"})
	wantCode(t, err, codes.NotFound, "CreateSnapshot unknown source_volume_id")

	// M5: parseContentSource rejects empty SnapshotId / VolumeId.
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "pvc-empty-src",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{}},
		},
	})
	wantCode(t, err, codes.InvalidArgument, "CreateVolume empty snapshot_id")

	// M4: ListSnapshots at exact page boundary returns empty NextToken.
	for _, sname := range []string{"snap-b1", "snap-b2"} {
		if _, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			Name: sname, SourceVolumeId: v1.GetVolumeId(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	page, err := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.GetEntries()) != 2 || page.GetNextToken() != "" {
		t.Fatalf("exact boundary ListSnapshots = len:%d nextToken:%q, want len:2 nextToken:\"\"",
			len(page.GetEntries()), page.GetNextToken())
	}

	// M4: Legacy pre-metadata volume (flat <pool>/<name>/disk.img without volume.json)
	// appears in ListVolumes rather than being dropped.
	legacyDir := filepath.Join(e.pool.Path, "legacy-vol")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSyntheticExt4(t, filepath.Join(legacyDir, ImageName), 0xBEEF)
	e.ctrl.volumeIndex().add(e.pool.Name, "legacy-vol")
	listResp, err := e.ctrl.ListVolumes(ctx, &csi.ListVolumesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(listResp.GetEntries()))
	for _, entry := range listResp.GetEntries() {
		ids = append(ids, entry.GetVolume().GetVolumeId())
	}
	if !slices.Contains(ids, testPoolShared+"/legacy-vol") {
		t.Fatalf("legacy volume missing from ListVolumes: %v", ids)
	}
}

func TestAuditNameIndexConcurrentMutationsAndSourceRefresh(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	ix := newNameIndex(ShardSnapshotsDir, 50*time.Millisecond)

	// Record an inflight refresh and simulate concurrent add/remove during scan.
	ix.mu.Lock()
	call := &indexRefresh{
		done:    make(chan struct{}),
		added:   make(map[string]struct{}),
		removed: make(map[string]struct{}),
	}
	ix.inflight[pool.Name] = call
	ix.mu.Unlock()

	ix.add(pool.Name, "snap-new")
	ix.remove(pool.Name, "snap-gone")

	ix.mu.Lock()
	if _, ok := call.added["snap-new"]; !ok {
		ix.mu.Unlock()
		t.Fatal("expected add during inflight refresh to be captured")
	}
	if _, ok := call.removed["snap-gone"]; !ok {
		ix.mu.Unlock()
		t.Fatal("expected remove during inflight refresh to be captured")
	}
	delete(ix.inflight, pool.Name)
	close(call.done)
	ix.mu.Unlock()

	// Verify sources cache is cleared across TTL refresh (no permanent poisoning).
	sdir := fileSnapshotDir(pool, "snap-reused")
	if err := mkdirShardParents(sdir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sdir, 0o700); err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	if err := ix.ensureFresh(pool, t0); err != nil {
		t.Fatal(err)
	}
	const (
		reusedSrc1 = "shared/src-vol-1"
		reusedSrc2 = "shared/src-vol-2"
	)
	src1, ok := ix.source(pool.Name, "snap-reused", func() (string, bool) { return reusedSrc1, true })
	if !ok || src1 != reusedSrc1 {
		t.Fatalf("src1 = (%q, %v)", src1, ok)
	}
	// After TTL elapses, refresh clears stale sources cache.
	if err := ix.ensureFresh(pool, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	src2, ok := ix.source(pool.Name, "snap-reused", func() (string, bool) { return reusedSrc2, true })
	if !ok || src2 != reusedSrc2 {
		t.Fatalf("expected refreshed source %s after TTL, got (%q, %v)", reusedSrc2, src2, ok)
	}
}

func TestAuditNodeRepublishFlagsAndSafePoolPath(t *testing.T) {
	// M9: ensurePoolPathSafe rejects '..' and NUL.
	poolRoot := t.TempDir()
	if err := ensurePoolPathSafe(poolRoot, poolRoot+"/volumes/../../etc/passwd"); err == nil {
		t.Fatal("ensurePoolPathSafe accepted '..' traversal")
	}
	if err := ensurePoolPathSafe(poolRoot, poolRoot+"/vol\x00bad"); err == nil {
		t.Fatal("ensurePoolPathSafe accepted NUL byte")
	}

	// M6: Second target requesting restrictive mount flag (noexec) on a volume
	// mounted without it is rejected with FailedPrecondition.
	e := newEnv(t)
	vol, err := e.create("pvc-mflags", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	node, _ := e.node(testNodeA)
	t1 := filepath.Join(t.TempDir(), "t1")
	t2 := filepath.Join(t.TempDir(), "t2")
	if err := publishCap(node, vol, t1, false, mountCap("ext4")); err != nil {
		t.Fatal(err)
	}
	err = publishCap(node, vol, t2, false, mountCap("ext4", "noexec"))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for missing restrictive mount flag, got %v", err)
	}

	// H7: saveIfNotTearingDown skips writing once TearingDown is true.
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := node.get(id)
	v.mu.Lock()
	v.TearingDown = true
	v.mu.Unlock()
	if err := node.save(id, v); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	v.Targets = []string{"should-not-overwrite"}
	v.mu.Unlock()
	if err := node.saveIfNotTearingDown(id, v); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(node.stateFile(id))
	if err != nil {
		t.Fatal(err)
	}
	var saved nodeVolume
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved.Targets) > 0 && saved.Targets[0] == "should-not-overwrite" {
		t.Fatal("saveIfNotTearingDown overwrote tearing-down state file")
	}

	// Clean up by unsetting TearingDown and unpublishing.
	v.mu.Lock()
	v.TearingDown = false
	v.Targets = []string{t1}
	v.mu.Unlock()
	_ = unpublish(node, vol, t1)
}

func TestAuditReadOnlyLUKSPassesReadOnlyFlag(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	fh := newFeatureHost()
	fc := newFakeCrypt()
	fh.cryptRef = fc.loopForDevice
	fc.host = fh
	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		Host:               fh,
		Crypt:              fc,
		Runner:             newFeatureRunner(t),
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
		readDevSB: func(string) (Superblock, error) {
			return Superblock{FSType: FSTypeExt4, BlockSize: 4096, BlocksCount: uint64(MinVolumeSize / 4096)}, nil
		},
		readDevSz: func(string) (int64, error) { return MinVolumeSize, nil },
	}
	if err := node.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	resp, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "pvc-ro-luks",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := resp.GetVolume()
	tRW := filepath.Join(t.TempDir(), "rw")
	tRO := filepath.Join(t.TempDir(), "ro")
	secrets := map[string]string{secretKeyPassphrase: "s3cr3t-pass"}

	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tRW, VolumeCapability: rwCap,
		VolumeContext: vol.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		t.Fatalf("RW encrypted publish: %v", err)
	}
	if _, err := node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tRW,
	}); err != nil {
		t.Fatal(err)
	}

	// Pre-mark the next loop device formatted so RO publish opens it without formatting.
	fc.mu.Lock()
	fc.formatted["/dev/loop2"] = true
	fc.formatted["/dev/loop1"] = true
	fc.mu.Unlock()
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tRO, VolumeCapability: rwCap,
		Readonly: true, VolumeContext: vol.GetVolumeContext(), Secrets: secrets,
	}); err != nil {
		t.Fatalf("RO encrypted publish: %v", err)
	}
	defer func() {
		_, _ = node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), TargetPath: tRO,
		})
	}()

	fc.mu.Lock()
	calls := slices.Clone(fc.calls)
	fc.mu.Unlock()
	foundRO := false
	for _, c := range calls {
		if len(c) >= 7 && c[:7] == "open-ro" {
			foundRO = true
			break
		}
	}
	if !foundRO {
		t.Fatalf("expected RO LUKS publish to call Open with readOnly=true, calls=%v", calls)
	}
}
