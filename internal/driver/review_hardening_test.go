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
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReviewPoolValidationAndContextRoundTrip(t *testing.T) {
	const testPoolRoot = "/mnt/shared"
	if _, err := ParsePool("root=/"); err == nil {
		t.Fatal("ParsePool accepted '/' as pool root")
	}
	if _, err := NewPools([]Pool{{Name: "a", Path: testPoolRoot}, {Name: "b", Path: testPoolRoot + "/sub"}}); err == nil {
		t.Fatal("NewPools accepted nested pool paths")
	}
	if _, err := NewPools([]Pool{{Name: "a", Path: testPoolRoot}, {Name: "b", Path: testPoolRoot}}); err == nil {
		t.Fatal("NewPools accepted duplicate pool paths")
	}

	p, err := ParseVolumeParams(map[string]string{
		ParamPool:           testPoolShared,
		ParamMMP:            testBoolFalse,
		ParamAllowBlockMode: strTrue,
	})
	if err != nil {
		t.Fatalf("ParseVolumeParams: %v", err)
	}
	rt, err := ParseVolumeParams(p.Context())
	if err != nil {
		t.Fatalf("ParseVolumeParams(Context()): %v", err)
	}
	if rt.MMP || !rt.AllowBlockMode {
		t.Fatalf("Context() lost MMP=false or AllowBlockMode=true: %+v", rt)
	}
}

func TestReviewExt4UUIDCorruptSuperblockBounds(t *testing.T) {
	img := filepath.Join(t.TempDir(), "corrupt.img")
	writeSyntheticExt4(t, img, 0x1234)
	raw, err := os.ReadFile(img)
	if err != nil {
		t.Fatal(err)
	}
	origSize := len(raw)

	// Craft a valid-CRC32c 64-bit ext4 superblock claiming BlocksCount = MaxUint64
	// and bpg = 1 (which previously caused uint64 overflow infinite loop / OOM).
	le := binary.LittleEndian
	sb := raw[sbOffset : sbOffset+sbSize]
	le.PutUint32(sb[offIncompat:], le.Uint32(sb[offIncompat:])|incompat64Bit)
	le.PutUint32(sb[offBlocksCountLo:], math.MaxUint32)
	le.PutUint32(sb[offBlocksCountHi:], math.MaxUint32)
	le.PutUint32(sb[ext4OffBlocksPerGroup:], 1)
	le.PutUint32(sb[ext4OffChecksum:], ext4SuperblockCsum(sb))
	if err := os.WriteFile(img, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	handled, err := regenerateExt4UUID(img)
	if err != nil || handled {
		t.Fatalf("regenerateExt4UUID on oversized BlocksCount = (%v, %v), want (false, nil)", handled, err)
	}
	st, err := os.Stat(img)
	if err != nil || st.Size() != int64(origSize) {
		t.Fatalf("corrupt superblock altered file size: got %d, want %d (err=%v)", st.Size(), origSize, err)
	}
}

func TestReviewOrphanUncommittedImageDiscardedAndCrossFSCloneGuards(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)

	// 1. Pre-plant an uncommitted sharded disk.img (no volume.json) with non-zero bytes.
	orphanDir := shardedPath(e.pool.Path, VolumesDir, "uncommitted-vol")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	orphanImg := filepath.Join(orphanDir, ImageName)
	sentinel := []byte("LEAKED-SENSITIVE-SNAPSHOT-DATA")
	if err := os.WriteFile(orphanImg, sentinel, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(orphanImg, 2*MinVolumeSize); err != nil {
		t.Fatal(err)
	}

	_, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "uncommitted-vol",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize, LimitBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
		// Use block capability to inspect raw bytes without mkfs overwriting offset 0.
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected mount cap on volumeMode=block to fail InvalidArgument, got %v", err)
	}
	resp, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "uncommitted-vol",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize, LimitBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatalf("CreateVolume over uncommitted sharded dir: %v", err)
	}
	if resp.GetVolume().GetCapacityBytes() != MinVolumeSize {
		t.Fatalf("adopted oversized orphan image: got %d, want %d", resp.GetVolume().GetCapacityBytes(), MinVolumeSize)
	}
	head := make([]byte, len(sentinel))
	f, err := os.Open(imagePath(e.pool, "uncommitted-vol"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.ReadAt(head, 0)
	_ = f.Close()
	if string(head) == string(sentinel) {
		t.Fatal("CreateVolume leaked sentinel bytes from uncommitted disk.img")
	}

	// 2. XFS clone/restore inherits fsType=xfs when unset and rejects explicit fsType=ext4.
	ctrl := &ControllerServer{
		Pools:              e.pools,
		Runner:             &ctrlTestRunner{t: t},
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	xfsResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "xfs-src",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	if err != nil {
		t.Fatalf("CreateVolume(xfs-src): %v", err)
	}
	// Explicit ext4 clone from xfs source MUST fail with InvalidArgument.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "xfs-to-ext4",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeExt4)},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: xfsResp.GetVolume().GetVolumeId()},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-FS clone xfs -> ext4 got %v, want InvalidArgument", err)
	}
	// Default (unspecified fsType) clone from xfs source MUST inherit fsType=xfs.
	inhResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "xfs-inherited",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: xfsResp.GetVolume().GetVolumeId()},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(xfs-inherited): %v", err)
	}
	if gotFS := inhResp.GetVolume().GetVolumeContext()[ParamFsType]; gotFS != string(FSTypeXFS) {
		t.Fatalf("inherited clone VolumeContext fsType = %q, want %q", gotFS, FSTypeXFS)
	}

	// 3. Encrypted filesystem clone writes uuid.pending so encrypted XFS clones regenerate UUID on node.
	encXFS, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "enc-xfs-src",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS), ParamEncrypted: strTrue},
	})
	if err != nil {
		t.Fatalf("CreateVolume(enc-xfs-src): %v", err)
	}
	encClone, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "enc-xfs-clone",
		VolumeCapabilities: []*csi.VolumeCapability{makeMountCap("", nil, false)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS), ParamEncrypted: strTrue},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: encXFS.GetVolume().GetVolumeId()},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(enc-xfs-clone): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(volumeDir(e.pool, "enc-xfs-clone"), UUIDPendingName)); err != nil {
		t.Fatalf("expected %s on cloned encrypted volume %s: %v", UUIDPendingName, encClone.GetVolume().GetVolumeId(), err)
	}
}

func TestReviewLUKSTeardownFailureRetainsStateAndNonDNSNodeIDRenews(t *testing.T) {
	ctx := t.Context()
	ne := newNodeTestEnv(t)
	volID := ne.createDisk("enc-teardown", CreateImageOptions{SkipFormat: true})
	a, _, fc, _ := ne.node(testNodeA)
	a.readDevSB = func(string) (Superblock, error) {
		return Superblock{FSType: FSTypeExt4, BlockSize: 4096, BlocksCount: uint64(MinVolumeSize / 4096)}, nil
	}

	tgt := filepath.Join(t.TempDir(), "enc-tgt")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       tgt,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("publish encrypted volume: %v", err)
	}

	// Transient cryptsetup close failure must fail NodeUnpublishVolume and keep state for retry.
	fc.mu.Lock()
	fc.closeErr = errors.New("device or resource busy")
	fc.mu.Unlock()
	_, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: tgt})
	if status.Code(err) != codes.Internal {
		t.Fatalf("NodeUnpublishVolume on Crypt.Close error = %v, want Internal", err)
	}
	parsedID, _ := ParseVolumeID(volID)
	if v := a.get(parsedID); v == nil || !v.TearingDown {
		t.Fatalf("expected volume retained with TearingDown=true after Crypt.Close failure, got %+v", v)
	}

	// Clearing the transient error allows kubelet's retry to finish teardown cleanly.
	fc.mu.Lock()
	fc.closeErr = nil
	fc.mu.Unlock()
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: tgt}); err != nil {
		t.Fatalf("NodeUnpublishVolume retry: %v", err)
	}
	if a.get(parsedID) != nil || fc.IsOpen(fc.MapperName(parsedID)) {
		t.Fatalf("encrypted volume state or mapper leaked after retry")
	}

	// Non-DNS1123 NodeID falls back to per-volume lease renewal so RW volumes do not expire.
	vol2, err := ne.createDisk("non-dns-lease", CreateImageOptions{FSType: FSTypeExt4}), error(nil)
	_ = err
	nonDNSNode := &NodeServer{
		NodeID:             "Node_With_Underscore",
		Pools:              ne.pools,
		StateDir:           t.TempDir(),
		Host:               newFeatureHost(),
		Runner:             ne.runner,
		LeaseInterval:      20 * time.Millisecond,
		LeaseTTL:           DefaultLeaseTTL,
		Log:                logr.Discard(),
		Now:                ne.clockNow,
		AllowUnsharedPools: true,
	}
	if err := nonDNSNode.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nonDNSNode.Close)

	tgt2 := filepath.Join(t.TempDir(), "nondns-tgt")
	if _, err := nonDNSNode.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol2,
		TargetPath:       tgt2,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	}); err != nil {
		t.Fatalf("publish on non-DNS node: %v", err)
	}
	ne.advance(DefaultLeaseTTL + 5*time.Second)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		stResp, sErr := nonDNSNode.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol2, VolumePath: tgt2})
		if sErr == nil && !stResp.GetVolumeCondition().GetAbnormal() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stResp, err := nonDNSNode.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol2, VolumePath: tgt2})
	if err != nil || stResp.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("non-DNS NodeID failed to renew per-volume lease: stats=%+v err=%v", stResp, err)
	}
}

func TestReviewCSIComplianceRawLockOrderAndCephPagination(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	nodeA, _ := e.node(testNodeA)
	nodeB, _ := e.node("node-b")

	// 1. Required empty IDs return InvalidArgument.
	wantCode(t, func() error {
		_, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{})
		return err
	}(), codes.InvalidArgument, "DeleteVolume empty id")
	wantCode(t, func() error {
		_, err := e.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{})
		return err
	}(), codes.InvalidArgument, "DeleteSnapshot empty id")
	wantCode(t, func() error {
		_, err := e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{})
		return err
	}(), codes.InvalidArgument, "ControllerExpandVolume empty id")
	wantCode(t, func() error {
		_, err := e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{})
		return err
	}(), codes.InvalidArgument, "ValidateVolumeCapabilities empty id")

	// 2. publishRaw on missing volume with VolumeMountGroup returns NotFound (not InvalidArgument).
	rawCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{
			Mount: &csi.VolumeCapability_MountVolume{FsType: string(FSTypeExt4), VolumeMountGroup: "2000"},
		},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY},
	}
	_, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         testPoolShared + "/does-not-exist",
		TargetPath:       filepath.Join(t.TempDir(), "raw-missing"),
		Readonly:         true,
		VolumeCapability: rawCap,
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamReadOnlyMode: string(ReadOnlyRaw)},
	})
	wantCode(t, err, codes.NotFound, "raw publish of missing volume with mountGroup")

	// 3. SINGLE_NODE_SINGLE_WRITER (ReadWriteOncePod) forbids a second target on the same node,
	// and NodeGetVolumeStats / NodeExpandVolume validate published target paths.
	vol, err := e.create("rwop-vol", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	rwopCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: string(FSTypeExt4)}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER},
	}
	t1 := filepath.Join(t.TempDir(), "rwop-1")
	t2 := filepath.Join(t.TempDir(), "rwop-2")
	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       t1,
		VolumeCapability: rwopCap,
		VolumeContext:    maps.Clone(vol.GetVolumeContext()),
	}); err != nil {
		t.Fatalf("publish RWOP t1: %v", err)
	}
	_, err = nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       t2,
		VolumeCapability: rwopCap,
		VolumeContext:    maps.Clone(vol.GetVolumeContext()),
	})
	wantCode(t, err, codes.FailedPrecondition, "second target on SINGLE_NODE_SINGLE_WRITER volume")

	// While mounted RW on nodeA, raw publish with mountGroup on nodeB must be fenced BEFORE touching file mode.
	imgPath := imagePath(e.pool, "rwop-vol")
	stBefore, err := os.Stat(imgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = nodeB.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "raw-fenced"),
		Readonly:         true,
		VolumeCapability: rawCap,
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamReadOnlyMode: string(ReadOnlyRaw)},
	})
	wantCode(t, err, codes.FailedPrecondition, "raw publish fenced by active writer")
	stAfter, err := os.Stat(imgPath)
	if err != nil || stAfter.Mode() != stBefore.Mode() {
		t.Fatalf("fenced raw publish mutated active writer image mode: %v -> %v", stBefore.Mode(), stAfter.Mode())
	}

	// NodeGetVolumeStats & NodeExpandVolume reject empty or unpublished paths.
	_, err = nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId()})
	wantCode(t, err, codes.InvalidArgument, "NodeGetVolumeStats empty volume_path")
	_, err = nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: vol.GetVolumeId(), VolumePath: t.TempDir()})
	wantCode(t, err, codes.NotFound, "NodeGetVolumeStats wrong volume_path")
	_, err = nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: vol.GetVolumeId()})
	wantCode(t, err, codes.InvalidArgument, "NodeExpandVolume empty volume_path")
	_, err = nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: vol.GetVolumeId(), VolumePath: t.TempDir()})
	wantCode(t, err, codes.NotFound, "NodeExpandVolume wrong volume_path")

	// 4. CephFS ListSnapshots pagination across "app", "app-db", "app.db" returns all 3 in ID order.
	e.ctrl.ProbeCephSnapshots = func(Pool) bool { return true }
	for _, vName := range []string{"app", "app-db", "app.db"} {
		if _, err := e.create(vName, MinVolumeSize, nil); err != nil {
			t.Fatal(err)
		}
		snapImgDir := filepath.Join(volumeDir(e.pool, vName), CephSnapDir, "s1")
		if err := os.MkdirAll(snapImgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(snapImgDir, ImageName), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var gotSnapIDs []string
	tok := ""
	for {
		page, lErr := e.ctrl.ListSnapshots(ctx, &csi.ListSnapshotsRequest{MaxEntries: 1, StartingToken: tok})
		if lErr != nil {
			t.Fatalf("ListSnapshots page(token=%q): %v", tok, lErr)
		}
		for _, ent := range page.GetEntries() {
			gotSnapIDs = append(gotSnapIDs, ent.GetSnapshot().GetSnapshotId())
		}
		tok = page.GetNextToken()
		if tok == "" {
			break
		}
	}
	wantSnapIDs := []string{
		testPoolShared + "/snapdir/app-db/s1",
		testPoolShared + "/snapdir/app.db/s1",
		testPoolShared + "/snapdir/app/s1",
	}
	if !slices.Equal(gotSnapIDs, wantSnapIDs) {
		t.Fatalf("CephFS paginated ListSnapshots = %v, want %v", gotSnapIDs, wantSnapIDs)
	}

	// 5. mountinfo empty source parses superblock ro option.
	tbl := parseMountTable([]byte("42 20 0:38 / /mnt/empty rw,relatime - tmpfs  ro,nosuid\n"))
	if ms := tbl["/mnt/empty"]; !ms.Mounted || !ms.ReadOnly {
		t.Fatalf("mountinfo empty source = %+v, want Mounted=true ReadOnly=true", ms)
	}
}

func TestReviewMultiTargetPodUIDPruneOnUnpublish(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	nodeA, _ := e.node(testNodeA)
	fq := newFakeQoS()
	nodeA.QoS = fq
	vol, err := e.create("qos-pod-prune", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	vol.VolumeContext[ParamReadIOPSLimit] = "100"

	const pod1 = "11111111-1111-1111-1111-111111111111"
	const pod2 = "22222222-2222-2222-2222-222222222222"
	t1 := filepath.Join(t.TempDir(), "p1")
	t2 := filepath.Join(t.TempDir(), "p2")
	c1 := maps.Clone(vol.GetVolumeContext())
	c1[csiParamPodUID] = pod1
	c2 := maps.Clone(vol.GetVolumeContext())
	c2[csiParamPodUID] = pod2

	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: t1, VolumeCapability: rwCap, VolumeContext: c1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: t2, VolumeCapability: rwCap, VolumeContext: c2,
	}); err != nil {
		t.Fatal(err)
	}
	// Unpublish the INITIAL pod1 while pod2 stays running; modifying attrs must NOT re-apply QoS to pod1.
	if _, err := nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: t1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ctrl.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId:          vol.GetVolumeId(),
		MutableParameters: map[string]string{ParamReadIOPSLimit: "300"},
	}); err != nil {
		t.Fatal(err)
	}
	vid, _ := ParseVolumeID(vol.GetVolumeId())
	nodeA.reloadVolumeAttrs(nodeA.get(vid))

	fq.mu.Lock()
	defer fq.mu.Unlock()
	for k := range fq.applied {
		if strings.HasPrefix(k, pod1+"|") {
			t.Fatalf("reloadVolumeAttrs re-applied QoS to unpublished initial pod1: %v", fq.applied)
		}
	}
}

func TestReviewExpandRejectsLimitBelowCurrentSize(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	created, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "expand-limit-vol",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 2 * MinVolumeSize},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatal(err)
	}
	vid := created.GetVolume().GetVolumeId()

	// LimitBytes < current size violates CSI CapacityRange contract -> OutOfRange.
	_, err = e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      vid,
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize, LimitBytes: MinVolumeSize},
	})
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("ControllerExpandVolume(limit < cur) = %v, want OutOfRange", err)
	}
	// LimitBytes == 0 with RequiredBytes <= current size remains idempotent OK.
	resp, err := e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      vid,
		CapacityRange: &csi.CapacityRange{RequiredBytes: MinVolumeSize},
	})
	if err != nil || resp.GetCapacityBytes() != 2*MinVolumeSize {
		t.Fatalf("ControllerExpandVolume(no-op) = (%+v, %v), want %d", resp, err, 2*MinVolumeSize)
	}
}
