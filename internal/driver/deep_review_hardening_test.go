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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

func TestDeepReviewSnapshotIdempotencyAfterSourceDeleted(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	vol, err := e.create("vol-src-del", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	snap1, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-idem-del",
		SourceVolumeId: vol.GetVolumeId(),
	})
	if err != nil {
		t.Fatalf("first CreateSnapshot: %v", err)
	}
	if _, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	// CSI idempotency: retrying CreateSnapshot with the same name & source
	// after the source volume was deleted must still return the existing snapshot.
	snap2, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-idem-del",
		SourceVolumeId: vol.GetVolumeId(),
	})
	if err != nil {
		t.Fatalf("retry CreateSnapshot after source delete: %v", err)
	}
	if snap2.GetSnapshot().GetSnapshotId() != snap1.GetSnapshot().GetSnapshotId() {
		t.Fatalf("snapshot ID mismatch: got %q want %q", snap2.GetSnapshot().GetSnapshotId(), snap1.GetSnapshot().GetSnapshotId())
	}
}

func TestDeepReviewContentSourceLimitOnlyCapacityAndNegativeGuards(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	srcVol, err := e.create("vol-src-cap", 2*MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}

	// RequiredBytes=0 with LimitBytes >= source size must infer source size.
	cloned, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-clone-limit",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 0, LimitBytes: 4 * MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: srcVol.GetVolumeId()}},
		},
	})
	if err != nil {
		t.Fatalf("clone with RequiredBytes=0, LimitBytes=4Gi: %v", err)
	}
	if cloned.GetVolume().GetCapacityBytes() != 2*MinVolumeSize {
		t.Fatalf("cloned capacity = %d, want %d", cloned.GetVolume().GetCapacityBytes(), 2*MinVolumeSize)
	}

	// Negative CapacityRange must return InvalidArgument (not OutOfRange).
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-neg-cap",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: -1},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.InvalidArgument, "CreateVolume negative RequiredBytes")

	_, err = e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      srcVol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: -1024},
	})
	wantCode(t, err, codes.InvalidArgument, "ControllerExpandVolume negative RequiredBytes")

	// Empty VolumeContentSource{} must be rejected with InvalidArgument.
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:                "vol-empty-src",
		VolumeCapabilities:  []*csi.VolumeCapability{rwCap},
		Parameters:          map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{},
	})
	wantCode(t, err, codes.InvalidArgument, "CreateVolume empty VolumeContentSource")
}

func TestDeepReviewShardedMissingMetadataBlocksSecurityBypass(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	blkVolResp, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-uncommitted",
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatal(err)
	}
	blkVol := blkVolResp.GetVolume()
	// Remove volume.json on a sharded volume (simulating interrupted delete/create).
	if err := os.Remove(volumeMetaPath(e.pool, "blk-uncommitted")); err != nil {
		t.Fatal(err)
	}

	// Cloning into a Filesystem volume must return NotFound (never default to unencrypted FS).
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "fs-from-missing-meta",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: blkVol.GetVolumeId()}},
		},
	})
	wantCode(t, err, codes.NotFound, "clone sharded volume missing volume.json")

	// ValidateVolumeCapabilities on sharded volume missing volume.json returns NotFound.
	_, err = e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           blkVol.GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
	})
	wantCode(t, err, codes.NotFound, "ValidateVolumeCapabilities missing volume.json")

	// Sharded snapshot missing meta.json must also return NotFound on restore.
	sdir := fileSnapshotDir(e.pool, "snap-nometa")
	if err := os.MkdirAll(sdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := createImageWithOptions(ctx, e.runner, filepath.Join(sdir, ImageName), CreateImageOptions{Size: MinVolumeSize, SkipFormat: true}); err != nil {
		t.Fatal(err)
	}
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "fs-from-nometa-snap",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: testPoolShared + "/snap/snap-nometa"}},
		},
	})
	wantCode(t, err, codes.NotFound, "restore sharded snapshot missing meta.json")

	// Corrupt volume.json returns Internal in ControllerExpandVolume & ValidateVolumeCapabilities.
	if err := os.WriteFile(volumeMetaPath(e.pool, "blk-uncommitted"), []byte("{bad json"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:         blkVol.GetVolumeId(),
		CapacityRange:    &csi.CapacityRange{RequiredBytes: 2 * MinVolumeSize},
		VolumeCapability: rwCap,
	})
	wantCode(t, err, codes.Internal, "ControllerExpandVolume corrupt volume.json")
	_, err = e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           blkVol.GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
	})
	wantCode(t, err, codes.Internal, "ValidateVolumeCapabilities corrupt volume.json")
}

func TestDeepReviewValidateCapabilitiesParamsAndXFSMountFlags(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)

	// Missing volume_capabilities must return InvalidArgument even for unknown volume ID.
	_, err := e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: testPoolShared + "/does-not-exist",
	})
	wantCode(t, err, codes.InvalidArgument, "ValidateVolumeCapabilities empty capabilities")

	vol, err := e.create("vol-validate-params", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Conflicting Parameters or VolumeContext must return unconfirmed (Confirmed == nil).
	resp, err := e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           vol.GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
	})
	if err != nil || resp.GetConfirmed() != nil || resp.GetMessage() == "" {
		t.Fatalf("ValidateVolumeCapabilities(conflicting encrypted param) = %+v, %v; want unconfirmed", resp, err)
	}
	resp, err = e.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           vol.GetVolumeId(),
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		VolumeContext:      map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	if err != nil || resp.GetConfirmed() != nil || resp.GetMessage() == "" {
		t.Fatalf("ValidateVolumeCapabilities(conflicting fsType context) = %+v, %v; want unconfirmed", resp, err)
	}

	// Ext4-only mount flag on capability with empty fsType must be rejected when
	// a sibling capability or content source resolves to XFS.
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "vol-xfs-badflag",
		VolumeCapabilities: []*csi.VolumeCapability{
			makeMountCap("", []string{"commit=30"}, false),
			makeMountCap(string(FSTypeXFS), nil, false),
		},
		Parameters: map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.InvalidArgument, "ext4-only flag with resolved XFS fsType")
}

func TestDeepReviewHACreateLockPreventsConcurrentDeletion(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)

	// Simulate Replica 1 actively creating a sharded volume with .create.lock held.
	dir := volumeDir(e.pool, "vol-ha-race")
	if _, err := ensureVolumeDir(dir, false); err != nil {
		t.Fatal(err)
	}
	lockF, err := tryAcquireCreateLock(dir)
	if err != nil {
		t.Fatalf("acquire .create.lock: %v", err)
	}
	defer func() { _ = lockF.Close() }()

	// Replica 2 calling CreateVolume must get Aborted and MUST NOT delete dir.
	_, err = e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-ha-race",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.Aborted, "HA CreateVolume while .create.lock is held")
	if _, statErr := os.Lstat(dir); statErr != nil {
		t.Fatalf("Replica 2 deleted Replica 1's active volume directory: %v", statErr)
	}

	// Same protection for createFileSnapshot when .create.lock is held.
	srcVol, err := e.create("vol-ha-snap-src", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	sdir := fileSnapshotDir(e.pool, "snap-ha-race")
	if _, err := ensureVolumeDir(sdir, false); err != nil {
		t.Fatal(err)
	}
	snapLock, err := tryAcquireCreateLock(sdir)
	if err != nil {
		t.Fatalf("acquire snapshot .create.lock: %v", err)
	}
	defer func() { _ = snapLock.Close() }()

	_, err = e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-ha-race",
		SourceVolumeId: srcVol.GetVolumeId(),
	})
	wantCode(t, err, codes.Aborted, "HA CreateSnapshot while .create.lock is held")
	if _, statErr := os.Lstat(sdir); statErr != nil {
		t.Fatalf("Replica 2 deleted Replica 1's active snapshot directory: %v", statErr)
	}
}

func TestDeepReviewNameIndexGenerationAndSourceCache(t *testing.T) {
	p := Pool{Name: testPoolShared, Path: t.TempDir()}
	ix := newNameIndex(ShardSnapshotsDir, time.Minute)
	now := time.Now()
	if err := ix.ensureFresh(p, now); err != nil {
		t.Fatal(err)
	}
	ix.add(p.Name, "snap-1")
	refs, _, err := ix.page([]Pool{p}, func(pool string) string { return pool + "/snap/" }, "", 10, now, nil)
	if err != nil || len(refs) != 1 {
		t.Fatalf("page = %+v, %v", refs, err)
	}
	oldGen := refs[0].Gen

	// Concurrent Create commits and bumps generation; stale removeIfGen must not evict it.
	ix.add(p.Name, "snap-1")
	ix.removeIfGen(p.Name, "snap-1", oldGen)
	refs2, _, err := ix.page([]Pool{p}, func(pool string) string { return pool + "/snap/" }, "", 10, now, nil)
	if err != nil || len(refs2) != 1 {
		t.Fatalf("removeIfGen evicted newly added entry: %+v, %v", refs2, err)
	}

	// source() must not populate stale cache if name was removed & re-added mid-load.
	loaded := false
	got, ok := ix.source(p.Name, "snap-1", func() (string, bool) {
		loaded = true
		ix.remove(p.Name, "snap-1")
		ix.add(p.Name, "snap-1")
		return "shared/old-source", true
	})
	if !loaded || !ok || got != "shared/old-source" {
		t.Fatalf("source load = %q, %v", got, ok)
	}
	got2, ok2 := ix.source(p.Name, "snap-1", func() (string, bool) {
		return "shared/new-source", true
	})
	if !ok2 || got2 != "shared/new-source" {
		t.Fatalf("stale source cached across generation bump: got %q, want shared/new-source", got2)
	}
}

func TestDeepReviewLUKSGuardsAndFreshFormatCollision(t *testing.T) {
	ctx := t.Context()
	e := newNodeTestEnv(t)

	// 1. Metadata encrypted mismatch (unencrypted volume published as encrypted=true) is rejected.
	plainVol := e.createDisk("pvc-plain-meta", CreateImageOptions{})
	if err := writeJSON(volumeMetaPath(e.pool, "pvc-plain-meta"), volumeMeta{
		Name:       "pvc-plain-meta",
		Pool:       e.pool.Name,
		FSType:     FSTypeExt4,
		VolumeMode: VolModeFilesystem,
		Encrypted:  false,
	}); err != nil {
		t.Fatal(err)
	}
	a, _, fc, _ := e.node(testNodeA)
	_, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         plainVol,
		TargetPath:       filepath.Join(t.TempDir(), "t1"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	})
	wantCode(t, err, codes.InvalidArgument, "publish unencrypted volume with encrypted=true")
	if fc.hasCall("format ") {
		t.Fatal("cryptsetup luksFormat must never run on an unencrypted volume")
	}

	// 2. Non-zero image without valid LUKS header (e.g. damaged LUKS header / no volume.json)
	// refuses destructive luksFormat with DataLoss.
	damagedVol := e.createDisk("pvc-damaged-luks", CreateImageOptions{SkipFormat: true})
	img := imagePath(e.pool, "pvc-damaged-luks")
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("CORRUPTED-LUKS-HEADER"), 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	_, err = a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         damagedVol,
		TargetPath:       filepath.Join(t.TempDir(), "t2"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	})
	wantCode(t, err, codes.DataLoss, "refuse destructive luksFormat on non-zero backing image")
	if fc.hasCall("format ") {
		t.Fatal("cryptsetup luksFormat must not overwrite non-zero image")
	}

	// 3. Freshly LUKS-formatted volume formats filesystem directly even when
	// readDevSB would have returned a bogus 1/65536 ext4 log_block_size error.
	freshVol := e.createDisk("pvc-fresh-1in65536", CreateImageOptions{SkipFormat: true})
	b, _, fcB, _ := e.node(nfNodeB)
	origReadSB := b.readDevSB
	sbCalls := 0
	b.readDevSB = func(dev string) (Superblock, error) {
		sbCalls++
		if sbCalls == 1 && !e.runner.hasExact(cmdMkfsExt4+" -F -q -b 4096 -m 0 -O ^orphan_file,metadata_csum_seed,mmp -E lazy_itable_init=1,lazy_journal_init=1,nodiscard,mmp_update_interval=5 -- "+dev) {
			return Superblock{}, errors.New("ext4 block size 1024<<999 is out of range")
		}
		return origReadSB(dev)
	}
	tFresh := filepath.Join(t.TempDir(), "t3")
	if _, err := b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         freshVol,
		TargetPath:       tFresh,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("fresh LUKS publish failed on simulated 1/65536 collision: %v", err)
	}
	if !fcB.hasCall("format ") {
		t.Fatal("expected luksFormat to run on virgin encrypted image")
	}

	// 4. checkRepublish rejects encrypted=false or missing secrets on encrypted volume.
	_, err = b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         freshVol,
		TargetPath:       filepath.Join(t.TempDir(), "t3-second"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.FailedPrecondition, "republish encrypted volume with encrypted=false")
	_, err = b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         freshVol,
		TargetPath:       filepath.Join(t.TempDir(), "t3-nosecret"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
	})
	wantCode(t, err, codes.InvalidArgument, "republish encrypted volume without secrets")
}

func TestDeepReviewRecoverClearsStaleFreezeFilesAndNBDReconnectFailedStatus(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	vol, err := e.create("vol-freeze-crash", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	fh := newFeatureHost()
	n1 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           stateDir,
		Host:               fh,
		Runner:             newFeatureRunner(t),
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := n1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "pod-target")
	if _, err := n1.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    vol.GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	n1.Close()

	// Simulate stale freeze files left behind when node crashed mid-freeze.
	volDir := volumeDir(e.pool, "vol-freeze-crash")
	if err := ensureNodeDirs(e.pool.Path, testNodeA); err != nil {
		t.Fatal(err)
	}
	ackPath := freezeAckPath(volDir)
	reqPath := freezeReqPath(volDir)
	inboxPath := inboxFreezePath(e.pool.Path, testNodeA, "vol-freeze-crash")
	for _, p := range []string{ackPath, reqPath, inboxPath} {
		if err := os.WriteFile(p, []byte(`{"id":"stale","node":"node-a"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	n2 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           stateDir,
		Host:               fh,
		Runner:             newFeatureRunner(t),
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := n2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer n2.Close()

	for _, p := range []string{ackPath, reqPath, inboxPath} {
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expected recovery to clear stale freeze file %s, stat err=%v", p, err)
		}
	}

	// Simulate failed NBD reconnect on a recovered volume: stats, metrics, and republish must reflect it.
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := n2.get(id)
	v.mu.Lock()
	v.nbdReconnectFailed = true
	v.heartbeat.Store(nil)
	v.mu.Unlock()

	stats, err := n2.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId:   vol.GetVolumeId(),
		VolumePath: target,
	})
	if err != nil {
		t.Fatalf("NodeGetVolumeStats: %v", err)
	}
	if !stats.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("expected Abnormal=true when nbdReconnectFailed, got %+v", stats.GetVolumeCondition())
	}
	snap := n2.MetricSnapshot()
	if snap.AbnormalByReason[reasonNBDDisconnected] != 1 {
		t.Fatalf("AbnormalByReason[%q] = %d, want 1", reasonNBDDisconnected, snap.AbnormalByReason[reasonNBDDisconnected])
	}
	_, err = n2.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "second-target"),
		VolumeCapability: rwCap,
		VolumeContext:    vol.GetVolumeContext(),
	})
	wantCode(t, err, codes.FailedPrecondition, "republish after failed NBD reconnect")
}

func TestDeepReviewNodeAgentCheckPoolAndScanInboxGuard(t *testing.T) {
	root := t.TempDir()
	pools, err := NewPools([]Pool{{Name: testPoolShared, Path: root}})
	if err != nil {
		t.Fatal(err)
	}
	m := NewMetrics()
	ns := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		AllowUnsharedPools: false, // local TempDir must be rejected
		Metrics:            m,
		Log:                logr.Discard(),
		vols:               map[VolumeID]*nodeVolume{},
	}
	ap := map[string]*agentPool{
		root: {root: root, active: 1, vols: map[string]*nodeVolume{}},
	}
	ns.renewNodeLeases(ap, time.Now(), time.Now())
	if _, err := os.Lstat(nodesDir(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("renewNodeLeases created .nodes on unshared local pool: err=%v", err)
	}

	// scanInbox with invalid traversal NodeID must be a no-op and never remove files.
	outside := filepath.Join(root, "inbox")
	if err := os.MkdirAll(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(outside, "victim.freeze")
	if err := os.WriteFile(victim, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-10 * time.Minute)
	_ = os.Chtimes(victim, oldTime, oldTime)
	badNode := &NodeServer{NodeID: "..", Pools: pools, Log: logr.Discard()}
	badNode.scanInbox(&agentPool{root: root, active: 1, vols: map[string]*nodeVolume{}})
	if _, err := os.Lstat(victim); err != nil {
		t.Fatalf("scanInbox with traversal NodeID deleted %s: %v", victim, err)
	}
}

func TestDeepReviewQoSRootCheckAndServerSocketGuards(t *testing.T) {
	// Root cgroup.controllers lacking "io" must return ErrQoSUnsupported even if
	// the pod cgroup directory does not exist.
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, cgroupControllersFile), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := qosIOMaxWriter{
		root:    root,
		statDev: func(string) (uint32, uint32, error) { return 7, 0, nil },
	}
	if err := mgr.apply("12345678-90ab-cdef-1234-567890abcdef", testQoSLoopDev, QoSLimits{ReadIOPS: 100}); !errors.Is(err, ErrQoSUnsupported) {
		t.Fatalf("apply with root lacking io controller = %v, want ErrQoSUnsupported", err)
	}

	// ServeWithOptions rejects empty unix:// path and refuses to remove regular files.
	ctx := t.Context()
	if err := ServeWithOptions(ctx, "unix://", &IdentityServer{}, nil, nil, ServeOptions{}); err == nil {
		t.Fatal("expected ServeWithOptions to reject empty unix:// endpoint")
	}
	regFile := filepath.Join(t.TempDir(), "not-a-socket")
	if err := os.WriteFile(regFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ServeWithOptions(ctx, "unix://"+regFile, &IdentityServer{}, nil, nil, ServeOptions{}); err == nil {
		t.Fatal("expected ServeWithOptions to refuse non-socket endpoint path")
	}
	if b, err := os.ReadFile(regFile); err != nil || string(b) != "keep" {
		t.Fatalf("ServeWithOptions clobbered regular file: %q, %v", string(b), err)
	}
}

func TestDeepReviewCleanStagingRemovesStaleDeletingTombstone(t *testing.T) {
	root := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: root}
	tomb := filepath.Join(root, StagingDir, deletingDirPrefix+"vol-old-abcd")
	if err := os.MkdirAll(tomb, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tomb, ImageName), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(tomb, oldTime, oldTime)
	n, err := CleanPoolTempFiles(pool, time.Hour, time.Now(), nil)
	if err != nil || n != 1 {
		t.Fatalf("CleanPoolTempFiles = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := os.Lstat(tomb); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale tombstone still exists: %v", err)
	}
}

func TestDeepReviewCheckRepublishMountFlagsAfterFirstTargetRemoved(t *testing.T) {
	v := &nodeVolume{
		VolumeID:   "shared/vol-flags",
		Mode:       ModeReadWrite,
		FSType:     FSTypeExt4,
		MountFlags: []string{mountOptNoexec},
		Targets:    []string{"/t2"},
		TargetOpts: map[string]targetOpts{
			"/t2": newTargetOpts(false, false, false, FSTypeExt4, nil),
		},
	}
	// Target 1 (with noexec) was unpublished, leaving only Target 2 (no flags).
	// Target 3 requesting noexec must still be accepted because v.MountFlags has noexec.
	opts3 := newTargetOpts(false, false, false, FSTypeExt4, []string{mountOptNoexec})
	if err := (&NodeServer{}).checkRepublish(t.Context(), v, v.VolumeID, "/t3", ModeReadWrite, false, false, FSTypeExt4, true, false, nil, opts3); err != nil {
		t.Fatalf("checkRepublish rejected valid restrictive flag present on mount: %v", err)
	}
}

func TestDeepReviewOfflineCopyLockedAndDeleteVolumeLocked(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	vol, err := e.create("vol-locked-copy", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	img := imagePath(e.pool, "vol-locked-copy")
	dst := filepath.Join(t.TempDir(), "dst.img")

	// Exclusive lock held on source causes copyImageLocked to fail with ErrLocked.
	exclF, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockFile(exclF, true); err != nil {
		_ = exclF.Close()
		t.Fatal(err)
	}
	if _, err := copyImageLocked(ctx, img, dst, "", StrategyCopy, 0, nil); !errors.Is(err, ErrLocked) {
		_ = exclF.Close()
		t.Fatalf("copyImageLocked while exclusive lock held = %v, want ErrLocked", err)
	}
	// DeleteVolume while exclusive lock held fails with FailedPrecondition.
	_, err = e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()})
	wantCode(t, err, codes.FailedPrecondition, "DeleteVolume while exclusive lock held")
	_ = exclF.Close()

	// During copyImageLocked's verifySrc callback, the shared OFD lock must be held
	// (an exclusive lock attempt from another fd must fail with ErrLocked).
	verified := false
	if _, err := copyImageLocked(ctx, img, dst, "", StrategyCopy, 0, func() error {
		verified = true
		probeF, pErr := os.OpenFile(img, os.O_RDWR, 0)
		if pErr != nil {
			return pErr
		}
		defer func() { _ = probeF.Close() }()
		if lErr := lockFile(probeF, true); !errors.Is(lErr, ErrLocked) {
			return errors.New("expected exclusive lock to fail while copyImageLocked holds shared lock")
		}
		return nil
	}); err != nil {
		t.Fatalf("copyImageLocked failed: %v", err)
	}
	if !verified {
		t.Fatal("verifySrc callback was not invoked")
	}
}

type failingFindLoopsHost struct {
	*fakeHost
	findErr error
}

func (h *failingFindLoopsHost) FindLoops(string) ([]loopdev.Device, error) {
	return nil, h.findErr
}

func TestDeepReviewReleaseLoopsPropagatesFindError(t *testing.T) {
	injected := errors.New("injected EIO on /sys/block")
	ns := &NodeServer{
		Host: &failingFindLoopsHost{fakeHost: newFakeHost(), findErr: injected},
		Log:  logr.Discard(),
	}
	v := &nodeVolume{VolumeID: "shared/vol-err", Mode: ModeBlock, Image: "/nonexistent/disk.img"}
	_, err := ns.releaseLoops(v, logr.Discard())
	if !errors.Is(err, injected) {
		t.Fatalf("releaseLoops error = %v, want %v", err, injected)
	}
}

func TestDeepReviewBlockNodeGetVolumeStatsKubeletGlobalMapPath(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	a, fh := e.node(testNodeA)
	blkCap := newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)

	vol, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-stats",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 64 << 20},
		VolumeCapabilities: []*csi.VolumeCapability{blkCap},
		Parameters:         map[string]string{ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	volDevices := filepath.Join(t.TempDir(), "volumeDevices")
	publishPath := filepath.Join(volDevices, "publish", "pvc-blk-1", "pod-uid-1")
	globalMapPath := filepath.Join(volDevices, "pvc-blk-1", "dev", "pod-uid-1")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolume().GetVolumeId(),
		TargetPath:       publishPath,
		VolumeCapability: blkCap,
		VolumeContext:    vol.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}

	// Before kubelet bind-mounts the global map path, NodeGetVolumeStats must return NotFound.
	_, err = a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId:   vol.GetVolume().GetVolumeId(),
		VolumePath: globalMapPath,
	})
	wantCode(t, err, codes.NotFound, "unmounted kubelet global block map path")

	// Simulate kubelet's MapBlockVolume bind-mounting publishPath onto globalMapPath.
	if err := os.MkdirAll(filepath.Dir(globalMapPath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(globalMapPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := fh.BindMount(publishPath, globalMapPath, false); err != nil {
		t.Fatal(err)
	}

	stats, err := a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId:   vol.GetVolume().GetVolumeId(),
		VolumePath: globalMapPath,
	})
	if err != nil {
		t.Fatalf("NodeGetVolumeStats(globalMapPath): %v", err)
	}
	if stats.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("expected healthy block volume condition, got %+v", stats.GetVolumeCondition())
	}
	if len(stats.GetUsage()) == 0 || stats.GetUsage()[0].GetTotal() != vol.GetVolume().GetCapacityBytes() {
		t.Fatalf("unexpected block usage: %+v (want total=%d)", stats.GetUsage(), vol.GetVolume().GetCapacityBytes())
	}

	// Mismatched specName or podUID must still be rejected with NotFound.
	otherMapPath := filepath.Join(volDevices, "pvc-other", "dev", "pod-uid-1")
	_ = os.MkdirAll(filepath.Dir(otherMapPath), 0o750)
	_ = os.WriteFile(otherMapPath, nil, 0o600)
	_ = fh.BindMount(publishPath, otherMapPath, false)
	_, err = a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId:   vol.GetVolume().GetVolumeId(),
		VolumePath: otherMapPath,
	})
	wantCode(t, err, codes.NotFound, "mismatched specName block map path")

	// kubeletBlockPublishPath rejects degenerate paths.
	for _, bad := range []string{"/dev/nbd0", "/a/dev/b", "/x/y/notdev/pod"} {
		if got, ok := kubeletBlockPublishPath(bad); ok {
			t.Fatalf("kubeletBlockPublishPath(%q) = %q, want ok=false", bad, got)
		}
	}
}
