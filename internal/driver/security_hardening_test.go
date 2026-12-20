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
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSecurityLCSI01BlockOptInAndCrossModeTransitions(t *testing.T) {
	ctx := t.Context()
	poolDir := t.TempDir()
	pools, err := NewPools([]Pool{{Name: testPoolShared, Path: poolDir}})
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             &ctrlTestRunner{t: t},
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}

	// 1. Default Filesystem StorageClass rejects Block PVC unless allowBlockMode=true or volumeMode=block.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-denied",
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for Block PVC on default class, got %v", err)
	}

	// 2. Explicit volumeMode=block succeeds.
	blkResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-src",
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	if err != nil {
		t.Fatalf("CreateVolume(volumeMode=block): %v", err)
	}
	blkID := blkResp.GetVolume().GetVolumeId()

	// 3. Cloning Block -> Filesystem MUST be rejected.
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-to-fs",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: blkID},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Block -> Filesystem clone got %v, want InvalidArgument", err)
	}

	// 4. Snapshot of Block volume persists VolumeMode=block in meta.json, and restoring as Filesystem MUST fail.
	snapResp, err := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "blk-snap",
		SourceVolumeId: blkID,
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(blk-src): %v", err)
	}
	snapID := snapResp.GetSnapshot().GetSnapshotId()
	sm, err := readJSON[snapshotMeta](filepath.Join(fileSnapshotDir(pools[testPoolShared], "blk-snap"), SnapshotMetaName))
	if err != nil {
		t.Fatalf("read snapshot meta.json: %v", err)
	}
	if sm.VolumeMode != VolModeBlock {
		t.Fatalf("snapshot meta VolumeMode = %q, want %q", sm.VolumeMode, VolModeBlock)
	}
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "blk-snap-to-fs",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Block snapshot -> Filesystem restore got %v, want InvalidArgument", err)
	}

	// 5. Encrypted <-> Unencrypted clone and snapshot restore MUST be rejected.
	encResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "enc-src",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared, ParamEncrypted: strTrue},
	})
	if err != nil {
		t.Fatalf("CreateVolume(encrypted=true): %v", err)
	}
	encID := encResp.GetVolume().GetVolumeId()
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "enc-to-plain",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: encID},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Encrypted -> Unencrypted clone got %v, want InvalidArgument", err)
	}
	encSnap, err := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "enc-snap",
		SourceVolumeId: encID,
	})
	if err != nil {
		t.Fatalf("CreateSnapshot(enc-src): %v", err)
	}
	_, err = ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "enc-snap-to-plain",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: encSnap.GetSnapshot().GetSnapshotId()},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Encrypted snapshot -> Unencrypted restore got %v, want InvalidArgument", err)
	}
}

func TestSecurityLCSI02TrimIntervalAndEphemeralCaps(t *testing.T) {
	// 1. Non-zero trimInterval < 1m is rejected in ParseVolumeParams and ParseMutableParams.
	for _, bad := range []string{"1ns", "500ms", "59s"} {
		if _, err := ParseVolumeParams(map[string]string{ParamTrimInterval: bad}); err == nil {
			t.Fatalf("ParseVolumeParams accepted trimInterval=%q", bad)
		}
		if _, err := ParseMutableParams(map[string]string{ParamTrimInterval: bad}); err == nil {
			t.Fatalf("ParseMutableParams accepted trimInterval=%q", bad)
		}
	}
	if _, err := ParseVolumeParams(map[string]string{ParamTrimInterval: "0"}); err != nil {
		t.Fatalf("ParseVolumeParams rejected trimInterval=0: %v", err)
	}
	if _, err := ParseVolumeParams(map[string]string{ParamTrimInterval: "1m"}); err != nil {
		t.Fatalf("ParseVolumeParams rejected trimInterval=1m: %v", err)
	}
	// applyVolumeAttrs ignores sub-minute trimInterval from attrs.json.
	badInt := "1ns"
	trimInt := 5 * time.Minute
	var trimOn bool
	var trimMin uint64
	var qos QoSLimits
	applyVolumeAttrs(&VolumeAttrs{TrimInterval: &badInt}, &trimOn, &trimMin, &trimInt, &qos)
	if trimInt != 5*time.Minute {
		t.Fatalf("applyVolumeAttrs overwrote trimInt with %v", trimInt)
	}

	// 2. Ephemeral volume size exceeding MaxEphemeralVolumeSize is rejected with OutOfRange.
	e := newEnv(t)
	nodeA, _ := e.node(testNodeA)
	nodeA.MaxEphemeralVolumeSize = 2 << 30 // 2 GiB
	_, err := nodeA.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:         "eph-huge",
		TargetPath:       filepath.Join(t.TempDir(), "tgt"),
		VolumeCapability: rwCap,
		VolumeContext: map[string]string{
			csiParamEphemeral:  strTrue,
			ParamPool:          testPoolShared,
			ParamEphemeralSize: "4Gi",
		},
	})
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("oversized ephemeral volume got %v, want OutOfRange", err)
	}
}

func countThawCalls(h *fakeHost) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.calls {
		if c == "thaw" || strings.HasPrefix(c, "thaw ") {
			n++
		}
	}
	return n
}

func TestSecurityLCSI03FreezeTimeoutOnReadErrLocalTimerRecoveryAndLock(t *testing.T) {
	// 1. pollFreeze enforces maxHold BEFORE reading freeze.req (survives ESTALE/EIO).
	e := newEnv(t)
	nodeA, hostA := e.node(testNodeA)
	volDir := t.TempDir()
	// Make freeze.req a directory so readFreezeReqBuf returns an error.
	badReq := freezeReqPath(volDir)
	if err := os.Mkdir(badReq, 0o700); err != nil {
		t.Fatal(err)
	}

	v := &nodeVolume{VolumeID: "shared/v1", Mount: "/mnt/v1", Lease: filepath.Join(volDir, LeaseName)}
	w := &freezeWatcher{
		id:         "f1",
		activePath: badReq,
		reqPath:    badReq,
		ackPath:    freezeAckPath(volDir),
		frozenAt:   time.Now().Add(-2 * time.Second),
		maxHold:    time.Second,
	}
	nodeA.pollFreeze(v, w)
	if countThawCalls(hostA) != 1 {
		t.Fatalf("pollFreeze did not thaw on timeout when freeze.req returned error: thawed=%d", countThawCalls(hostA))
	}
	if w.isFrozen() {
		t.Fatal("watcher still marked frozen after timeout")
	}

	// 2. Independent local time.AfterFunc safety timer thaws even if pollFreeze is never called again.
	volDir2 := t.TempDir()
	reqPath2 := freezeReqPath(volDir2)
	if err := writeFileAtomic(reqPath2, []byte(`{"id":"f2","durationMs":60}`)); err != nil {
		t.Fatal(err)
	}
	before := countThawCalls(hostA)
	v2 := &nodeVolume{VolumeID: "shared/v2", Mount: "/mnt/v2", Lease: filepath.Join(volDir2, LeaseName)}
	w2 := &freezeWatcher{reqPath: reqPath2, ackPath: freezeAckPath(volDir2)}
	nodeA.pollFreeze(v2, w2)
	if !w2.isFrozen() {
		t.Fatal("expected watcher to freeze v2")
	}
	deadline := time.Now().Add(2 * time.Second)
	for countThawCalls(hostA) <= before && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if countThawCalls(hostA) <= before {
		t.Fatal("local time.AfterFunc safety timer did not thaw volume")
	}

	// 3. recoverModeState calls idempotent Thaw on ModeReadWrite recovery.
	before = countThawCalls(hostA)
	rwMount := filepath.Join(t.TempDir(), "rw-mount")
	hostA.mu.Lock()
	hostA.mounts[rwMount] = "/dev/loop0"
	hostA.mu.Unlock()
	vRec := &nodeVolume{VolumeID: "shared/vrec", Mode: ModeReadWrite, Mount: rwMount}
	dropped, _, err := nodeA.recoverModeState(t.Context(), vRec, []string{"/tgt"}, "", logr.Discard())
	if err != nil || dropped {
		t.Fatalf("recoverModeState = (%v, %v), want (false, nil)", dropped, err)
	}
	if countThawCalls(hostA) != before+1 {
		t.Fatalf("recoverModeState did not call Thaw on ModeReadWrite recovery: got %d, want %d", countThawCalls(hostA), before+1)
	}

	// 4. acquireFreezeLock serializes concurrent callers on <volDir>/.freeze.lock.
	lockDir := t.TempDir()
	lk1, err := acquireFreezeLock(t.Context(), lockDir)
	if err != nil {
		t.Fatalf("acquireFreezeLock #1: %v", err)
	}
	shortCtx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if lk2, err := acquireFreezeLock(shortCtx, lockDir); err == nil {
		_ = lk2.Close()
		t.Fatal("second concurrent acquireFreezeLock unexpectedly succeeded")
	}
	_ = lk1.Close()
	lk3, err := acquireFreezeLock(t.Context(), lockDir)
	if err != nil {
		t.Fatalf("acquireFreezeLock after release: %v", err)
	}
	_ = lk3.Close()
}

func TestSecurityLCSI04PublishRawSingleFileBindMount(t *testing.T) {
	e := newEnv(t)
	nodeA, hostA := e.node(testNodeA)
	vol, err := e.create("raw-sec", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	vol.VolumeContext[ParamReadOnlyMode] = string(ReadOnlyRaw)

	target := filepath.Join(t.TempDir(), "raw-target")
	if _, err := nodeA.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		Readonly:         true,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, true),
		VolumeContext:    vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume(raw): %v", err)
	}

	// Target must be bind-mounted from private stage dir (NOT the pool volume dir),
	// and target/disk.img must be bind-mounted directly from disk.img.
	hostA.mu.Lock()
	dirSrc := hostA.mounts[target]
	fileSrc := hostA.mounts[filepath.Join(target, ImageName)]
	dirRO := hostA.readOnly[target]
	fileRO := hostA.readOnly[filepath.Join(target, ImageName)]
	hostA.mu.Unlock()

	volDir := filepath.Dir(fileSrc)
	if dirSrc == volDir {
		t.Fatalf("publishRaw exposed entire volume directory %q instead of private stage dir", dirSrc)
	}
	if filepath.Base(fileSrc) != ImageName || !dirRO || !fileRO {
		t.Fatalf("unexpected raw bind mounts: dirSrc=%q(ro=%v) fileSrc=%q(ro=%v)", dirSrc, dirRO, fileSrc, fileRO)
	}

	if _, err := nodeA.NodeUnpublishVolume(t.Context(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   vol.GetVolumeId(),
		TargetPath: target,
	}); err != nil {
		t.Fatalf("NodeUnpublishVolume(raw): %v", err)
	}
	hostA.mu.Lock()
	_, fileStillMounted := hostA.mounts[filepath.Join(target, ImageName)]
	_, dirStillMounted := hostA.mounts[target]
	hostA.mu.Unlock()
	if fileStillMounted || dirStillMounted {
		t.Fatalf("raw mounts leaked after unpublish: dir=%v file=%v", dirStillMounted, fileStillMounted)
	}
}

func TestSecurityLCSI05EncryptedDualDeviceQoSAndMultiTargetPods(t *testing.T) {
	n := &NodeServer{Crypt: cryptManager{}}
	vEnc := &nodeVolume{Device: "/dev/loop3", CryptName: "loop-csi-0123456789abcdef"}
	devs := n.qosDevices(vEnc)
	if len(devs) != 2 || devs[0] != "/dev/mapper/loop-csi-0123456789abcdef" || devs[1] != "/dev/loop3" {
		t.Fatalf("qosDevices(encrypted) = %v, want [/dev/mapper/... /dev/loop3]", devs)
	}

	e := newEnv(t)
	nodeA, _ := e.node(testNodeA)
	fq := newFakeQoS()
	nodeA.QoS = fq
	vol, err := e.create("qos-multi", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	vol.VolumeContext[ParamReadIOPSLimit] = "100"
	vol.VolumeContext[ParamWriteIOPSLimit] = "200"

	t1 := filepath.Join(t.TempDir(), "pod1")
	t2 := filepath.Join(t.TempDir(), "pod2")
	const pod1 = "11111111-1111-1111-1111-111111111111"
	const pod2 = "22222222-2222-2222-2222-222222222222"
	ctx1 := maps.Clone(vol.GetVolumeContext())
	ctx1[csiParamPodUID] = pod1
	ctx2 := maps.Clone(vol.GetVolumeContext())
	ctx2[csiParamPodUID] = pod2

	if _, err := nodeA.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       t1,
		VolumeCapability: rwCap,
		VolumeContext:    ctx1,
	}); err != nil {
		t.Fatalf("publish pod1: %v", err)
	}
	if _, err := nodeA.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       t2,
		VolumeCapability: rwCap,
		VolumeContext:    ctx2,
	}); err != nil {
		t.Fatalf("publish pod2: %v", err)
	}

	hasPodQoS := func(uid string) bool {
		fq.mu.Lock()
		defer fq.mu.Unlock()
		for k := range fq.applied {
			if strings.HasPrefix(k, uid+"|") {
				return true
			}
		}
		return false
	}
	if !hasPodQoS(pod1) || !hasPodQoS(pod2) {
		t.Fatalf("expected QoS applied to both pods, got pod1=%v pod2=%v", hasPodQoS(pod1), hasPodQoS(pod2))
	}

	// Unpublishing pod2 clears pod2's QoS while leaving pod1 active.
	if _, err := nodeA.NodeUnpublishVolume(t.Context(), &csi.NodeUnpublishVolumeRequest{
		VolumeId:   vol.GetVolumeId(),
		TargetPath: t2,
	}); err != nil {
		t.Fatalf("unpublish pod2: %v", err)
	}
	if !hasPodQoS(pod1) || hasPodQoS(pod2) {
		t.Fatalf("expected pod1 active and pod2 cleared after pod2 unpublish, got pod1=%v pod2=%v", hasPodQoS(pod1), hasPodQoS(pod2))
	}
}

func TestSecurityLCSI06CryptConcurrencyLimit(t *testing.T) {
	sem := make(chan struct{}, 1)
	sem <- struct{}{} // occupy the only slot
	m := cryptManager{sem: sem}

	shortCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := m.Format(shortCtx, "/dev/loop0", []byte("secret")); err == nil {
		t.Fatal("Format should block and fail with context deadline when crypt semaphore is full")
	}
	<-sem
}
