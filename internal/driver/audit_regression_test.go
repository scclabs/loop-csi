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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestAuditRepublishWrongPassphraseRejected verifies C-2: republishing an
// already-mounted encrypted volume with a wrong passphrase must fail with
// PermissionDenied instead of exposing the unlocked dm-crypt mapping.
func TestAuditRepublishWrongPassphraseRejected(t *testing.T) {
	ctx := t.Context()
	e := newNodeTestEnv(t)
	ctrl := &ControllerServer{Pools: e.pools, Runner: e.runner, AllowUnsharedPools: true, Log: logr.Discard()}
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-enc-repub",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamEncrypted: strTrue,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	vid := resp.GetVolume().GetVolumeId()
	vctx := resp.GetVolume().GetVolumeContext()

	node, _, fc, _ := e.node("node-enc-repub")
	t1 := filepath.Join(t.TempDir(), "t1")
	t2 := filepath.Join(t.TempDir(), "t2")

	// First publish formats & opens with correct passphrase.
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vid,
		TargetPath:       t1,
		VolumeCapability: rwCap,
		VolumeContext:    vctx,
		Secrets:          map[string]string{nfSecKey: "correct-horse-battery"},
	}); err != nil {
		t.Fatalf("first NodePublishVolume: %v", err)
	}

	// Republish to a second target with a wrong passphrase must be rejected.
	_, err = node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vid,
		TargetPath:       t2,
		VolumeCapability: rwCap,
		VolumeContext:    vctx,
		Secrets:          map[string]string{nfSecKey: "wrong-passphrase"},
	})
	wantCode(t, err, codes.PermissionDenied, "republish with wrong passphrase")
	if !fc.hasCall("verify ") {
		t.Fatalf("expected VerifyPassphrase call on republish, calls=%v", fc.calls)
	}

	// Republish with the matching passphrase must succeed.
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vid,
		TargetPath:       t2,
		VolumeCapability: rwCap,
		VolumeContext:    vctx,
		Secrets:          map[string]string{nfSecKey: "correct-horse-battery"},
	}); err != nil {
		t.Fatalf("republish with matching passphrase: %v", err)
	}
}

// TestAuditPublishModeMismatchAndCorruptMetaFailClosed verifies C-3:
// - Block volume published as Filesystem is rejected.
// - Filesystem volume published as Block with spoofed VolumeContext is rejected.
// - Corrupt volume.json fails closed with Internal.
func TestAuditPublishModeMismatchAndCorruptMetaFailClosed(t *testing.T) {
	ctx := t.Context()
	e := newNodeTestEnv(t)
	ctrl := &ControllerServer{Pools: e.pools, Runner: e.runner, AllowUnsharedPools: true, Log: logr.Discard()}
	node, _, _, _ := e.node("node-mode-check")

	// 1. Block volume published as Filesystem must fail.
	blkResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-blk-only",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters: map[string]string{
			ParamPool:       testPoolShared,
			ParamVolumeMode: string(VolModeBlock),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume block: %v", err)
	}
	_, err = node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         blkResp.GetVolume().GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "as-fs"),
		VolumeCapability: rwCap,
		VolumeContext:    blkResp.GetVolume().GetVolumeContext(),
	})
	wantCode(t, err, codes.InvalidArgument, "block volume published as filesystem")

	// 2. Filesystem volume published as Block with spoofed VolumeContext must fail.
	fsResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-fs-only",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatalf("CreateVolume fs: %v", err)
	}
	spoofedCtx := map[string]string{
		ParamVolumeMode:     string(VolModeBlock),
		ParamAllowBlockMode: strTrue,
	}
	_, err = node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         fsResp.GetVolume().GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "as-blk"),
		VolumeCapability: newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		VolumeContext:    spoofedCtx,
	})
	wantCode(t, err, codes.InvalidArgument, "fs volume published as block via spoofed context")

	// 3. Corrupt volume.json must fail closed with Internal.
	fsID, err := ParseVolumeID(fsResp.GetVolume().GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	vp := pathsOf(e.pool, fsID.Name)
	if err := os.WriteFile(vp.Meta, []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         fsResp.GetVolume().GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "corrupt-meta"),
		VolumeCapability: rwCap,
		VolumeContext:    fsResp.GetVolume().GetVolumeContext(),
	})
	wantCode(t, err, codes.Internal, "corrupt volume.json fail closed")
}

type auditSelfFenceHost struct {
	*featureHost

	sfMu          sync.Mutex
	remountCalls  []string
	fenceBlkCalls []string
	remountErr    error
}

func (h *auditSelfFenceHost) RemountReadOnly(target string) error {
	h.sfMu.Lock()
	h.remountCalls = append(h.remountCalls, target)
	err := h.remountErr
	h.sfMu.Unlock()
	return err
}

var _ SelfFenceHost = (*auditSelfFenceHost)(nil)

func (h *auditSelfFenceHost) FenceBlockDevice(devPath string) error {
	h.sfMu.Lock()
	h.fenceBlkCalls = append(h.fenceBlkCalls, devPath)
	h.sfMu.Unlock()
	return nil
}

func (h *auditSelfFenceHost) CheckFSHealth(string, FSType) error {
	return nil
}

// TestAuditSelfFencePersistsAcrossRestartAndRejectsExpand verifies C-4, C-5, H-5, L-3:
// - RW loop raw-block volumes are fenced via FenceBlockDevice.
// - Failed RemountReadOnly leaves fenceDone=false so subsequent ticks retry.
// - SelfFenced is persisted in state.json and preserved across NodeServer restart.
// - NodeExpandVolume rejects self-fenced volumes with FailedPrecondition.
func TestAuditSelfFencePersistsAcrossRestartAndRejectsExpand(t *testing.T) {
	ctx := t.Context()
	e := newNodeTestEnv(t)
	ctrl := &ControllerServer{Pools: e.pools, Runner: e.runner, AllowUnsharedPools: true, Log: logr.Discard()}

	fsResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-sf-fs",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatal(err)
	}
	blkResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-sf-blk",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters: map[string]string{
			ParamPool:       testPoolShared,
			ParamVolumeMode: string(VolModeBlock),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sfHost := &auditSelfFenceHost{featureHost: newFeatureHost()}
	stateDir := t.TempDir()
	node := &NodeServer{
		NodeID:             "node-sf",
		Pools:              e.pools,
		AllowUnsharedPools: true,
		Host:               sfHost,
		Runner:             e.runner,
		StateDir:           stateDir,
		LeaseTTL:           DefaultLeaseTTL,
		SelfFence:          true,
		Now:                e.clockNow,
		Log:                logr.Discard(),
		readDevSB:          e.runner.readDevSB,
		readDevSz:          e.runner.readDevSz,
		DriverName:         DefaultDriverName,
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("node.Start: %v", err)
	}
	t.Cleanup(node.Close)

	fsTarget := filepath.Join(t.TempDir(), "fs-mnt")
	blkTarget := filepath.Join(t.TempDir(), "blk-mnt")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         fsResp.GetVolume().GetVolumeId(),
		TargetPath:       fsTarget,
		VolumeCapability: rwCap,
		VolumeContext:    fsResp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish fs: %v", err)
	}
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         blkResp.GetVolume().GetVolumeId(),
		TargetPath:       blkTarget,
		VolumeCapability: newBlockCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
		VolumeContext:    blkResp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish blk: %v", err)
	}

	// Simulate transient EBUSY on RemountReadOnly during first fence pass.
	sfHost.sfMu.Lock()
	sfHost.remountErr = errors.New("device busy")
	sfHost.sfMu.Unlock()

	node.fencePoolVolumes(e.pool.Path, time.Minute, 30*time.Second)

	sfHost.sfMu.Lock()
	gotBlkFences := len(sfHost.fenceBlkCalls)
	gotRemounts1 := len(sfHost.remountCalls)
	sfHost.remountErr = nil
	sfHost.sfMu.Unlock()

	if gotBlkFences == 0 {
		t.Fatal("expected FenceBlockDevice to be called for RW block loop volume")
	}
	if gotRemounts1 == 0 {
		t.Fatal("expected RemountReadOnly to be attempted for RW filesystem volume")
	}

	// Second fence pass must retry the FS volume whose RemountReadOnly failed.
	node.fencePoolVolumes(e.pool.Path, time.Minute, 30*time.Second)
	sfHost.sfMu.Lock()
	gotRemounts2 := len(sfHost.remountCalls)
	sfHost.sfMu.Unlock()
	if gotRemounts2 <= gotRemounts1 {
		t.Fatalf("expected RemountReadOnly retry after initial failure: first=%d second=%d", gotRemounts1, gotRemounts2)
	}

	// NodeExpandVolume must refuse fenced volume with FailedPrecondition.
	_, err = node.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{
		VolumeId:      fsResp.GetVolume().GetVolumeId(),
		VolumePath:    fsTarget,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2 * MinVolumeSize},
	})
	wantCode(t, err, codes.FailedPrecondition, "NodeExpandVolume on self-fenced volume")

	// Restart NodeServer from persisted stateDir; SelfFenced must remain set
	// so recovery does not resume lease heartbeats on a fenced volume.
	node.Close()
	node2 := &NodeServer{
		NodeID:             "node-sf",
		Pools:              e.pools,
		AllowUnsharedPools: true,
		Host:               sfHost,
		Runner:             e.runner,
		StateDir:           stateDir,
		LeaseTTL:           DefaultLeaseTTL,
		SelfFence:          true,
		Now:                e.clockNow,
		Log:                logr.Discard(),
		readDevSB:          e.runner.readDevSB,
		readDevSz:          e.runner.readDevSz,
		DriverName:         DefaultDriverName,
	}
	if err := node2.Start(ctx); err != nil {
		t.Fatalf("node2.Start: %v", err)
	}
	t.Cleanup(node2.Close)

	fsVolID, err := ParseVolumeID(fsResp.GetVolume().GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	blkVolID, err := ParseVolumeID(blkResp.GetVolume().GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	node2.mu.Lock()
	vFS := node2.vols[fsVolID]
	vBlk := node2.vols[blkVolID]
	node2.mu.Unlock()
	if vFS == nil || !vFS.SelfFenced || !vFS.selfFenced.Load() {
		t.Fatalf("expected recovered FS volume to remain SelfFenced, got %+v", vFS)
	}
	if vBlk == nil || !vBlk.SelfFenced || !vBlk.selfFenced.Load() {
		t.Fatalf("expected recovered block volume to remain SelfFenced, got %+v", vBlk)
	}
	if vFS.heartbeat.Load() != nil {
		t.Fatal("recovered self-fenced volume must not restart lease heartbeat")
	}
}

// TestAuditLeaseFallbackAndHolderInboxServerClock verifies H-7 and H-9:
//   - When <node>.lease is stale on disk, leaseAliveWithClock(..., useServerClock=true)
//     still treats a fresh per-volume disk.img.lease as alive.
//   - holderInbox uses server clock when c.Now == nil so local NTP skew doesn't drop freezes.
func TestAuditLeaseFallbackAndHolderInboxServerClock(t *testing.T) {
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	ttl := 60 * time.Second
	now := time.Now().UTC()

	// Write a stale node lease (backdated mtime + old Heartbeat).
	const skewNode = "node-skew"
	nl := &NodeLease{
		Node:          skewNode,
		Started:       now.Add(-10 * time.Minute),
		Heartbeat:     now.Add(-5 * time.Minute),
		ActiveVolumes: 1,
	}
	if err := writeNodeLease(pool.Path, nl); err != nil {
		t.Fatal(err)
	}
	staleTime := now.Add(-5 * time.Minute)
	if err := os.Chtimes(nodeLeasePath(pool.Path, skewNode), staleTime, staleTime); err != nil {
		t.Fatal(err)
	}

	// Write a fresh per-volume lease with recent mtime.
	volID, err := ParseVolumeID(pool.Name + "/vol-fallback")
	if err != nil {
		t.Fatal(err)
	}
	vp := pathsOf(pool, volID.Name)
	if err := os.MkdirAll(vp.Dir, 0o750); err != nil {
		t.Fatal(err)
	}
	vl := &Lease{
		Node:      skewNode,
		VolumeID:  volID.String(),
		Acquired:  now,
		Heartbeat: now,
	}
	if err := writeLease(vp.Lease, vl); err != nil {
		t.Fatal(err)
	}
	readBack, err := readLease(vp.Lease)
	if err != nil || readBack == nil {
		t.Fatalf("readLease: %v", err)
	}

	// Even with useServerClock=true and a stale <node>.lease, fresh per-volume lease must keep it alive.
	if !leaseAliveWithClock(pool.Path, readBack, now, ttl, nil, true) {
		t.Fatal("expected leaseAliveWithClock to fall back to fresh per-volume lease when node lease is stale")
	}

	// Refresh node lease with current server mtime, but give Heartbeat a 10-minute client clock skew.
	nl.Heartbeat = now.Add(-10 * time.Minute)
	if err := writeNodeLease(pool.Path, nl); err != nil {
		t.Fatal(err)
	}
	ctrl := &ControllerServer{
		Pools:    pools,
		LeaseTTL: ttl,
		Log:      logr.Discard(),
	}
	if got := ctrl.holderInbox(pool, volID.Name); got != skewNode {
		t.Fatalf("holderInbox with skewed client RenewedAt but fresh mtime = %q, want %q", got, skewNode)
	}
}

// TestAuditCreateLockBlocksConcurrentDelete verifies C-6 & H-11:
// DeleteVolume and DeleteSnapshot must return Aborted while .create.lock is held.
func TestAuditCreateLockBlocksConcurrentDelete(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	vol, err := e.create("vol-createlock", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapResp, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-createlock",
		SourceVolumeId: vol.GetVolumeId(),
	})
	if err != nil {
		t.Fatal(err)
	}

	vid, err := ParseVolumeID(vol.GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	vp := pathsOf(e.pool, vid.Name)
	volLock, err := tryAcquireCreateLock(vp.Dir)
	if err != nil {
		t.Fatalf("tryAcquireCreateLock(vol): %v", err)
	}
	_, err = e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()})
	wantCode(t, err, codes.Aborted, "DeleteVolume while .create.lock held")
	_ = volLock.Close()

	sid, err := ParseSnapshotID(snapResp.GetSnapshot().GetSnapshotId())
	if err != nil {
		t.Fatal(err)
	}
	snapDir := fileSnapshotDir(e.pool, sid.Name)
	snapLock, err := tryAcquireCreateLock(snapDir)
	if err != nil {
		t.Fatalf("tryAcquireCreateLock(snap): %v", err)
	}
	_, err = e.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapResp.GetSnapshot().GetSnapshotId()})
	wantCode(t, err, codes.Aborted, "DeleteSnapshot while .create.lock held")
	_ = snapLock.Close()

	// Once released, both deletes succeed.
	if _, err := e.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapResp.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatalf("DeleteSnapshot after unlock: %v", err)
	}
	if _, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("DeleteVolume after unlock: %v", err)
	}
}

// TestAuditMetaLockErrorPropagatedInExpandAndModify verifies C-7:
// Contended .meta.lock with a cancelled context must fail instead of proceeding unlocked.
func TestAuditMetaLockErrorPropagatedInExpandAndModify(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	vol, err := e.create("vol-metalock", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	vid, err := ParseVolumeID(vol.GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	vp := pathsOf(e.pool, vid.Name)

	metaLock, err := acquireMetaLock(ctx, vp.Dir)
	if err != nil {
		t.Fatalf("acquireMetaLock: %v", err)
	}
	defer func() { _ = metaLock.Close() }()

	cctx, cancel := context.WithCancel(ctx)
	cancel()

	_, err = e.ctrl.ControllerExpandVolume(cctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      vol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2 * MinVolumeSize},
	})
	if err == nil {
		t.Fatal("expected ControllerExpandVolume to fail when .meta.lock acquisition is cancelled")
	}

	_, err = e.ctrl.ControllerModifyVolume(cctx, &csi.ControllerModifyVolumeRequest{
		VolumeId:          vol.GetVolumeId(),
		MutableParameters: map[string]string{ParamReadIOPSLimit: "500"},
	})
	if err == nil {
		t.Fatal("expected ControllerModifyVolume to fail when .meta.lock acquisition is cancelled")
	}
}

// TestAuditTrashStripsZombieLeaseAndRejectsLegacyCollision verifies H-10 and M-13.
func TestAuditTrashStripsZombieLeaseAndRejectsLegacyCollision(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	e.ctrl.TrashRetention = 10 * time.Minute

	vol, err := e.create("vol-trash-lease", MinVolumeSize, nil)
	if err != nil {
		t.Fatal(err)
	}
	vid, err := ParseVolumeID(vol.GetVolumeId())
	if err != nil {
		t.Fatal(err)
	}
	vp := pathsOf(e.pool, vid.Name)

	// Plant an expired lease (so DeleteVolume sees it as inactive and moves it to .trash).
	stale := &Lease{
		Node:      "dead-node",
		VolumeID:  vol.GetVolumeId(),
		Acquired:  time.Now().Add(-3 * time.Hour),
		Heartbeat: time.Now().Add(-2 * time.Hour),
	}
	if err := writeLease(vp.Lease, stale); err != nil {
		t.Fatal(err)
	}
	oldT := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(vp.Lease, oldT, oldT); err != nil {
		t.Fatal(err)
	}

	if _, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("DeleteVolume to trash: %v", err)
	}
	entries, err := ListPoolTrash(e.pool)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListPoolTrash: len=%d err=%v", len(entries), err)
	}
	trashLease := filepath.Join(trashDir(e.pool.Path), entries[0].EntryName, LeaseName)
	if _, err := os.Stat(trashLease); !os.IsNotExist(err) {
		t.Fatalf("expected stale lease stripped from trash entry, stat err=%v", err)
	}

	// Create a legacy v0.x directory with the same volume name; RestoreTrashEntry must refuse collision.
	legacyDir := filepath.Join(e.pool.Path, vid.Name)
	if err := os.MkdirAll(legacyDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreTrashEntry(e.pool, entries[0].EntryName); err == nil {
		t.Fatal("expected RestoreTrashEntry to reject collision with legacy volume path")
	}
	if err := os.RemoveAll(legacyDir); err != nil {
		t.Fatal(err)
	}

	// Re-plant a zombie lease inside trash entry; RestoreTrashEntry must strip it.
	if err := writeLease(trashLease, stale); err != nil {
		t.Fatal(err)
	}
	restoredID, err := RestoreTrashEntry(e.pool, entries[0].EntryName)
	if err != nil {
		t.Fatalf("RestoreTrashEntry: %v", err)
	}
	if restoredID.String() != vol.GetVolumeId() {
		t.Fatalf("restored ID = %q, want %q", restoredID.String(), vol.GetVolumeId())
	}
	if _, err := os.Stat(pathsOf(e.pool, vid.Name).Lease); !os.IsNotExist(err) {
		t.Fatalf("expected restored volume to have no zombie lease, stat err=%v", err)
	}

	// Verify M-13: StartGC still purges expired .trash when OrphanCleanupInterval == 0.
	if _, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("DeleteVolume second time: %v", err)
	}
	entries2, err := ListPoolTrash(e.pool)
	if err != nil || len(entries2) != 1 {
		t.Fatalf("ListPoolTrash second: len=%d err=%v", len(entries2), err)
	}
	e.ctrl.OrphanCleanupInterval = 0
	e.ctrl.TrashRetention = time.Minute
	e.ctrl.Now = func() time.Time { return time.Now().Add(2 * time.Hour) }

	gcCtx, cancelGC := context.WithCancel(ctx)
	cancelGC()
	e.ctrl.StartGC(gcCtx)
	rem, err := ListPoolTrash(e.pool)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected StartGC to purge expired trash with OrphanCleanupInterval==0, remaining=%d err=%v", len(rem), err)
	}
}

// TestAuditSingleNodeMultiWriterCapabilities verifies H-12.
func TestAuditSingleNodeMultiWriterCapabilities(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)

	ctrlCaps, err := e.ctrl.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	foundCtrl := false
	for _, c := range ctrlCaps.GetCapabilities() {
		if c.GetRpc().GetType() == csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER {
			foundCtrl = true
			break
		}
	}
	if !foundCtrl {
		t.Fatal("ControllerGetCapabilities missing SINGLE_NODE_MULTI_WRITER")
	}

	nodeEnv := newNodeTestEnv(t)
	node, _, _, _ := nodeEnv.node("node-caps")
	nodeCaps, err := node.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	foundNode := false
	for _, c := range nodeCaps.GetCapabilities() {
		if c.GetRpc().GetType() == csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER {
			foundNode = true
			break
		}
	}
	if !foundNode {
		t.Fatal("NodeGetCapabilities missing SINGLE_NODE_MULTI_WRITER")
	}
}

// TestAuditGetCapacityPreallocateAndXFSMountFlags verifies M-5 and M-7.
func TestAuditGetCapacityPreallocateAndXFSMountFlags(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	e.ctrl.OverprovisionRatio = 4.0

	capThin, err := e.ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: testPoolShared, ParamPreallocate: "false"},
	})
	if err != nil {
		t.Fatalf("GetCapacity thin: %v", err)
	}
	capPrealloc, err := e.ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		Parameters: map[string]string{ParamPool: testPoolShared, ParamPreallocate: strTrue},
	})
	if err != nil {
		t.Fatalf("GetCapacity preallocate: %v", err)
	}
	if capPrealloc.GetAvailableCapacity() >= capThin.GetAvailableCapacity() {
		t.Fatalf("expected preallocate=true capacity (%d) < thin 4x overprovision capacity (%d)",
			capPrealloc.GetAvailableCapacity(), capThin.GetAvailableCapacity())
	}

	// M-7: GetCapacity with XFS mount flag and unspecified fsType must succeed.
	xfsFlagCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{
			Mount: &csi.VolumeCapability_MountVolume{
				MountFlags: []string{"allocsize=1m", optNoatime},
			},
		},
		AccessMode: &csi.VolumeCapability_AccessMode{
			Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		},
	}
	if _, err := e.ctrl.GetCapacity(ctx, &csi.GetCapacityRequest{
		VolumeCapabilities: []*csi.VolumeCapability{xfsFlagCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	}); err != nil {
		t.Fatalf("GetCapacity with XFS mount flag and empty fsType: %v", err)
	}

	// M-7: Cloning an XFS volume with XFS mount flags and unspecified fsType must succeed.
	xfsSrc, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-xfs-src",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{newMountCap("xfs", nil, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)},
		Parameters:         map[string]string{ParamPool: testPoolShared},
	})
	if err != nil {
		t.Fatalf("CreateVolume xfs source: %v", err)
	}
	if _, err := e.ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "vol-xfs-clone-flags",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{xfsFlagCap},
		Parameters:         map[string]string{ParamPool: testPoolShared},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: xfsSrc.GetVolume().GetVolumeId()},
			},
		},
	}); err != nil {
		t.Fatalf("clone XFS volume with XFS mount flags and empty fsType: %v", err)
	}
}

// TestAuditNameIndexBatchEvictionAndTimestampedTombstone verifies M-8 and M-9.
func TestAuditNameIndexBatchEvictionAndTimestampedTombstone(t *testing.T) {
	idx := newNameIndex(VolumesDir, time.Minute)
	poolDir := t.TempDir()
	p := Pool{Name: testPoolShared, Path: poolDir}
	for _, name := range []string{"a", "b", "c", "d"} {
		if err := os.MkdirAll(pathsOf(p, name).Dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.ensureFresh(p, time.Now()); err != nil {
		t.Fatal(err)
	}
	idx.mu.Lock()
	gen := idx.pools[p.Name].gen
	idx.mu.Unlock()
	idx.removeBatchIfGen(p.Name, []string{"a", "c"}, gen)
	idx.mu.Lock()
	names := append([]string(nil), idx.pools[p.Name].names...)
	idx.mu.Unlock()
	if len(names) != 2 || names[0] != "b" || names[1] != "d" {
		t.Fatalf("after removeBatchIfGen got %v, want [b d]", names)
	}

	// M-9: cleanStaging must respect timestamp embedded in .deleting-<unixSec>-...
	poolRoot := t.TempDir()
	now := time.Unix(1_700_000_000, 0)
	recentName := fmt.Sprintf(".deleting-%d-vol-recent-abc123", now.Add(-5*time.Minute).Unix())
	oldName := fmt.Sprintf(".deleting-%d-vol-old-def456", now.Add(-2*time.Hour).Unix())
	recentPath := filepath.Join(poolRoot, StagingDir, recentName)
	oldPath := filepath.Join(poolRoot, StagingDir, oldName)
	if err := os.MkdirAll(recentPath, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(oldPath, 0o750); err != nil {
		t.Fatal(err)
	}
	// Backdate mtime on recent tombstone (as happens when renaming an old volume dir).
	veryOld := now.Add(-24 * time.Hour)
	if err := os.Chtimes(recentPath, veryOld, veryOld); err != nil {
		t.Fatal(err)
	}

	removed, err := cleanStaging(poolRoot, time.Hour, now)
	if err != nil {
		t.Fatalf("cleanStaging: %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if _, err := os.Stat(recentPath); err != nil {
		t.Fatalf("recent timestamped tombstone should be kept despite old mtime: %v", err)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("old timestamped tombstone should be removed, stat err=%v", err)
	}
}

// TestAuditServerPanicRecoveryAndMetricsPreInit verifies H-14a, M-10, M-11, L-6.
func TestAuditServerPanicRecoveryAndMetricsPreInit(t *testing.T) {
	// H-14a: logInterceptor must recover panics and return codes.Internal.
	m := NewMetrics()
	ic := logInterceptor(logr.Discard(), m)
	_, err := ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Node/NodePublishVolume"}, func(context.Context, any) (any, error) {
		panic("boom-in-handler")
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("panic recovery status = %v, want Internal", status.Code(err))
	}

	// L-6: ServeWithOptions must reject unix://host/path with non-empty host.
	if err := ServeWithOptions(t.Context(), "unix://host/tmp/csi.sock", nil, nil, nil, ServeOptions{}); err == nil {
		t.Fatal("expected ServeWithOptions to reject unix://host/path")
	}

	// M-10: ServeWithOptions must return nil cleanly on pre-cancelled context.
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	sock := filepath.Join(t.TempDir(), "csi.sock")
	if err := ServeWithOptions(cctx, "unix://"+sock, nil, nil, nil, ServeOptions{}); err != nil {
		t.Fatalf("ServeWithOptions on pre-cancelled context: %v", err)
	}

	// M-11: RegisterNodeCollector pre-initializes fsck_runs_total{result="failed"|"repaired"} to 0.
	m.RegisterNodeCollector(func() NodeMetricSnapshot {
		return NodeMetricSnapshot{}
	})
	mfs, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	seenResults := map[string]bool{}
	for _, mf := range mfs {
		if mf.GetName() != "loop_csi_fsck_runs_total" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == labelResult {
					seenResults[lp.GetValue()] = true
				}
			}
		}
	}
	if !seenResults["failed"] || !seenResults["repaired"] {
		t.Fatalf("expected loop_csi_fsck_runs_total to pre-initialize failed and repaired labels, got %v", seenResults)
	}
}
