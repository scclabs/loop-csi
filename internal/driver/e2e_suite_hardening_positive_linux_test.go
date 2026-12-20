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
	"context"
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
	"golang.org/x/sys/unix"

	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// TestE2EPreallocateLifecycle verifies thick-provisioned preallocate=true end-to-end
// on a real Linux filesystem: CreateVolume allocates full backing blocks via
// fallocate (unlike sparse volumes), online ControllerExpandVolume + NodeExpandVolume
// also preallocates the newly grown region while preserving data, and teardown
// leaves zero leaks.
func TestE2EPreallocateLifecycle(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	ctx := c.ctx

	sparseVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-sparse-ref", rwCap, map[string]string{
		ParamPool: testPoolE2E,
	})
	preallocVol := mustCreateGRPCVol(t, ctx, c.ctrl, "pvc-prealloc-e2e", rwCap, map[string]string{
		ParamPool:        testPoolE2E,
		ParamPreallocate: strTrue,
	})
	if preallocVol.GetVolumeContext()[ParamPreallocate] != strTrue {
		t.Fatalf("expected volumeContext[%s]=true, got %+v", ParamPreallocate, preallocVol.GetVolumeContext())
	}

	sparseAlloc := allocatedBytesOf(t, imagePath(c.pool, "pvc-sparse-ref"))
	preallocAlloc := allocatedBytesOf(t, imagePath(c.pool, "pvc-prealloc-e2e"))
	if sparseAlloc >= MinVolumeSize/2 {
		t.Fatalf("expected sparse ref < 512MiB allocated, got %d", sparseAlloc)
	}
	if preallocAlloc < MinVolumeSize {
		t.Fatalf("expected preallocate=true to allocate >= %d bytes on create, got %d", MinVolumeSize, preallocAlloc)
	}

	tp := c.target("prealloc-mnt")
	if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         preallocVol.GetVolumeId(),
		TargetPath:       tp,
		VolumeCapability: rwCap,
		VolumeContext:    preallocVol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume prealloc: %v", err)
	}
	const sentinel = "prealloc-data-survives-expand\n"
	if err := os.WriteFile(filepath.Join(tp, "data.txt"), []byte(sentinel), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	const grown = 2 << 30
	expResp, err := c.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      preallocVol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: grown},
	})
	if err != nil || expResp.GetCapacityBytes() != grown {
		t.Fatalf("ControllerExpandVolume prealloc = %+v, %v", expResp, err)
	}
	if grownAlloc := allocatedBytesOf(t, imagePath(c.pool, "pvc-prealloc-e2e")); grownAlloc < grown {
		t.Fatalf("expected preallocated expand to allocate >= %d bytes, got %d", grown, grownAlloc)
	}
	if _, err := c.nodeA.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{
		VolumeId:      preallocVol.GetVolumeId(),
		VolumePath:    tp,
		CapacityRange: &csi.CapacityRange{RequiredBytes: grown},
	}); err != nil {
		t.Fatalf("NodeExpandVolume prealloc: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(tp, "data.txt")); err != nil || string(got) != sentinel {
		t.Fatalf("data after prealloc expand = %q, %v", got, err)
	}

	if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: preallocVol.GetVolumeId(), TargetPath: tp,
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{preallocVol.GetVolumeId(), sparseVol.GetVolumeId()} {
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}

func allocatedBytesOf(t *testing.T, path string) int64 {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st.Blocks * 512
}

// TestE2ETrashRetentionRestoreAndGCLifecycle drives real compiled controller &
// node subprocesses with --trash-retention enabled:
//  1. Create, publish, write sentinel data, unpublish, and DeleteVolume -> moved into .trash/
//  2. Verify `loop-csi inspect --json` and table output expose the trash entry
//  3. Restore via `loop-csi inspect --restore-trash <pool>/<entry>`, remount, and verify data intact
//  4. Soft-delete two volumes, age one past retention, verify GC purges only the expired entry
//  5. Purge remaining entry and assert zero leaks
func TestE2ETrashRetentionRestoreAndGCLifecycle(t *testing.T) {
	bin := buildLoopCSIBinary(t)
	poolDir := newE2EPoolDir(t, "trash-e2e")
	sockDir := t.TempDir()
	stateA := filepath.Join(t.TempDir(), "state-a")
	ctrlSock := filepath.Join(sockDir, "ctrl.sock")
	nodeSock := filepath.Join(sockDir, "node.sock")
	poolFlag := testPoolE2E + "=" + poolDir
	const subDriver = "trash.e2e.loop.csi.scclabs.dev"

	ctrlProc := startE2ESubprocess(t, bin, "controller", ctrlSock,
		"--driver-name="+subDriver, "--mode=controller", "--endpoint=unix://"+ctrlSock,
		"--pool="+poolFlag, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s",
		"--trash-retention=24h", "--orphan-cleanup-interval=0",
	)
	_ = startE2ESubprocess(t, bin, "node-a", nodeSock,
		"--driver-name="+subDriver, "--mode=node", "--node-id="+testNodeA,
		"--endpoint=unix://"+nodeSock, "--state-dir="+stateA,
		"--pool="+poolFlag, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s",
	)

	ctrlConn := dialUnixCSI(t, ctrlSock)
	nodeConn := dialUnixCSI(t, nodeSock)
	waitForCSIReady(t, csi.NewIdentityClient(ctrlConn), 15*time.Second)
	waitForCSIReady(t, csi.NewIdentityClient(nodeConn), 15*time.Second)

	ctrl := csi.NewControllerClient(ctrlConn)
	nodeA := csi.NewNodeClient(nodeConn)
	ctx := context.Background()
	targetRoot := t.TempDir()

	vol := mustCreateGRPCVol(t, ctx, ctrl, "pvc-trash-restore", rwCap, map[string]string{ParamPool: testPoolE2E})
	tp1 := filepath.Join(targetRoot, "t1")
	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp1, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish before delete: %v", err)
	}
	const payload = "recovered-from-trash-bin-ok\n"
	if err := os.WriteFile(filepath.Join(tp1, "keep.txt"), []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	if _, err := nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp1,
	}); err != nil {
		t.Fatal(err)
	}

	// Soft-delete into .trash/
	if _, err := ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatalf("soft DeleteVolume: %v (ctrl log:\n%s)", err, ctrlProc.readLog())
	}
	if _, err := os.Lstat(volumeDir(Pool{Name: testPoolE2E, Path: poolDir}, "pvc-trash-restore")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected volume dir moved out of volumes/, got err=%v", err)
	}

	// Verify CLI inspect --json & table report the trash entry, then restore & remount.
	verifyTrashInspectRestoreAndRemount(t, bin, poolFlag, ctrl, nodeA, vol, targetRoot, payload)

	// Soft-delete two volumes, age only the first past retention, and verify selective GC purge.
	verifyTrashSelectiveGCPurge(t, ctx, ctrl, vol, Pool{Name: testPoolE2E, Path: poolDir})

	assertZeroLeaks(t, []string{poolDir}, []string{stateA}, []string{targetRoot}, "")
}

func verifyTrashInspectRestoreAndRemount(
	t *testing.T,
	bin, poolFlag string,
	_ csi.ControllerClient,
	nodeA csi.NodeClient,
	vol *csi.Volume,
	targetRoot, payload string,
) {
	t.Helper()
	inspectJSON, err := exec.Command(bin, "inspect", "--allow-unshared-pools", "--json", "--pool", poolFlag).CombinedOutput()
	if err != nil {
		t.Fatalf("inspect --json: %v\n%s", err, inspectJSON)
	}
	var reports []PoolReport
	if err := json.Unmarshal(inspectJSON, &reports); err != nil || len(reports) != 1 || len(reports[0].Trash) != 1 {
		t.Fatalf("inspect --json expected 1 trash entry, got %+v (err=%v)", reports, err)
	}
	entryName := reports[0].Trash[0].EntryName
	if reports[0].Trash[0].VolumeName != "pvc-trash-restore" {
		t.Fatalf("unexpected trash entry: %+v", reports[0].Trash[0])
	}
	inspectTbl, err := exec.Command(bin, "inspect", "--allow-unshared-pools", "--pool", poolFlag).CombinedOutput()
	if err != nil || !strings.Contains(string(inspectTbl), "TRASH") {
		t.Fatalf("inspect table missing TRASH column: err=%v\n%s", err, inspectTbl)
	}

	restoreOut, err := exec.Command(bin, "inspect", "--allow-unshared-pools", "--pool", poolFlag,
		"--restore-trash", testPoolE2E+"/"+entryName).CombinedOutput()
	if err != nil {
		t.Fatalf("inspect --restore-trash: %v\n%s", err, restoreOut)
	}
	ctx := context.Background()
	tp2 := filepath.Join(targetRoot, "t2")
	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp2, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("re-publish restored volume: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(tp2, "keep.txt")); err != nil || string(got) != payload {
		t.Fatalf("restored data = %q, %v", got, err)
	}
	if _, err := nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp2,
	}); err != nil {
		t.Fatal(err)
	}
}

func verifyTrashSelectiveGCPurge(t *testing.T, ctx context.Context, ctrl csi.ControllerClient, vol *csi.Volume, pool Pool) {
	t.Helper()
	volKeep := mustCreateGRPCVol(t, ctx, ctrl, "pvc-trash-fresh", rwCap, map[string]string{ParamPool: testPoolE2E})
	for _, id := range []string{vol.GetVolumeId(), volKeep.GetVolumeId()} {
		if _, err := ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := ListPoolTrash(pool)
	if err != nil || len(entries) != 2 {
		t.Fatalf("ListPoolTrash = %+v, %v; want 2", entries, err)
	}
	oldTS := time.Now().Add(-48 * time.Hour)
	var expiredPath, freshPath string
	for _, e := range entries {
		p := filepath.Join(trashDir(pool.Path), e.EntryName)
		if e.VolumeName == "pvc-trash-restore" {
			_, rest, _ := strings.Cut(e.EntryName, "-")
			aged := filepath.Join(trashDir(pool.Path), fmt.Sprintf("%d-%s", oldTS.Unix(), rest))
			if err := os.Rename(p, aged); err != nil {
				t.Fatal(err)
			}
			expiredPath = aged
		} else {
			freshPath = p
		}
	}
	if removed, err := CleanPoolTrash(pool, 24*time.Hour, time.Now()); err != nil || removed != 1 {
		t.Fatalf("CleanPoolTrash = (%d, %v), want (1, nil)", removed, err)
	}
	if _, err := os.Lstat(expiredPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired trash entry still exists: %v", err)
	}
	if _, err := os.Lstat(freshPath); err != nil {
		t.Fatalf("fresh trash entry was wrongly purged: %v", err)
	}
	// Advance clock past retention for the remaining fresh entry so pool ends spotless.
	if removed, err := CleanPoolTrash(pool, 24*time.Hour, time.Now().Add(48*time.Hour)); err != nil || removed != 1 {
		t.Fatalf("CleanPoolTrash final = (%d, %v), want (1, nil)", removed, err)
	}
}

// TestE2EPoolMounterSubprocessAndColdStartWait exercises the real compiled
// `loop-csi pool-mounter` subprocess alongside `loop-csi --mode=node --pool-wait-timeout`:
//   - starts node FIRST before the pool anchor is mounted (verifying --pool-wait-timeout waits cleanly)
//   - starts `loop-csi pool-mounter`, checks HTTP /healthz and /readyz return 200
//   - verifies MS_SHARED -> MS_SLAVE bind propagation unblocks node readiness & CSI publish
//   - SIGTERM + SIGKILL of pool-mounter preserves workload mount zero-interruption
//   - external unmount of the host anchor is self-healed by pool-mounter's watch loop
func TestE2EPoolMounterSubprocessAndColdStartWait(t *testing.T) {
	bin := buildLoopCSIBinary(t)
	base := newE2EPoolDir(t, "pm-subproc")
	pvcSrc := filepath.Join(base, "pvc-src")
	hostRoot := filepath.Join(base, "host-pools")
	nodeSlave := filepath.Join(base, "node-pools")
	for _, d := range []string{pvcSrc, hostRoot, nodeSlave} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// Set up shared/slave propagation simulating Bidirectional hostPath + HostToContainer node mount.
	if err := unix.Mount(hostRoot, hostRoot, "", unix.MS_BIND, ""); err != nil {
		t.Skipf("mount(2) unavailable: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(hostRoot, unix.MNT_DETACH) })
	if err := unix.Mount("", hostRoot, "", unix.MS_SHARED, ""); err != nil {
		t.Fatalf("MS_SHARED hostRoot: %v", err)
	}
	if err := unix.Mount(hostRoot, nodeSlave, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind nodeSlave: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(nodeSlave, unix.MNT_DETACH) })
	if err := unix.Mount("", nodeSlave, "", unix.MS_SLAVE, ""); err != nil {
		t.Fatalf("MS_SLAVE nodeSlave: %v", err)
	}

	anchorTarget := filepath.Join(hostRoot, testPoolE2E)
	nodePoolPath := filepath.Join(nodeSlave, testPoolE2E)
	t.Cleanup(func() { _ = unix.Unmount(anchorTarget, unix.MNT_DETACH) })

	sockDir := t.TempDir()
	stateA := filepath.Join(t.TempDir(), "state-a")
	ctrlSock := filepath.Join(sockDir, "ctrl.sock")
	nodeSock := filepath.Join(sockDir, "node.sock")
	const subDriver = "pm.e2e.loop.csi.scclabs.dev"

	// Controller mounts pvcSrc directly; node reads via propagated nodePoolPath
	// and waits up to 15s for pool-mounter to bind-mount it.
	_ = startE2ESubprocess(t, bin, "controller", ctrlSock,
		"--driver-name="+subDriver, "--mode=controller", "--endpoint=unix://"+ctrlSock,
		"--pool="+testPoolE2E+"="+pvcSrc, "--allow-unshared-pools",
		"--lease-interval=300ms", "--lease-ttl=2s",
	)
	nodeProc := startE2ESubprocess(t, bin, "node-a", nodeSock,
		"--driver-name="+subDriver, "--mode=node", "--node-id="+testNodeA,
		"--endpoint=unix://"+nodeSock, "--state-dir="+stateA,
		"--pool="+testPoolE2E+"="+nodePoolPath,
		"--pool=broken="+filepath.Join(base, "nonexistent-broken-pool"),
		"--wait-pool="+testPoolE2E, "--allow-unshared-pools",
		"--pool-wait-timeout=15s", "--lease-interval=300ms", "--lease-ttl=2s",
	)

	// Delay pool-mounter slightly so node genuinely exercises --pool-wait-timeout.
	time.Sleep(400 * time.Millisecond)

	pmHealthAddr := pickFreeTCPAddr(t)
	pmProc := startE2ESubprocess(t, bin, "pool-mounter", "",
		"pool-mounter",
		"--pool="+testPoolE2E,
		"--source="+pvcSrc,
		"--target="+anchorTarget,
		"--allow-unshared-pools",
		"--check-interval=100ms",
		"--health-addr="+pmHealthAddr,
	)
	waitForHTTP200(t, "http://"+pmHealthAddr+"/healthz", 10*time.Second)
	waitForHTTP200(t, "http://"+pmHealthAddr+"/readyz", 10*time.Second)

	ctrlConn := dialUnixCSI(t, ctrlSock)
	nodeConn := dialUnixCSI(t, nodeSock)
	waitForCSIReady(t, csi.NewIdentityClient(ctrlConn), 15*time.Second)
	waitForCSIReady(t, csi.NewIdentityClient(nodeConn), 15*time.Second)

	ctrl := csi.NewControllerClient(ctrlConn)
	nodeA := csi.NewNodeClient(nodeConn)
	ctx := context.Background()
	targetRoot := t.TempDir()

	// Verify node reported pool topology because --pool-wait-timeout waited for pool-mounter.
	ninfo, err := nodeA.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil || ninfo.GetAccessibleTopology().GetSegments()[TopologyKey(subDriver, testPoolE2E)] != strTrue {
		t.Fatalf("NodeGetInfo missing pool topology after --pool-wait-timeout: %+v, %v", ninfo, err)
	}

	vol := mustCreateGRPCVol(t, ctx, ctrl, "pvc-pm-flow", rwCap, map[string]string{ParamPool: testPoolE2E})
	tp := filepath.Join(targetRoot, "pm-mnt")
	if _, err := nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp, VolumeCapability: rwCap, VolumeContext: vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("publish over pool-mounter anchor: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tp, "before.txt"), []byte("anchor-ok"), 0o644); err != nil {
		t.Fatal(err)
	}

	// SIGTERM and SIGKILL pool-mounter: anchor mount and active workload stay completely intact.
	pmProc.stopGraceful()
	if err := os.WriteFile(filepath.Join(tp, "after-term.txt"), []byte("still-writable"), 0o644); err != nil {
		t.Fatalf("workload disrupted after pool-mounter SIGTERM: %v", err)
	}
	pmProc.start()
	waitForHTTP200(t, "http://"+pmHealthAddr+"/readyz", 10*time.Second)
	pmProc.killHard()
	if err := os.WriteFile(filepath.Join(tp, "after-kill.txt"), []byte("still-writable-2"), 0o644); err != nil {
		t.Fatalf("workload disrupted after pool-mounter SIGKILL: %v", err)
	}

	// Restart node-a with --pool-wait-timeout=15s and an unusable pool included
	// in wait scope (no --wait-pool filter): active volume recovery must run
	// immediately and skip the cold-start wait so neither CSI serving nor lease
	// renewal (2s TTL) is stalled into self-fencing.
	nodeProc.stopGraceful()
	restartAt := time.Now()
	nodeRestarted := startE2ESubprocess(t, bin, "node-a-restarted", nodeSock,
		"--driver-name="+subDriver, "--mode=node", "--node-id="+testNodeA,
		"--endpoint=unix://"+nodeSock, "--state-dir="+stateA,
		"--pool="+testPoolE2E+"="+nodePoolPath,
		"--pool=broken="+filepath.Join(base, "nonexistent-broken-pool"),
		"--allow-unshared-pools",
		"--pool-wait-timeout=15s", "--lease-interval=300ms", "--lease-ttl=2s",
	)
	nodeConn2 := dialUnixCSI(t, nodeSock)
	waitForCSIReady(t, csi.NewIdentityClient(nodeConn2), 5*time.Second)
	if elapsed := time.Since(restartAt); elapsed > 5*time.Second {
		t.Fatalf("node restart stalled in pool-wait-timeout despite active volume (%s)", elapsed)
	}
	nodeA = csi.NewNodeClient(nodeConn2)
	if err := os.WriteFile(filepath.Join(tp, "after-node-restart.txt"), []byte("still-writable-after-restart"), 0o644); err != nil {
		t.Fatalf("workload disrupted or self-fenced after node restart: %v (log:\n%s)", err, nodeRestarted.readLog())
	}

	// Restart pool-mounter, unpublish workload, detach anchor externally, and prove watch loop heals it.
	pmProc.start()
	waitForHTTP200(t, "http://"+pmHealthAddr+"/readyz", 10*time.Second)
	if _, err := nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId: vol.GetVolumeId(), TargetPath: tp,
	}); err != nil {
		t.Fatal(err)
	}
	if err := unix.Unmount(anchorTarget, unix.MNT_DETACH); err != nil {
		t.Fatalf("simulate external anchor unmount: %v", err)
	}
	healed := false
	ops := linuxPoolMounterOps{}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if m, mErr := ops.IsMounted(anchorTarget); mErr == nil && m {
			healed = true
			break
		}
	}
	if !healed {
		t.Fatalf("pool-mounter did not self-heal externally unmounted anchor (log:\n%s)", pmProc.readLog())
	}

	if _, err := ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
		t.Fatal(err)
	}
	pmProc.stopGraceful()
	assertZeroLeaks(t, []string{pvcSrc}, []string{stateA}, []string{targetRoot}, "")
}

// TestE2EWriteCoalesceAndNewParamsContract exercises the full CSI contract for
// all new StorageClass parameters (writeCoalesce=auto|sync|off, preallocate,
// allowUnfrozenLiveCopy, ioBackend=loop|auto) through CreateVolume,
// ValidateVolumeCapabilities, publish, stats, unpublish, and delete.
func TestE2EWriteCoalesceAndNewParamsContract(t *testing.T) {
	c := startE2EGRPCCluster(t, e2eGRPCConfig{
		driverName:    e2eCustomDriver,
		allowUnshared: true,
	})
	ctx := c.ctx

	cases := []struct {
		name    string
		params  map[string]string
		wantCtx string
	}{
		{
			name: "pvc-wc-sync",
			params: map[string]string{
				ParamPool:                  testPoolE2E,
				ParamIOBackend:             string(IOBackendLoop),
				ParamWriteCoalesce:         string(nbddev.CoalesceSync),
				ParamAllowUnfrozenLiveCopy: strTrue,
			},
			wantCtx: string(nbddev.CoalesceSync),
		},
		{
			name: "pvc-wc-off",
			params: map[string]string{
				ParamPool:          testPoolE2E,
				ParamIOBackend:     string(IOBackendAuto),
				ParamWriteCoalesce: string(nbddev.CoalesceOff),
			},
			wantCtx: string(nbddev.CoalesceOff),
		},
		{
			name: "pvc-wc-auto",
			params: map[string]string{
				ParamPool:          testPoolE2E,
				ParamWriteCoalesce: string(nbddev.CoalesceAuto),
				ParamPreallocate:   testBoolFalse,
			},
			// Default writeCoalesce=auto is omitted from volumeContext for backward compatibility.
			wantCtx: "",
		},
	}

	for _, tc := range cases {
		vol := mustCreateGRPCVol(t, ctx, c.ctrl, tc.name, rwCap, tc.params)
		vctx := vol.GetVolumeContext()
		if vctx[ParamWriteCoalesce] != tc.wantCtx {
			t.Fatalf("%s volumeContext[%s] = %q, want %q", tc.name, ParamWriteCoalesce, vctx[ParamWriteCoalesce], tc.wantCtx)
		}
		if val, err := c.ctrl.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
			VolumeId:           vol.GetVolumeId(),
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			VolumeContext:      vctx,
		}); err != nil || val.GetConfirmed() == nil {
			t.Fatalf("%s ValidateVolumeCapabilities = %+v, %v", tc.name, val, err)
		}
		tp := c.target(tc.name)
		if _, err := c.nodeA.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), TargetPath: tp, VolumeCapability: rwCap, VolumeContext: vctx,
		}); err != nil {
			t.Fatalf("%s publish: %v", tc.name, err)
		}
		if err := os.WriteFile(filepath.Join(tp, "ok.txt"), []byte(tc.name), 0o644); err != nil {
			t.Fatal(err)
		}
		if st, err := c.nodeA.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
			VolumeId: vol.GetVolumeId(), VolumePath: tp,
		}); err != nil || st.GetVolumeCondition().GetAbnormal() {
			t.Fatalf("%s stats = %+v, %v", tc.name, st, err)
		}
		if _, err := c.nodeA.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), TargetPath: tp,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: vol.GetVolumeId()}); err != nil {
			t.Fatal(err)
		}
	}
	assertZeroLeaks(t, []string{c.pool.Path}, c.stateDirs, []string{c.targetRoot}, "")
}
