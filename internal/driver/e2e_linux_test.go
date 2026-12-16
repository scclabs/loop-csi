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
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr/testr"
	"google.golang.org/grpc/codes"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

const (
	testPoolE2E  = "e2e"
	e2eAppMeta   = `{"app":"example","version":"v1"}`
	e2eHelloBody = "from node-a\n"
)

// TestE2ERealKernel drives the controller and two node servers against real
// loop devices, ext4 and e2fsprogs. It needs root, /dev/loop-control and a
// pool directory on a filesystem with O_DIRECT and hole punching (ext4 or
// XFS; not overlayfs or tmpfs). Run it in a privileged container:
//
//	LOOP_CSI_E2E_POOL=/pool go test -run E2E ./internal/driver
//
// See hack/loop-csi-e2e.sh.
func TestE2ERealKernel(t *testing.T) {
	poolDir := os.Getenv("LOOP_CSI_E2E_POOL")
	if poolDir == "" {
		t.Skip("LOOP_CSI_E2E_POOL is not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	ctx := context.Background()
	poolDir = filepath.Join(poolDir, strings.ReplaceAll(t.Name(), "/", "_")+time.Now().Format("150405.000"))
	if err := os.MkdirAll(poolDir, 0o755); err != nil {
		t.Fatal(err)
	}
	pools, _ := NewPools([]Pool{{Name: testPoolE2E, Path: poolDir}})
	log := testr.New(t)
	ctrl := &ControllerServer{Pools: pools, Log: log, AllowUnsharedPools: true}
	newNode := func(name string) *NodeServer {
		n := &NodeServer{NodeID: name, Pools: pools, StateDir: filepath.Join(t.TempDir(), name), Host: LinuxHost{}, LeaseInterval: time.Second, Log: log.WithName(name), AllowUnsharedPools: true}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Close)
		return n
	}
	a, b := newNode("node-a"), newNode("node-b")

	vol, img, ta := e2eCreateAndMount(ctx, t, ctrl, a, pools[testPoolE2E])
	big := e2ePopulateVolume(t, ta)

	// Guard 1: the OFD lock held by the loop device.
	tb := filepath.Join(t.TempDir(), "b")
	wantCode(t, publish(b, vol, tb, false), codes.FailedPrecondition, "second writer")
	wantCode(t, publish(b, vol, tb, true), codes.FailedPrecondition, "raw reader while mounted")

	// Guard 3: MMP stops a mount that bypasses the lock and the lease.
	e2eTestMMPGuard(t, img)

	// Online expansion.
	e2eTestExpand(ctx, t, ctrl, a, vol.GetVolumeId(), ta)

	// Online snapshot under a freeze, restore, and read the raw image from userspace.
	restoredID, snapID := e2eTestSnapshotRestoreAndRawRead(ctx, t, ctrl, b, pools[testPoolE2E], vol.GetVolumeId(), ta)

	// Trim on unpublish and takeover on node-b.
	e2eTestTrimAndTakeover(t, a, b, vol, img, ta, tb, big)

	for _, id := range []string{vol.GetVolumeId(), restoredID} {
		if _, err := ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID}); err != nil {
		t.Fatal(err)
	}
}

func e2eCreateAndMount(ctx context.Context, t *testing.T, ctrl *ControllerServer, node *NodeServer, pool Pool) (*csi.Volume, string, string) {
	t.Helper()
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name: "pvc-e2e", VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30}, Parameters: map[string]string{ParamPool: testPoolE2E},
	})
	if err != nil {
		t.Fatal(err)
	}
	vol := resp.GetVolume()
	img := imagePath(pool, "pvc-e2e")
	sb, err := readSuperblock(img)
	if err != nil || !sb.MMP || sb.Size() != 1<<30 {
		t.Fatalf("created image superblock = %+v, %v", sb, err)
	}
	var st syscall.Stat_t
	_ = syscall.Stat(img, &st)
	t.Logf("fresh 1GiB image allocates %d KiB", st.Blocks/2)

	ta := filepath.Join(t.TempDir(), "a")
	if err := publish(node, vol, ta, false); err != nil {
		t.Fatal(err)
	}
	loops, err := loopdev.FindByBackingFile(img)
	if err != nil || len(loops) != 1 {
		t.Fatalf("loops for image = %+v, %v", loops, err)
	}
	if !loops[0].DirectIO {
		t.Fatalf("loop device %s is buffered", loops[0].Path)
	}
	return vol, img, ta
}

func e2ePopulateVolume(t *testing.T, ta string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(ta, "hello"), []byte(e2eHelloBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ta, "upper", "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ta, "upper", "app", "run.sh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mknod(filepath.Join(ta, "upper", "app", "wh"), syscall.S_IFCHR, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ta, "upper", "replaced"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Setxattr(filepath.Join(ta, "upper", "replaced"), "trusted.overlay.opaque", []byte("y"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ta, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ta, "app", "metadata.json"), []byte(e2eAppMeta), 0o600); err != nil {
		t.Fatal(err)
	}
	big := filepath.Join(ta, "big")
	if err := os.WriteFile(big, make1(64<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	return big
}

func e2eTestMMPGuard(t *testing.T, img string) {
	t.Helper()
	t.Run("MMP", func(t *testing.T) {
		f, err := loopdev.OpenBacking(img, false, false)
		if err != nil {
			t.Fatal(err)
		}
		dev, h, err := loopdev.AttachFile(f, loopdev.Options{DirectIO: loopdev.DirectIOOff})
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = h.Close() }()
		dir := t.TempDir()
		start := time.Now()
		// MMP is only checked for read-write mounts.
		err = LinuxHost{}.MountFS(dev.Path, dir, string(FSTypeExt4), nil)
		if err == nil {
			_ = syscall.Unmount(dir, 0)
			t.Fatal("a second mount of a live MMP image succeeded")
		}
		t.Logf("second mount refused after %s: %v", time.Since(start).Round(time.Second), err)
	})
}

func e2eTestExpand(ctx context.Context, t *testing.T, ctrl *ControllerServer, node *NodeServer, volID, target string) {
	t.Helper()
	if _, err := ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: volID, CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30}}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: volID, VolumePath: target}); err != nil {
		t.Fatal(err)
	}
	stats, err := node.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: volID, VolumePath: target})
	if err != nil {
		t.Fatal(err)
	}
	if total := stats.GetUsage()[0].GetTotal(); total < 1900<<20 {
		t.Fatalf("filesystem is %d bytes after expanding to 2GiB", total)
	}
}

func e2eTestSnapshotRestoreAndRawRead(ctx context.Context, t *testing.T, ctrl *ControllerServer, node *NodeServer, pool Pool, volID, ta string) (string, string) {
	t.Helper()
	// 1. Automatic host-side freeze coordinated between ControllerServer and NodeServer.
	snap, err := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snapshot-e2e", SourceVolumeId: volID, Parameters: map[string]string{"allowLiveCopy": strTrue}})
	if err != nil {
		t.Fatal(err)
	}
	snapImg := snapshotImagePath(pool, SnapshotID{Pool: testPoolE2E, Kind: SnapshotFile, Name: "snapshot-e2e"})
	if ssb, err := readSuperblock(snapImg); err != nil || ssb.NeedsRecovery {
		t.Fatalf("frozen snapshot superblock = %+v, %v (a frozen ext4 has a clean journal)", ssb, err)
	}

	// 2. Another agent already holds FIFREEZE: it may thaw at any moment, so
	// the snapshot is refused (Aborted, retried by the snapshotter) rather
	// than copied under a freeze the driver does not own.
	if err := loopdev.Freeze(ta); err != nil {
		t.Fatal(err)
	}
	_, pfErr := ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snapshot-e2e-prefrozen", SourceVolumeId: volID, Parameters: map[string]string{"allowLiveCopy": strTrue}})
	if thawErr := loopdev.Thaw(ta); thawErr != nil {
		t.Fatal(thawErr)
	}
	wantCode(t, pfErr, codes.Aborted, "live snapshot of a volume frozen by another agent")

	// Restore and read it raw (readOnlyMode=raw) as well as mounted read-only.
	rresp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "pvc-restored",
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters:         map[string]string{ParamPool: testPoolE2E, ParamReadOnlyMode: string(ReadOnlyRaw)},
		CapacityRange:      &csi.CapacityRange{RequiredBytes: 2 << 30},
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snap.GetSnapshot().GetSnapshotId()}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	restored := rresp.GetVolume()
	traw := filepath.Join(t.TempDir(), "raw")
	if err := publish(node, restored, traw, true); err != nil {
		t.Fatal(err)
	}
	rawDiskPath := filepath.Join(traw, ImageName)
	out, err := exec.Command("debugfs", "-R", "cat /hello", rawDiskPath).Output()
	if err != nil || string(out) != e2eHelloBody {
		t.Fatalf("debugfs cat /hello from the raw restored image = %q, %v", out, err)
	}
	metaOut, err := exec.Command("debugfs", "-R", "cat /app/metadata.json", rawDiskPath).Output()
	if err != nil || string(metaOut) != e2eAppMeta {
		t.Fatalf("debugfs cat /app/metadata.json = %q, %v", metaOut, err)
	}
	if err := os.WriteFile(filepath.Join(traw, "x"), nil, 0o644); err == nil {
		t.Fatal("raw publish is writable")
	}
	if err := unpublish(node, restored, traw); err != nil {
		t.Fatal(err)
	}
	return restored.GetVolumeId(), snap.GetSnapshot().GetSnapshotId()
}

func e2eTestTrimAndTakeover(t *testing.T, a, b *NodeServer, vol *csi.Volume, img, ta, tb, big string) {
	t.Helper()
	// Trim on unpublish gives freed blocks back to the pool.
	if err := os.Remove(big); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	var st syscall.Stat_t
	_ = syscall.Stat(img, &st)
	before := st.Blocks / 2
	if err := unpublish(a, vol, ta); err != nil {
		t.Fatal(err)
	}
	_ = syscall.Stat(img, &st)
	t.Logf("image allocation %d KiB before trim, %d KiB after", before, st.Blocks/2)
	if st.Blocks/2 > before-32<<10 {
		t.Errorf("trim on unpublish did not release the deleted 64MiB (%d -> %d KiB)", before, st.Blocks/2)
	}
	if loops, _ := loopdev.FindByBackingFile(img); len(loops) != 0 {
		t.Fatalf("loop devices left after unpublish: %+v", loops)
	}
	if held, _, _ := probeLock(img); held {
		t.Fatal("lock left after unpublish")
	}

	// The other node can take over, and sees the data.
	if err := publish(b, vol, tb, false); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(tb, "hello")); err != nil || string(got) != e2eHelloBody {
		t.Fatalf("node-b read %q, %v", got, err)
	}
	if err := unpublish(b, vol, tb); err != nil {
		t.Fatal(err)
	}
}

func make1(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + 1)
	}
	return b
}

const (
	e2eNodeB        = "node-b"
	e2eSecretKey    = "passphrase"
	e2eSecretMarker = "LUKS2-PLAINTEXT-FORBIDDEN-MARKER-42"
	e2eBadMountFlag = "errors=panic"
)

type e2eCluster struct {
	t     *testing.T
	ctx   context.Context
	pool  Pool
	pools Pools
	ctrl  *ControllerServer
	nodeA *NodeServer
	nodeB *NodeServer
}

func setupE2ECluster(t *testing.T, leaseInterval time.Duration) *e2eCluster {
	t.Helper()
	poolRoot := os.Getenv("LOOP_CSI_E2E_POOL")
	if poolRoot == "" {
		t.Skip("LOOP_CSI_E2E_POOL is not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	ctx := context.Background()
	poolDir := filepath.Join(poolRoot, strings.ReplaceAll(t.Name(), "/", "_")+"_"+time.Now().Format("150405.000"))
	if err := os.MkdirAll(poolDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(poolDir) })

	pools, err := NewPools([]Pool{{Name: testPoolE2E, Path: poolDir}})
	if err != nil {
		t.Fatal(err)
	}
	log := testr.New(t)
	ctrl := &ControllerServer{Pools: pools, Log: log, AllowUnsharedPools: true}
	if leaseInterval <= 0 {
		leaseInterval = time.Second
	}
	newNode := func(name string) *NodeServer {
		n := &NodeServer{
			NodeID:             name,
			Pools:              pools,
			StateDir:           filepath.Join(t.TempDir(), name),
			Host:               LinuxHost{},
			LeaseInterval:      leaseInterval,
			FreezePollInterval: 25 * time.Millisecond,
			Log:                log.WithName(name),
			AllowUnsharedPools: true,
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Close)
		return n
	}
	return &e2eCluster{
		t:     t,
		ctx:   ctx,
		pool:  pools[testPoolE2E],
		pools: pools,
		ctrl:  ctrl,
		nodeA: newNode(testNodeA),
		nodeB: newNode(e2eNodeB),
	}
}

func e2eMountCap(fsType string, flags []string, ro bool) *csi.VolumeCapability {
	mode := csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
	if ro {
		mode = csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{
			Mount: &csi.VolumeCapability_MountVolume{FsType: fsType, MountFlags: flags},
		},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func e2eBlockCap(ro bool) *csi.VolumeCapability {
	mode := csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
	if ro {
		mode = csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func (c *e2eCluster) createVolume(name string, size int64, vc *csi.VolumeCapability, params map[string]string, src *csi.VolumeContentSource) *csi.Volume {
	c.t.Helper()
	p := map[string]string{ParamPool: testPoolE2E}
	maps.Copy(p, params)
	resp, err := c.ctrl.CreateVolume(c.ctx, &csi.CreateVolumeRequest{
		Name:                name,
		VolumeCapabilities:  []*csi.VolumeCapability{vc},
		CapacityRange:       &csi.CapacityRange{RequiredBytes: size},
		Parameters:          p,
		VolumeContentSource: src,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return resp.GetVolume()
}

func (c *e2eCluster) publish(n *NodeServer, vol *csi.Volume, target string, ro bool, vc *csi.VolumeCapability, secrets map[string]string) error {
	_, err := n.NodePublishVolume(c.ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: vc,
		Readonly:         ro,
		VolumeContext:    vol.GetVolumeContext(),
		Secrets:          secrets,
	})
	return err
}

func e2eProcMountEntry(t *testing.T, target string) (fsType string, opts []string, found bool) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(target)
	if err != nil {
		resolved = filepath.Clean(target)
	}
	b, err := os.ReadFile("/proc/mounts")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && fields[1] == resolved {
			return fields[2], strings.Split(fields[3], ","), true
		}
	}
	return "", nil, false
}

func (c *e2eCluster) deleteVolumes(ids ...string) {
	c.t.Helper()
	for _, id := range ids {
		if _, err := c.ctrl.DeleteVolume(c.ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			c.t.Fatal(err)
		}
	}
}

func TestE2EMountOptionsAndBytesPerInode(t *testing.T) {
	c := setupE2ECluster(t, 0)

	// Invalid mountOptions rejected by both controller and node.
	for _, badFlags := range [][]string{{e2eBadMountFlag}, {"bad,comma"}} {
		_, err := c.ctrl.CreateVolume(c.ctx, &csi.CreateVolumeRequest{
			Name:               "pvc-bad-mountopts",
			VolumeCapabilities: []*csi.VolumeCapability{e2eMountCap(string(FSTypeExt4), badFlags, false)},
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			Parameters:         map[string]string{ParamPool: testPoolE2E},
		})
		wantCode(t, err, codes.InvalidArgument, "invalid mount flags "+strings.Join(badFlags, ","))
	}

	vol := c.createVolume("pvc-mountopts", MinVolumeSize, rwCap, nil, nil)
	badTarget := filepath.Join(t.TempDir(), "bad")
	wantCode(t, c.publish(c.nodeA, vol, badTarget, false, e2eMountCap(string(FSTypeExt4), []string{e2eBadMountFlag}, false), nil),
		codes.InvalidArgument, "node invalid mount flags")

	// Valid mountOptions applied and visible in /proc/mounts.
	ta := filepath.Join(t.TempDir(), "opts")
	optCap := e2eMountCap(string(FSTypeExt4), []string{mountOptRelatime, mountOptNosuid, mountOptNodiratime}, false)
	if err := c.publish(c.nodeA, vol, ta, false, optCap, nil); err != nil {
		t.Fatal(err)
	}
	fsType, opts, found := e2eProcMountEntry(t, ta)
	if !found || fsType != string(FSTypeExt4) {
		t.Fatalf("mount entry for %s = (%q, %v, found=%v)", ta, fsType, opts, found)
	}
	for _, want := range []string{mountOptRelatime, mountOptNosuid, mountOptNodiratime} {
		if !slices.Contains(opts, want) {
			t.Errorf("/proc/mounts options %v missing %q", opts, want)
		}
	}
	defUsage, err := c.nodeA.Host.Statfs(ta)
	if err != nil {
		t.Fatal(err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}

	// bytesPerInode=4096 yields significantly more inodes than default.
	volDense := c.createVolume("pvc-dense-inodes", MinVolumeSize, rwCap,
		map[string]string{ParamBytesPerInode: "4096"}, nil)
	td := filepath.Join(t.TempDir(), "dense")
	if err := publish(c.nodeA, volDense, td, false); err != nil {
		t.Fatal(err)
	}
	denseUsage, err := c.nodeA.Host.Statfs(td)
	if err != nil {
		t.Fatal(err)
	}
	if denseUsage.TotalInodes < defUsage.TotalInodes*3 {
		t.Fatalf("bytesPerInode=4096 total inodes = %d, default = %d (want >= 3x)", denseUsage.TotalInodes, defUsage.TotalInodes)
	}
	if err := unpublish(c.nodeA, volDense, td); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId(), volDense.GetVolumeId())
}

func xfsUUIDOf(t *testing.T, img string) string {
	t.Helper()
	out, err := exec.Command(cmdXFSAdmin, "-u", img).CombinedOutput()
	if err != nil {
		t.Fatalf("%s -u %s: %v (%s)", cmdXFSAdmin, img, err, strings.TrimSpace(string(out)))
	}
	_, uuid, ok := strings.Cut(string(out), "=")
	if !ok {
		t.Fatalf("unexpected xfs_admin -u output: %q", string(out))
	}
	return strings.TrimSpace(uuid)
}

func TestE2EXFS(t *testing.T) {
	if _, err := exec.LookPath(cmdMkfsXFS); err != nil {
		t.Skipf("%s not installed: %v", cmdMkfsXFS, err)
	}
	c := setupE2ECluster(t, 0)
	xfsCap := e2eMountCap(string(FSTypeXFS), nil, false)
	vol := c.createVolume("pvc-xfs", MinVolumeSize, xfsCap,
		map[string]string{ParamFsType: string(FSTypeXFS)}, nil)
	img := imagePath(c.pool, "pvc-xfs")
	if ft, err := detectFSType(img); err != nil || ft != FSTypeXFS {
		t.Fatalf("detectFSType = %q, %v", ft, err)
	}

	ta := filepath.Join(t.TempDir(), "xfs-rw")
	if err := c.publish(c.nodeA, vol, ta, false, xfsCap, nil); err != nil {
		t.Fatal(err)
	}
	if fsType, _, found := e2eProcMountEntry(t, ta); !found || fsType != string(FSTypeXFS) {
		t.Fatalf("mounted fsType = %q (found=%v), want xfs", fsType, found)
	}
	const payload = "xfs-e2e-data\n"
	if err := os.WriteFile(filepath.Join(ta, "xfs-file"), []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ta, "xfs-big"), make1(8<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	// Online xfs_growfs expansion.
	if _, err := c.ctrl.ControllerExpandVolume(c.ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeExpandVolume(c.ctx, &csi.NodeExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: ta,
	}); err != nil {
		t.Fatal(err)
	}
	stats, err := c.nodeA.NodeGetVolumeStats(c.ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: ta,
	})
	if err != nil || stats.GetUsage()[0].GetTotal() < 1800<<20 {
		t.Fatalf("xfs stats after expand = %+v, %v", stats, err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}

	// Clone regenerates XFS UUID; both source and clone mount concurrently RO on the same node with nouuid.
	clone := c.createVolume("pvc-xfs-clone", 2<<30, xfsCap,
		map[string]string{ParamFsType: string(FSTypeXFS)},
		&csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()},
		}})
	srcUUID := xfsUUIDOf(t, img)
	cloneUUID := xfsUUIDOf(t, imagePath(c.pool, "pvc-xfs-clone"))
	if srcUUID == "" || cloneUUID == "" || srcUUID == cloneUUID {
		t.Fatalf("XFS clone did not regenerate UUID: src=%q clone=%q", srcUUID, cloneUUID)
	}

	xfsROCap := e2eMountCap(string(FSTypeXFS), nil, true)
	tSrcRO := filepath.Join(t.TempDir(), "xfs-src-ro")
	tCloneRO := filepath.Join(t.TempDir(), "xfs-clone-ro")
	if err := c.publish(c.nodeA, vol, tSrcRO, true, xfsROCap, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.publish(c.nodeA, clone, tCloneRO, true, xfsROCap, nil); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{tSrcRO, tCloneRO} {
		fsType, opts, found := e2eProcMountEntry(t, target)
		if !found || fsType != string(FSTypeXFS) || !slices.Contains(opts, "nouuid") {
			t.Fatalf("RO xfs mount %s = (%q, %v, found=%v), want nouuid", target, fsType, opts, found)
		}
		got, err := os.ReadFile(filepath.Join(target, "xfs-file"))
		if err != nil || string(got) != payload {
			t.Fatalf("read %s/xfs-file = %q, %v", target, got, err)
		}
	}
	if err := unpublish(c.nodeA, vol, tSrcRO); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(c.nodeA, clone, tCloneRO); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId(), clone.GetVolumeId())
}

func TestE2EBlockVolume(t *testing.T) {
	c := setupE2ECluster(t, 0)
	blkRW := e2eBlockCap(false)
	blkRO := e2eBlockCap(true)

	vol := c.createVolume("pvc-block", MinVolumeSize, blkRW,
		map[string]string{ParamVolumeMode: string(VolModeBlock)}, nil)
	img := imagePath(c.pool, "pvc-block")
	if _, err := readSuperblock(img); !errors.Is(err, errUnrecognizedFS) {
		t.Fatalf("block volume should be unformatted sparse image, readSuperblock err = %v", err)
	}

	ta := filepath.Join(t.TempDir(), "blk-a")
	if err := c.publish(c.nodeA, vol, ta, false, blkRW, nil); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(ta)
	if err != nil || !isBlockDevice(st.Mode()) {
		t.Fatalf("block target %s stat = %v, %v", ta, st, err)
	}
	loops, err := loopdev.FindByBackingFile(img)
	if err != nil || len(loops) != 1 {
		t.Fatalf("loops for block image = %+v, %v", loops, err)
	}
	if ac, acErr := os.ReadFile(fmt.Sprintf("/sys/block/loop%d/loop/autoclear", loops[0].Number)); acErr == nil {
		if strings.TrimSpace(string(ac)) != "0" {
			t.Fatalf("block loop device autoclear = %q, want 0 (KeepBound)", strings.TrimSpace(string(ac)))
		}
	}

	pattern := make1(4096)
	f, err := os.OpenFile(ta, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(pattern, 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	got := make([]byte, len(pattern))
	if _, err := f.ReadAt(got, 0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	if !bytes.Equal(got, pattern) {
		t.Fatal("raw block read-back mismatch")
	}

	// Cross-node single-writer fencing.
	tb := filepath.Join(t.TempDir(), "blk-b")
	wantCode(t, c.publish(c.nodeB, vol, tb, false, blkRW, nil), codes.FailedPrecondition, "second block writer")
	wantCode(t, c.publish(c.nodeB, vol, tb, true, blkRO, nil), codes.FailedPrecondition, "block reader during writer")

	// Online SetCapacity expansion.
	if _, err := c.ctrl.ControllerExpandVolume(c.ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeExpandVolume(c.ctx, &csi.NodeExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: ta,
	}); err != nil {
		t.Fatal(err)
	}
	fSize, err := os.Open(ta)
	if err != nil {
		t.Fatal(err)
	}
	sizeEnd, seekErr := fSize.Seek(0, io.SeekEnd)
	_ = fSize.Close()
	if seekErr != nil || sizeEnd != 2<<30 {
		t.Fatalf("expanded block device size = %d, %v; want %d", sizeEnd, seekErr, int64(2<<30))
	}

	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	if remLoops, _ := loopdev.FindByBackingFile(img); len(remLoops) != 0 {
		t.Fatalf("KeepBound loop devices left after block unpublish: %+v", remLoops)
	}
	if held, _, _ := probeLock(img); held {
		t.Fatal("lock left after block unpublish")
	}

	// Node-b takeover reads back previously written raw data.
	if err := c.publish(c.nodeB, vol, tb, false, blkRW, nil); err != nil {
		t.Fatal(err)
	}
	fb, err := os.Open(tb)
	if err != nil {
		t.Fatal(err)
	}
	gotB := make([]byte, len(pattern))
	_, readErr := fb.ReadAt(gotB, 0)
	_ = fb.Close()
	if readErr != nil || !bytes.Equal(gotB, pattern) {
		t.Fatalf("node-b block read mismatch (err=%v)", readErr)
	}
	if err := unpublish(c.nodeB, vol, tb); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId())
}

func isDMCryptUnsupported(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrCryptUnsupported) {
		return true
	}
	msg := err.Error()
	for _, needle := range []string{"device-mapper", "dm-crypt", "Cannot initialize device-mapper", "Required kernel"} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func assertFileLacksPlaintext(t *testing.T, path string, needle []byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	header := make([]byte, 6)
	if _, err := io.ReadFull(f, header); err != nil {
		t.Fatalf("read LUKS header: %v", err)
	}
	if !bytes.Equal(header, []byte{'L', 'U', 'K', 'S', 0xba, 0xbe}) {
		t.Fatalf("disk.img header = %x, want LUKS magic", header)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1<<20)
	overlap := max(len(needle)-1, 0)
	window := make([]byte, 0, len(buf)+overlap)
	for {
		n, rErr := f.Read(buf)
		if n > 0 {
			window = append(window, buf[:n]...)
			if bytes.Contains(window, needle) {
				t.Fatalf("plaintext marker %q found inside encrypted %s", needle, path)
			}
			if len(window) > overlap {
				copy(window, window[len(window)-overlap:])
				window = window[:overlap]
			}
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatal(rErr)
		}
	}
}

func TestE2ELUKS2Encrypted(t *testing.T) {
	if _, err := exec.LookPath(cmdCryptset); err != nil {
		t.Skipf("%s not installed: %v", cmdCryptset, err)
	}
	if _, err := os.Stat("/dev/mapper/control"); err != nil {
		t.Skipf("dm-crypt unsupported (/dev/mapper/control missing): %v", err)
	}
	c := setupE2ECluster(t, 0)
	vol := c.createVolume("pvc-luks", MinVolumeSize, rwCap,
		map[string]string{ParamEncrypted: testBoolTrue}, nil)
	vid, _ := ParseVolumeID(vol.GetVolumeId())
	mapperName := c.nodeA.Crypt.MapperName(vid)
	t.Cleanup(func() {
		if c.nodeA.Crypt.IsOpen(mapperName) {
			_ = c.nodeA.Crypt.Close(context.Background(), mapperName)
		}
	})
	img := imagePath(c.pool, "pvc-luks")
	if _, err := readSuperblock(img); !errors.Is(err, errUnrecognizedFS) {
		t.Fatalf("encrypted volume should skip controller formatting, err = %v", err)
	}

	ta := filepath.Join(t.TempDir(), "luks-a")
	missingTarget := filepath.Join(t.TempDir(), "luks-missing")
	wantCode(t, c.publish(c.nodeA, vol, missingTarget, false, rwCap, nil), codes.InvalidArgument, "missing LUKS passphrase")

	goodSecrets := map[string]string{e2eSecretKey: testCryptPassphrase}
	if err := c.publish(c.nodeA, vol, ta, false, rwCap, goodSecrets); err != nil {
		if isDMCryptUnsupported(err) {
			t.Skipf("kernel lacks dm-crypt support: %v", err)
		}
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ta, "secret.txt"), []byte(e2eSecretMarker), 0o600); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	assertFileLacksPlaintext(t, img, []byte(e2eSecretMarker))

	// Online LUKS2 + ext4 expand.
	if _, err := c.ctrl.ControllerExpandVolume(c.ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodeA.NodeExpandVolume(c.ctx, &csi.NodeExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: ta,
	}); err != nil {
		t.Fatal(err)
	}
	stats, err := c.nodeA.NodeGetVolumeStats(c.ctx, &csi.NodeGetVolumeStatsRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: ta,
	})
	if err != nil || stats.GetUsage()[0].GetTotal() < 1800<<20 {
		t.Fatalf("encrypted stats after expand = %+v, %v", stats, err)
	}

	// Close on node-a and verify mapper + loop detach cleanly.
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	if c.nodeA.Crypt.IsOpen(mapperName) {
		t.Fatal("LUKS mapper device still open after unpublish")
	}
	if loops, _ := loopdev.FindByBackingFile(img); len(loops) != 0 {
		t.Fatalf("loop devices left after encrypted unpublish: %+v", loops)
	}

	// Wrong passphrase fails; right passphrase on node-b reads back marker.
	wrongTarget := filepath.Join(t.TempDir(), "luks-wrong")
	if err := c.publish(c.nodeB, vol, wrongTarget, false, rwCap, map[string]string{e2eSecretKey: "wrong-passphrase"}); err == nil {
		t.Fatal("encrypted publish succeeded with wrong passphrase")
	}
	tb := filepath.Join(t.TempDir(), "luks-b")
	if err := c.publish(c.nodeB, vol, tb, false, rwCap, goodSecrets); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(tb, "secret.txt"))
	if err != nil || string(got) != e2eSecretMarker {
		t.Fatalf("reopened secret.txt = %q, %v", got, err)
	}
	if err := unpublish(c.nodeB, vol, tb); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId())
}

func TestE2ELiveFreezeEarlyThaw(t *testing.T) {
	c := setupE2ECluster(t, 0)
	c.ctrl.FreezeTimeout = 400 * time.Millisecond
	c.ctrl.FreezeWait = 5 * time.Second

	vol := c.createVolume("pvc-freeze-e2e", MinVolumeSize, rwCap, nil, nil)
	ta := filepath.Join(t.TempDir(), "freeze")
	if err := publish(c.nodeA, vol, ta, false); err != nil {
		t.Fatal(err)
	}

	// 1. Real kernel FIFREEZE expires on node safety timeout mid-copy -> ErrFreezeExpired.
	frozen, err := c.ctrl.withLiveFreezeCtx(c.ctx, c.pool, "pvc-freeze-e2e", func(context.Context) error {
		time.Sleep(850 * time.Millisecond)
		return nil
	})
	if !frozen || !errors.Is(err, ErrFreezeExpired) {
		t.Fatalf("withLiveFreezeCtx early thaw = (frozen=%v, err=%v), want frozen=true, ErrFreezeExpired", frozen, err)
	}
	if err := os.WriteFile(filepath.Join(ta, "after-auto-thaw"), []byte("thawed-1"), 0o644); err != nil {
		t.Fatalf("mount remained frozen after timeout: %v", err)
	}

	// 2. Throttled live snapshot exceeding short freeze timeout maps ErrFreezeExpired -> codes.Aborted.
	if err := os.WriteFile(filepath.Join(ta, "payload"), make1(8<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	c.ctrl.FreezeTimeout = 500 * time.Millisecond
	c.ctrl.CopyBandwidthLimit = 1 << 20
	_, snapErr := c.ctrl.CreateSnapshot(c.ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-freeze-expire",
		SourceVolumeId: vol.GetVolumeId(),
		Parameters:     map[string]string{ParamSnapshotStrategy: string(StrategyCopy), ParamAllowLiveCopy: testBoolTrue},
	})
	wantCode(t, snapErr, codes.Aborted, "live snapshot exceeding freeze timeout")

	if err := os.WriteFile(filepath.Join(ta, "after-snap-abort"), []byte("thawed-2"), 0o644); err != nil {
		t.Fatalf("mount remained frozen after aborted snapshot: %v", err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId())
}

func TestE2EPeriodicTrim(t *testing.T) {
	origMin := minTrimInterval
	minTrimInterval = 100 * time.Millisecond
	t.Cleanup(func() { minTrimInterval = origMin })

	c := setupE2ECluster(t, 100*time.Millisecond)
	m := NewMetrics()
	c.nodeA.Metrics = m
	c.nodeA.MaxConcurrentTrims = 2

	vol := c.createVolume("pvc-periodic-trim", MinVolumeSize, rwCap,
		map[string]string{ParamTrimInterval: "200ms", ParamTrimMinLength: "1048576"}, nil)
	img := imagePath(c.pool, "pvc-periodic-trim")
	ta := filepath.Join(t.TempDir(), "trim")
	if err := publish(c.nodeA, vol, ta, false); err != nil {
		t.Fatal(err)
	}

	big := filepath.Join(ta, "trim-big")
	if err := os.WriteFile(big, make1(64<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()
	var stBefore syscall.Stat_t
	if err := syscall.Stat(img, &stBefore); err != nil {
		t.Fatal(err)
	}
	beforeKiB := stBefore.Blocks / 2

	if err := os.Remove(big); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	deadline := time.Now().Add(10 * time.Second)
	var afterKiB int64
	reclaimed := false
	for time.Now().Before(deadline) {
		var stAfter syscall.Stat_t
		if err := syscall.Stat(img, &stAfter); err == nil {
			afterKiB = stAfter.Blocks / 2
			if afterKiB <= beforeKiB-32<<10 {
				reclaimed = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !reclaimed {
		t.Fatalf("periodic FITRIM did not reclaim deleted 64MiB while mounted (%d -> %d KiB)", beforeKiB, afterKiB)
	}
	body := scrapeMetricsOK(t, newMetricsHandler(m.Registry()), metricsTestPath)
	if !strings.Contains(body, `loop_csi_trim_runs_total{result="ok",trigger="periodic"}`) {
		t.Errorf("periodic trim metric missing:\n%s", body)
	}
	if err := os.WriteFile(filepath.Join(ta, "still-writable"), []byte("alive"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(vol.GetVolumeId())
}

func TestE2EInspectAndCleanTemp(t *testing.T) {
	c := setupE2ECluster(t, 0)
	const idleVolName = "pvc-inspect-idle"
	live := c.createVolume("pvc-inspect-live", MinVolumeSize, rwCap, nil, nil)
	idle := c.createVolume(idleVolName, MinVolumeSize, rwCap, nil, nil)

	ta := filepath.Join(t.TempDir(), "inspect")
	if err := publish(c.nodeA, live, ta, false); err != nil {
		t.Fatal(err)
	}

	idleDir := volumeDir(c.pool, idleVolName)
	staleTmp := filepath.Join(idleDir, ".disk.img.creating-stale")
	freshTmp := filepath.Join(idleDir, ".disk.img.copying-fresh")
	now := time.Now()
	if err := os.WriteFile(staleTmp, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(staleTmp, now.Add(-2*time.Hour), now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(freshTmp, []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}

	reports, err := InspectPools(c.pools, DefaultLeaseTTL, true, now)
	if err != nil || len(reports) != 1 || !reports[0].Usable || len(reports[0].Volumes) != 2 {
		t.Fatalf("InspectPools = %+v, %v", reports, err)
	}
	byName := make(map[string]VolumeReport, len(reports[0].Volumes))
	for _, vr := range reports[0].Volumes {
		byName[vr.Name] = vr
	}
	if lv := byName["pvc-inspect-live"]; lv.LockState != lockStateExcl || lv.Lease == nil || !lv.LeaseFresh {
		t.Fatalf("live inspect report = %+v", lv)
	}
	if iv := byName[idleVolName]; iv.LockState != inspectNone || len(iv.TempFiles) != 2 {
		t.Fatalf("idle inspect report = %+v", iv)
	}

	var tableBuf, jsonBuf bytes.Buffer
	if err := FormatInspectTable(&tableBuf, reports); err != nil || !strings.Contains(tableBuf.String(), live.GetVolumeId()) {
		t.Fatalf("FormatInspectTable = %v\n%s", err, tableBuf.String())
	}
	if err := FormatInspectJSON(&jsonBuf, reports); err != nil {
		t.Fatal(err)
	}
	var decoded []PoolReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil || len(decoded) != 1 {
		t.Fatalf("FormatInspectJSON decode = %+v, %v", decoded, err)
	}

	// Sharded volume directories are only walked by the deep clean
	// (inspect --clean-temp); the periodic pass reads .staging only.
	if removed, err := CleanPoolTempFiles(c.pool, time.Hour, now, nil); err != nil || removed != 0 {
		t.Fatalf("CleanPoolTempFiles = %d, %v; want 0, nil", removed, err)
	}
	removed, err := CleanPoolTempFilesDeep(c.pool, time.Hour, now, nil)
	if err != nil || removed != 1 {
		t.Fatalf("CleanPoolTempFilesDeep = %d, %v; want 1, nil", removed, err)
	}
	if _, err := os.Lstat(staleTmp); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale temp file still present: %v", err)
	}
	if _, err := os.Lstat(freshTmp); err != nil {
		t.Errorf("fresh temp file removed unexpectedly: %v", err)
	}

	if err := unpublish(c.nodeA, live, ta); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(live.GetVolumeId(), idle.GetVolumeId())
}

func ext4UUIDOf(t *testing.T, img string) string {
	t.Helper()
	out, err := exec.Command(cmdTune2fs, "-l", img).CombinedOutput()
	if err != nil {
		t.Fatalf("%s -l %s: %v (%s)", cmdTune2fs, img, err, strings.TrimSpace(string(out)))
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == "Filesystem UUID" {
			return strings.TrimSpace(v)
		}
	}
	t.Fatalf("missing Filesystem UUID in tune2fs -l %s:\n%s", img, string(out))
	return ""
}

func TestE2ELiveSnapshotRestoreUUID(t *testing.T) {
	c := setupE2ECluster(t, 0)
	vol := c.createVolume("pvc-live-uuid-src", MinVolumeSize, rwCap,
		map[string]string{ParamMMP: strTrue}, nil)
	srcImg := imagePath(c.pool, "pvc-live-uuid-src")
	srcUUID := ext4UUIDOf(t, srcImg)

	// Advance past mkfs second boundary so s_mtime > s_lastcheck on mount.
	time.Sleep(1500 * time.Millisecond)

	ta := filepath.Join(t.TempDir(), "src")
	if err := publish(c.nodeA, vol, ta, false); err != nil {
		t.Fatal(err)
	}
	const payload = "live-snapshot-uuid-payload\n"
	if err := os.WriteFile(filepath.Join(ta, "data"), []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	syscall.Sync()

	snap, err := c.ctrl.CreateSnapshot(c.ctx, &csi.CreateSnapshotRequest{
		Name:           "snap-live-uuid",
		SourceVolumeId: vol.GetVolumeId(),
		Parameters:     map[string]string{ParamAllowLiveCopy: strTrue},
	})
	if err != nil {
		t.Fatalf("live snapshot failed: %v", err)
	}

	restoreStart := time.Now()
	restored := c.createVolume("pvc-live-uuid-restored", MinVolumeSize, rwCap, nil,
		&csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snap.GetSnapshot().GetSnapshotId()},
		}})
	// B-2: the UUID is rewritten in process; tune2fs used to wait ~42s on
	// the copied, still active MMP block.
	if d := time.Since(restoreStart); d > 10*time.Second {
		t.Errorf("restore of a live ext4 snapshot took %s", d)
	}
	restoredUUID := ext4UUIDOf(t, imagePath(c.pool, "pvc-live-uuid-restored"))
	if restoredUUID == "" || restoredUUID == srcUUID {
		t.Fatalf("expected regenerated UUID != %q, got %q", srcUUID, restoredUUID)
	}

	tb := filepath.Join(t.TempDir(), "restored")
	if err := publish(c.nodeB, restored, tb, false); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(tb, "data"))
	if err != nil || string(got) != payload {
		t.Fatalf("restored payload = %q, %v; want %q", got, err, payload)
	}

	if err := unpublish(c.nodeB, restored, tb); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(restored.GetVolumeId(), vol.GetVolumeId())
	if _, err := c.ctrl.DeleteSnapshot(c.ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
}

func TestE2EExt4InProcessUUID(t *testing.T) {
	if os.Getenv("LOOP_CSI_E2E_POOL") == "" {
		t.Skip("LOOP_CSI_E2E_POOL is not set")
	}
	img := filepath.Join(t.TempDir(), "disk.img")
	if err := createImageWithOptions(context.Background(), ExecRunner{}, img, CreateImageOptions{
		Size: 256 << 20, FSType: FSTypeExt4, MMP: true,
	}); err != nil {
		t.Fatal(err)
	}
	before := ext4UUIDOf(t, img)
	handled, err := regenerateExt4UUID(img)
	if err != nil || !handled {
		t.Fatalf("regenerateExt4UUID on a mkfs image = %v, %v; want handled", handled, err)
	}
	after := ext4UUIDOf(t, img)
	if after == before {
		t.Fatalf("UUID unchanged: %s", after)
	}
	if out, err := exec.Command(cmdE2fsck, "-fn", img).CombinedOutput(); err != nil {
		t.Fatalf("e2fsck -fn after in-process UUID change: %v\n%s", err, out)
	}
	out, err := exec.Command("dumpe2fs", "-h", img).CombinedOutput()
	if err != nil {
		t.Fatalf("dumpe2fs: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "MMP") {
		t.Fatalf("dumpe2fs lacks MMP info:\n%s", out)
	}
}

func TestE2EXFSLiveSnapshotUUID(t *testing.T) {
	if _, err := exec.LookPath(cmdMkfsXFS); err != nil {
		t.Skip("mkfs.xfs not installed")
	}
	c := setupE2ECluster(t, 0)
	xfsCap := e2eMountCap(string(FSTypeXFS), nil, false)
	vol := c.createVolume("pvc-xfs-live-src", 512<<20, xfsCap, map[string]string{ParamFsType: string(FSTypeXFS)}, nil)
	srcUUID := xfsUUIDOf(t, imagePath(c.pool, "pvc-xfs-live-src"))
	ta := filepath.Join(t.TempDir(), "src")
	if err := c.publish(c.nodeA, vol, ta, false, xfsCap, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ta, "data"), []byte("xfs-live\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	snap, err := c.ctrl.CreateSnapshot(c.ctx, &csi.CreateSnapshotRequest{
		Name: "snap-xfs-live", SourceVolumeId: vol.GetVolumeId(),
		Parameters: map[string]string{ParamAllowLiveCopy: strTrue},
	})
	if err != nil {
		t.Fatalf("live xfs snapshot: %v", err)
	}
	restored := c.createVolume("pvc-xfs-live-restored", 512<<20, xfsCap, map[string]string{ParamFsType: string(FSTypeXFS)},
		&csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snap.GetSnapshot().GetSnapshotId()},
		}})
	// B-1: the restored volume must mount on the same node as its source,
	// which the kernel refuses for a duplicate XFS UUID.
	tb := filepath.Join(t.TempDir(), "restored")
	if err := c.publish(c.nodeA, restored, tb, false, xfsCap, nil); err != nil {
		t.Fatalf("publish restored live xfs snapshot next to its source: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(tb, "data"))
	if err != nil || string(got) != "xfs-live\n" {
		t.Fatalf("restored payload = %q, %v", got, err)
	}
	if err := unpublish(c.nodeA, restored, tb); err != nil {
		t.Fatal(err)
	}
	if u := xfsUUIDOf(t, imagePath(c.pool, "pvc-xfs-live-restored")); u == srcUUID {
		t.Fatalf("restored xfs UUID %s equals its source", u)
	}
	if _, err := os.Lstat(filepath.Join(volumeDir(c.pool, "pvc-xfs-live-restored"), UUIDPendingName)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("uuid.pending marker left behind: %v", err)
	}
	if err := unpublish(c.nodeA, vol, ta); err != nil {
		t.Fatal(err)
	}
	c.deleteVolumes(restored.GetVolumeId(), vol.GetVolumeId())
	if _, err := c.ctrl.DeleteSnapshot(c.ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap.GetSnapshot().GetSnapshotId()}); err != nil {
		t.Fatal(err)
	}
}

func TestLinuxMountTableCacheFollowsMounts(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	dir := t.TempDir()
	h := LinuxHost{}
	if st, err := h.MountState(dir); err != nil || st.Mounted {
		t.Fatalf("before mount: %+v, %v", st, err)
	}
	if err := syscall.Mount("tmpfs", dir, "tmpfs", 0, "size=1m"); err != nil {
		t.Skipf("mount tmpfs: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Unmount(dir, 0) })
	if st, err := h.MountState(dir); err != nil || !st.Mounted || st.ReadOnly {
		t.Fatalf("after mount: %+v, %v", st, err)
	}
	if err := syscall.Mount("", dir, "", syscall.MS_REMOUNT|syscall.MS_RDONLY, ""); err != nil {
		t.Fatal(err)
	}
	if st, _ := h.MountState(dir); !st.ReadOnly {
		t.Fatalf("remount ro not seen: %+v", st)
	}
	if err := syscall.Unmount(dir, 0); err != nil {
		t.Fatal(err)
	}
	if st, _ := h.MountState(dir); st.Mounted {
		t.Fatalf("unmount not seen: %+v", st)
	}
}

// TestE2ETemplateVolumes creates ext4 and XFS volumes from cached templates:
// each must carry its own UUID, pass fsck and mount next to its siblings.
func TestE2ETemplateVolumes(t *testing.T) {
	c := setupE2ECluster(t, 0)
	c.ctrl.ImageTemplates = true
	type fsCase struct {
		fs     FSType
		uuidOf func(*testing.T, string) string
		check  []string
	}
	cases := []fsCase{{FSTypeExt4, ext4UUIDOf, []string{cmdE2fsck, "-fn"}}}
	if _, err := exec.LookPath(cmdMkfsXFS); err == nil {
		cases = append(cases, fsCase{FSTypeXFS, xfsUUIDOf, []string{"xfs_repair", "-n"}})
	}
	for _, fc := range cases {
		mcap := e2eMountCap(string(fc.fs), nil, false)
		seen := map[string]string{}
		for i := range 3 {
			name := fmt.Sprintf("pvc-tpl-%s-%d", fc.fs, i)
			start := time.Now()
			vol := c.createVolume(name, 512<<20, mcap, map[string]string{ParamFsType: string(fc.fs)}, nil)
			t.Logf("%s: created in %v", name, time.Since(start))
			meta, err := readJSON[volumeMeta](volumeMetaPath(c.pool, name))
			if err != nil {
				t.Fatal(err)
			}
			if meta.CopyMethod != string(CopyTemplate) {
				t.Fatalf("%s: CopyMethod = %q, want template", name, meta.CopyMethod)
			}
			img := imagePath(c.pool, name)
			u := fc.uuidOf(t, img)
			if prev, dup := seen[u]; dup {
				t.Fatalf("%s shares UUID %s with %s", name, u, prev)
			}
			seen[u] = name
			args := append(append([]string{}, fc.check[1:]...), img)
			if out, err := exec.Command(fc.check[0], args...).CombinedOutput(); err != nil {
				t.Fatalf("%s %s: %v\n%s", fc.check[0], name, err, out)
			}
			target := filepath.Join(t.TempDir(), name)
			if err := c.publish(c.nodeA, vol, target, false, mcap, nil); err != nil {
				t.Fatalf("publish %s next to its template siblings: %v", name, err)
			}
			t.Cleanup(func() { _ = unpublish(c.nodeA, vol, target) })
		}
	}
}

// TestLinuxOpenBeneathRejectsSymlinkComponents checks that a symlink in any
// component below a pool root is refused, not only in the last one.
func TestLinuxOpenBeneathRejectsSymlinkComponents(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "real"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "real", "ok"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	registerAnchorRoot(root)
	if b, err := readFileNoFollow(filepath.Join(root, "real", "ok")); err != nil || string(b) != "ok" {
		t.Fatalf("read inside root = %q, %v", b, err)
	}
	_, err := readFileNoFollow(filepath.Join(root, "link", "secret"))
	if !errors.Is(err, ErrSymlink) {
		t.Fatalf("read through symlinked directory = %v; want ErrSymlink", err)
	}
	if openat2Unsupported.Load() {
		t.Skip("kernel lacks openat2")
	}
}

// TestLinuxKernfsReadAndMountRootGuard verifies that readFileNoFollow reads
// st_size==0 virtual kernel files (/proc, cgroup2fs) and that loopdev
// Freeze/Trim refuse non-mountpoint directories via STATX_ATTR_MOUNT_ROOT.
func TestLinuxKernfsReadAndMountRootGuard(t *testing.T) {
	ver, err := readFileNoFollow("/proc/version")
	if err != nil || len(bytes.TrimSpace(ver)) == 0 {
		t.Fatalf("readFileNoFollow(/proc/version) = %q, %v; want non-empty kernel version", ver, err)
	}
	if _, statErr := os.Lstat("/sys/fs/cgroup/cgroup.controllers"); statErr == nil {
		if _, cErr := readFileNoFollow("/sys/fs/cgroup/cgroup.controllers"); cErr != nil {
			t.Fatalf("readFileNoFollow(/sys/fs/cgroup/cgroup.controllers): %v", cErr)
		}
	}

	plainDir := filepath.Join(t.TempDir(), "not-a-mountpoint")
	if err := os.MkdirAll(plainDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := loopdev.Freeze(plainDir); err == nil {
		_ = loopdev.Thaw(plainDir)
		t.Fatal("loopdev.Freeze succeeded on non-mountpoint directory")
	}
	if _, err := loopdev.Trim(plainDir, 0); err == nil {
		t.Fatal("loopdev.Trim succeeded on non-mountpoint directory")
	}
	if err := loopdev.Thaw(plainDir); err != nil {
		t.Fatalf("loopdev.Thaw on unmounted directory = %v; want nil", err)
	}

	mkfsBin, err := resolveTrustedBinary(cmdMkfsExt4)
	if err != nil || filepath.Base(mkfsBin) != cmdMkfsExt4 {
		t.Fatalf("resolveTrustedBinary(%s) = %q, %v; want basename %s", cmdMkfsExt4, mkfsBin, err, cmdMkfsExt4)
	}

	if os.Geteuid() != 0 {
		return
	}
	// Verify atomic read-only bind mounts isolate stageDir from targets and
	// reject writes on both the directory and the nested disk.img file mount.
	base := t.TempDir()
	stageDir := filepath.Join(base, "stage")
	t1 := filepath.Join(base, "t1")
	t2 := filepath.Join(base, "t2")
	srcImg := filepath.Join(base, "src.img")
	if err := os.WriteFile(srcImg, []byte("raw-ro-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ensureRawStageDir(stageDir); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{t1, t2} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	host := LinuxHost{}
	for _, d := range []string{t1, t2} {
		if err := host.BindMount(stageDir, d, true); err != nil {
			t.Fatalf("BindMount(%s): %v", d, err)
		}
		dstImg := filepath.Join(d, ImageName)
		t.Cleanup(func() {
			_ = host.Unmount(dstImg)
			_ = host.Unmount(d)
		})
		if err := host.BindMountFile(srcImg, dstImg, true); err != nil {
			t.Fatalf("BindMountFile(%s): %v", dstImg, err)
		}
		if wErr := os.WriteFile(filepath.Join(d, "nope"), []byte("x"), 0o600); wErr == nil {
			t.Fatalf("raw target dir %s was writable", d)
		}
		if f, wErr := os.OpenFile(dstImg, os.O_RDWR, 0); wErr == nil {
			_ = f.Close()
			t.Fatalf("raw target file %s was writable", dstImg)
		}
		if got, rErr := os.ReadFile(dstImg); rErr != nil || string(got) != "raw-ro-data" {
			t.Fatalf("read %s = %q, %v", dstImg, got, rErr)
		}
	}
	// Unmounting t1 must not affect t2 or leave a propagated mount on stageDir/disk.img.
	if err := host.Unmount(filepath.Join(t1, ImageName)); err != nil {
		t.Fatalf("unmount t1/disk.img: %v", err)
	}
	if err := host.Unmount(t1); err != nil {
		t.Fatalf("unmount t1: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(t2, ImageName)); err != nil || string(got) != "raw-ro-data" {
		t.Fatalf("t2/disk.img broken after t1 unmount: %q, %v", got, err)
	}
	if ms, err := host.MountState(filepath.Join(stageDir, ImageName)); err == nil && ms.Mounted {
		t.Fatalf("stageDir/disk.img unexpectedly received propagated mount")
	}
}
