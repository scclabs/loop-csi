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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

func TestSecurityTraversalAndNullByteRejected(t *testing.T) {
	badNames := []string{
		"", ".", "..", "a..b", "a/b", "a\\b", "a\x00b",
		"-leading", "trailing-", ".snapshots", ".snap",
		"UpperCase", strings.Repeat("a", maxNameLength+1),
	}
	for _, n := range badNames {
		if err := ValidateName(n); err == nil {
			t.Errorf("ValidateName(%q) succeeded, want error", n)
		}
		if _, err := ParseVolumeID(testPoolShared + "/" + n); err == nil {
			t.Errorf("ParseVolumeID(%q) succeeded, want error", testPoolShared+"/"+n)
		}
	}
	if _, err := ParsePool("p=/pool\x00evil"); err == nil {
		t.Error("ParsePool accepted null byte in path")
	}

	badTargets := []string{
		"",
		"/",
		"relative/path",
		"/var/lib/kubelet/../etc",
		"/var/lib/kubelet/pod\x00/mount",
	}
	for _, tgt := range badTargets {
		if _, err := validateTargetPath(tgt); err == nil {
			t.Errorf("validateTargetPath(%q) succeeded, want error", tgt)
		}
	}
}

func TestSecuritySymlinkAttacksBlocked(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()

	// Create a sensitive outside file that an attacker tries to exfiltrate or mount.
	outsideDir := t.TempDir()
	secretFile := filepath.Join(outsideDir, "secret.img")
	fakeSuperblock(t, secretFile, MinVolumeSize, true, false)

	// 1. Symlinked volume directory inside pool.
	symVolDir := volumeDir(e.pool, "sym-dir")
	if err := mkdirShardParents(symVolDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, symVolDir); err != nil {
		t.Fatal(err)
	}
	if _, err := e.create("sym-dir", 0, nil); err == nil {
		t.Error("CreateVolume succeeded through symlinked volume dir")
	}
	if _, err := e.ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: testPoolShared + "/sym-dir"}); err == nil {
		t.Error("DeleteVolume succeeded on symlinked volume dir")
	}

	// 2. Symlinked disk.img inside real volume directory (cross-tenant / host file escape).
	vol, err := e.create("pvc-real", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	realImg := imagePath(e.pool, "pvc-real")
	if err := os.Remove(realImg); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretFile, realImg); err != nil {
		t.Fatal(err)
	}

	a, _ := e.node(testNodeA)
	if err := publish(a, vol, filepath.Join(t.TempDir(), "t"), false); err == nil {
		t.Error("NodePublishVolume followed symlinked disk.img")
	}
	if _, err := e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      vol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err == nil {
		t.Error("ControllerExpandVolume followed symlinked disk.img")
	}
	if _, err := e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: "snap-sym", SourceVolumeId: vol.GetVolumeId(),
	}); err == nil {
		t.Error("CreateSnapshot followed symlinked disk.img")
	}
	if _, err := e.create("pvc-clone-sym", 0, &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: vol.GetVolumeId()}},
	}); err == nil {
		t.Error("CreateVolume clone followed symlinked disk.img")
	}
	if _, err := readSuperblock(realImg); !errors.Is(err, ErrSymlink) {
		t.Errorf("readSuperblock(symlink) = %v, want ErrSymlink", err)
	}
	if _, _, err := probeLock(realImg); !errors.Is(err, ErrSymlink) {
		t.Errorf("probeLock(symlink) = %v, want ErrSymlink", err)
	}

	// 3. Symlinked target_path on NodePublishVolume and NodeUnpublishVolume.
	vol2, err := e.create("pvc-ok", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	symTarget := filepath.Join(t.TempDir(), "sym-target")
	if err := os.Symlink(outsideDir, symTarget); err != nil {
		t.Fatal(err)
	}
	if err := publish(a, vol2, symTarget, false); err == nil {
		t.Error("NodePublishVolume accepted symlink target_path")
	}
	if err := unpublish(a, vol2, symTarget); err == nil {
		t.Error("NodeUnpublishVolume accepted symlink target_path")
	}

	// 4. Symlinked snapshot directory and snapshot disk.img.
	snapDir := filepath.Join(e.pool.Path, SnapshotsDir, "evil-snap")
	if err := os.MkdirAll(snapDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretFile, filepath.Join(snapDir, ImageName)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.create("pvc-from-evil-snap", 0, &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: testPoolShared + "/snap/evil-snap"}},
	}); err == nil {
		t.Error("CreateVolume restore followed symlinked snapshot disk.img")
	}

	// 5. Symlinked lease and freeze files.
	symLease := filepath.Join(t.TempDir(), "sym.lease")
	if err := os.Symlink(secretFile, symLease); err != nil {
		t.Fatal(err)
	}
	if _, err := readLease(symLease); !errors.Is(err, ErrSymlink) {
		t.Errorf("readLease(symlink) = %v, want ErrSymlink", err)
	}
	var buf [512]byte
	if _, err := readFreezeReqBuf(symLease, buf[:]); !errors.Is(err, ErrSymlink) {
		t.Errorf("readFreezeReqBuf(symlink) = %v, want ErrSymlink", err)
	}
}

func TestSecurityFIFONonBlockingAndSizeCaps(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "evil.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := openNoFollowRegular(fifo, os.O_RDONLY)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("openNoFollowRegular accepted a FIFO")
		}
	case <-time.After(time.Second):
		t.Fatal("openNoFollowRegular blocked on a FIFO")
	}

	// Oversized metadata file must be rejected before unbounded allocation.
	big := filepath.Join(dir, "huge.json")
	f, err := os.Create(big)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(maxMetadataBytes + 1024); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := readFileNoFollow(big); err == nil {
		t.Fatal("readFileNoFollow accepted file larger than maxMetadataBytes")
	}
}

func TestSecurityExecRunnerAllowlistAndTerminators(t *testing.T) {
	ctx := context.Background()
	r := ExecRunner{}
	for _, cmd := range []string{"sh", "/bin/sh", "bash", "losetup", "rm", "dd"} {
		if _, err := r.Run(ctx, cmd, "-c", "true"); err == nil || !strings.Contains(err.Error(), "not allowlisted") {
			t.Errorf("ExecRunner.Run(%q) = %v, want not allowlisted error", cmd, err)
		}
	}
	for _, badDev := range []string{"/dev/sda", "/dev/loop0;id", "../dev/loop0", "-x", "/dev/loop"} {
		if loopdev.IsLoopDevicePath(badDev) {
			t.Errorf("IsLoopDevicePath(%q) = true, want false", badDev)
		}
	}
	if !loopdev.IsLoopDevicePath("/dev/loop42") {
		t.Error("IsLoopDevicePath(/dev/loop42) = false")
	}

	// Verify mkfs.ext4, e2fsck, resize2fs all pass "--" before the path/device argument.
	e := newEnv(t)
	vol, err := e.create("pvc-term", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	img := imagePath(e.pool, "pvc-term")
	st, _ := os.Stat(img)
	fakeSuperblock(t, img, st.Size(), true, true)
	a, _ := e.node(testNodeA)
	target := filepath.Join(t.TempDir(), "t")
	if err := publish(a, vol, target, false); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), VolumePath: target,
	}); err != nil {
		t.Fatal(err)
	}

	e.runner.mu.Lock()
	calls := slices.Clone(e.runner.calls)
	e.runner.mu.Unlock()
	for _, c := range calls {
		if !strings.Contains(c, " -- ") {
			t.Errorf("runner call %q missing '--' argument terminator", c)
		}
	}
}

func TestSecuritySocketPermissionsAndUnsharedPoolChecks(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "loopcsi-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "sub", "csi.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeWithOptions(ctx, "unix://"+sock, &IdentityServer{}, nil, nil, ServeOptions{})
	}()

	var info os.FileInfo
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case srvErr := <-errCh:
			t.Fatalf("Serve returned early: %v", srvErr)
		default:
		}
		info, err = os.Stat(sock)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if info == nil {
		t.Fatal("CSI socket did not appear")
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("CSI socket permissions = %o, want 0600", perm)
	}
	cancel()
	<-errCh

	// ControllerExpandVolume & ValidateVolumeCapabilities must also enforce CheckPool.
	e := newEnv(t)
	vol, err := e.create("pvc-poolchk", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.ctrl.AllowUnsharedPools = false
	_, err = e.ctrl.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: vol.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30},
	})
	wantCode(t, err, codes.FailedPrecondition, "ControllerExpandVolume on unshared pool")
	_, err = e.ctrl.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: vol.GetVolumeId(), VolumeCapabilities: []*csi.VolumeCapability{rwCap},
	})
	wantCode(t, err, codes.FailedPrecondition, "ValidateVolumeCapabilities on unshared pool")
}

func TestSecurityConcurrentCloneAndSnapshotNoDeadlock(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if _, err := e.create("vol-a", 0, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.create("vol-b", 0, nil); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			src, dst := "shared/vol-a", fmt.Sprintf("clone-ab-%d", idx)
			if idx%2 == 1 {
				src, dst = "shared/vol-b", fmt.Sprintf("clone-ba-%d", idx)
			}
			_, err := e.create(dst, 0, &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: src}},
			})
			if err != nil {
				t.Errorf("concurrent clone %s -> %s: %v", src, dst, err)
			}
			snapName := fmt.Sprintf("snap-shared-%d", idx%3)
			_, _ = e.ctrl.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				Name: snapName, SourceVolumeId: src,
			})
			_, _ = e.ctrl.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
				SnapshotId: fmt.Sprintf("%s/snap/%s", testPoolShared, snapName),
			})
		}(i)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("concurrent clone/snapshot operations timed out (possible deadlock)")
	}
}

func TestSecurityCreateVolumePreservesDiskOnVolumeMetaError(t *testing.T) {
	e := newEnv(t)
	if _, err := e.create("pvc-meta-guard", 0, nil); err != nil {
		t.Fatal(err)
	}
	img := imagePath(e.pool, "pvc-meta-guard")
	sentinel := []byte("DO-NOT-OVERWRITE-SENTINEL")
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(sentinel, 4096); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	metaPath := volumeMetaPath(e.pool, "pvc-meta-guard")
	outside := filepath.Join(t.TempDir(), "outside.json")
	if err := os.WriteFile(outside, []byte(`{"name":"outside"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	assertSentinelIntact := func(caseName string) {
		t.Helper()
		rf, rErr := os.Open(img)
		if rErr != nil {
			t.Fatalf("%s: open disk.img: %v", caseName, rErr)
		}
		defer func() { _ = rf.Close() }()
		got := make([]byte, len(sentinel))
		if _, rErr := rf.ReadAt(got, 4096); rErr != nil {
			t.Fatalf("%s: read sentinel: %v", caseName, rErr)
		}
		if !bytes.Equal(got, sentinel) {
			t.Fatalf("%s: disk.img was overwritten! got %q, want %q", caseName, got, sentinel)
		}
	}

	// 1. Symlinked volume.json must fail with Internal without touching disk.img.
	if err := os.Remove(metaPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, metaPath); err != nil {
		t.Fatal(err)
	}
	_, err = e.create("pvc-meta-guard", 0, nil)
	wantCode(t, err, codes.Internal, "CreateVolume with symlinked volume.json")
	assertSentinelIntact("symlinked volume.json")

	// 2. Corrupted volume.json must fail with Internal without touching disk.img.
	if err := os.Remove(metaPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = e.create("pvc-meta-guard", 0, nil)
	wantCode(t, err, codes.Internal, "CreateVolume with corrupt volume.json")
	assertSentinelIntact("corrupt volume.json")

	// 3. Oversized volume.json must fail with Internal without touching disk.img.
	if err := os.WriteFile(metaPath, bytes.Repeat([]byte("a"), int(maxMetadataBytes)+10), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = e.create("pvc-meta-guard", 0, nil)
	wantCode(t, err, codes.Internal, "CreateVolume with oversized volume.json")
	assertSentinelIntact("oversized volume.json")
}

func TestSecurityCephSnapshotSymlinkBlocked(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-ceph-sym", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	snapRoot := filepath.Join(volumeDir(e.pool, "pvc-ceph-sym"), CephSnapDir)
	if err := os.Symlink(outside, snapRoot); err != nil {
		t.Fatal(err)
	}
	_, err = e.ctrl.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name:           "snap-1",
		SourceVolumeId: vol.GetVolumeId(),
		Parameters:     map[string]string{ParamSnapshotStrategy: string(StrategyCephSnapDir)},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("CreateSnapshot(cephfs-snapdir) through .snap symlink = %v, want Internal", err)
	}
}

func TestSecurityCopyRangeSkippingZerosShortEOF(t *testing.T) {
	// Poison a pooled buffer with non-zero bytes so a short ReadAt + io.EOF
	// would leak stale bytes unless chunk is sliced to nRead.
	poison := make([]byte, copyChunk)
	for i := range poison {
		poison[i] = 0xAA
	}
	copyBufPool.Put(&poison)

	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src")
	dstPath := filepath.Join(dir, "dst")
	if err := os.WriteFile(srcPath, []byte("header"), 0o600); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	const logicalEnd = 4096
	if err := out.Truncate(logicalEnd); err != nil {
		t.Fatal(err)
	}
	if err := copyRangeSkippingZerosCtx(context.Background(), out, in, 0, logicalEnd, nil); err != nil {
		t.Fatalf("copyRangeSkippingZeros: %v", err)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("header")) {
		t.Fatalf("dst missing header: %q", got[:16])
	}
	for i := len("header"); i < len(got); i++ {
		if got[i] != 0 {
			t.Fatalf("stale pooled byte leaked at offset %d: 0x%02x", i, got[i])
		}
	}
}
