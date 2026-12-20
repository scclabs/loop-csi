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

package loopdev

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func sectors(t *testing.T, d *Device) int64 {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/sys/block/loop%d/size", d.Number))
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestLinuxAttach needs root and a directory on a filesystem with O_DIRECT
// (see hack/loop-csi-e2e.sh).
func TestLinuxAttach(t *testing.T) {
	dir := os.Getenv("LOOP_CSI_E2E_POOL")
	if dir == "" || os.Geteuid() != 0 {
		t.Skip("needs root and LOOP_CSI_E2E_POOL")
	}
	img := filepath.Join(dir, fmt.Sprintf("loopdev-%d.img", os.Getpid()))
	if err := os.WriteFile(img, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(img) }()
	if err := os.Truncate(img, 64<<20); err != nil {
		t.Fatal(err)
	}

	d, h, err := attachPath(img, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !d.DirectIO {
		t.Error("direct I/O not enabled on a 4096-byte block device over ext4")
	}
	if got := sectors(t, d); got != 64<<20/512 {
		t.Errorf("device has %d sectors", got)
	}
	found, err := FindByBackingFile(img)
	if err != nil || len(found) != 1 || found[0].Path != d.Path {
		t.Fatalf("FindByBackingFile = %+v, %v", found, err)
	}
	if !found[0].DirectIO {
		t.Errorf("FindByBackingFile reports a buffered device: %+v", found[0])
	}

	if err := os.Truncate(img, 128<<20); err != nil {
		t.Fatal(err)
	}
	if err := SetCapacity(d.Path); err != nil {
		t.Fatal(err)
	}
	if got := sectors(t, d); got != 128<<20/512 {
		t.Errorf("after SetCapacity the device has %d sectors", got)
	}

	// Autoclear: closing the last opener detaches the device.
	_ = h.Close()
	waitDetached(t, img, "after close")

	ro, h2, err := attachPath(img, Options{ReadOnly: true, DirectIO: DirectIOPreferred})
	if err != nil {
		t.Fatal(err)
	}
	flag, err := os.ReadFile(fmt.Sprintf("/sys/block/loop%d/ro", ro.Number))
	if err != nil || strings.TrimSpace(string(flag)) != "1" {
		t.Errorf("read-only attach: /sys/block/loop%d/ro = %q, %v", ro.Number, flag, err)
	}
	_ = h2.Close()
	waitDetached(t, img, "after read-only close")

	// KeepBound: the device survives its last opener and needs Detach.
	kb, h3, err := attachPath(img, Options{ReadOnly: true, DirectIO: DirectIOOff, KeepBound: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = h3.Close()
	if found, _ := FindByBackingFile(img); len(found) != 1 || found[0].Path != kb.Path {
		t.Fatalf("KeepBound device did not survive close: %+v", found)
	}
	if err := Detach(kb.Path); err != nil {
		t.Fatal(err)
	}
	waitDetached(t, img, "after Detach")
}

func waitDetached(t *testing.T, img, phase string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		found, err := FindByBackingFile(img)
		if err != nil {
			t.Fatalf("FindByBackingFile %s: %v", phase, err)
		}
		if len(found) == 0 {
			return
		}
		for _, f := range found {
			// Some kernels or udev/blkid probe hold a loop device briefly after close.
			_ = Detach(f.Path)
		}
		if time.Now().After(deadline) {
			t.Fatalf("loop device remained bound %s: %+v", phase, found)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func attachPath(path string, opts Options) (*Device, *os.File, error) {
	f, err := OpenBacking(path, opts.ReadOnly, opts.DirectIO != DirectIOOff)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = f.Close() }()
	return AttachFile(f, opts)
}

func TestExpectedLoopRdevMaxPart(t *testing.T) {
	root := t.TempDir()
	sysBlock := filepath.Join(root, "sysblock")
	maxPart := filepath.Join(root, "max_part")

	// Fallback to num when neither sysfs dev nor max_part is present.
	if got := expectedLoopRdev(sysBlock, maxPart, 3); got != unix.Mkdev(loopMajor, 3) {
		t.Fatalf("default rdev = %d:%d, want 7:3", unix.Major(got), unix.Minor(got))
	}

	// max_part=15 -> fls(15)=4 -> minor = 3 << 4 = 48.
	if err := os.WriteFile(maxPart, []byte("15\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := expectedLoopRdev(sysBlock, maxPart, 3); got != unix.Mkdev(loopMajor, 48) {
		t.Fatalf("max_part=15 rdev = %d:%d, want 7:48", unix.Major(got), unix.Minor(got))
	}

	// Explicit /sys/block/loop3/dev takes precedence.
	loop3 := filepath.Join(sysBlock, "loop3")
	if err := os.MkdirAll(loop3, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(loop3, "dev"), []byte("7:96\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := expectedLoopRdev(sysBlock, maxPart, 3); got != unix.Mkdev(loopMajor, 96) {
		t.Fatalf("sysfs dev rdev = %d:%d, want 7:96", unix.Major(got), unix.Minor(got))
	}
}

func TestIsMountRootByDevFailClosedOnRegularDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "not-a-mount")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if isMountRootByDev(f, dir) {
		t.Fatal("expected regular subdirectory on same filesystem to fail closed (false)")
	}
	if isMountRootByDev(f, "/") {
		t.Fatal("expected '/' to return false")
	}
}
