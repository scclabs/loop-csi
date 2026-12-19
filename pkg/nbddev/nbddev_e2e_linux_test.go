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

package nbddev

import (
	"bytes"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func writeRandomFile(t *testing.T, path string, size int) []byte {
	t.Helper()
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	unix.Sync()
	return buf
}

func verifyFileContent(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("verify %s failed: err=%v len=%d want=%d", path, err, len(got), len(want))
	}
}

func openNBDBacking(t *testing.T, img string) *os.File {
	t.Helper()
	bf, err := os.OpenFile(img, os.O_RDWR|unix.O_DIRECT|unix.O_CLOEXEC, 0)
	if err == nil {
		return bf
	}
	// Fallback to buffered if dir doesn't support O_DIRECT (e.g. tmpfs).
	bf, err = os.OpenFile(img, os.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open backing: %v", err)
	}
	return bf
}

// TestE2ENBDAttachResizeReconnect exercises real Linux kernel NBD netlink
// attach, online resize (with live ext4 resize2fs), pause+reconnect across
// manager restart, and clean detach. Run on a privileged host/container with
// the nbd module loaded and hostNetwork:
//
//	LOOP_CSI_E2E_NBD=1 go test -v -run TestE2ENBD ./pkg/nbddev
func TestE2ENBDAttachResizeReconnect(t *testing.T) {
	if os.Getenv("LOOP_CSI_E2E_NBD") != "1" {
		t.Skip("LOOP_CSI_E2E_NBD is not set")
	}
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}

	dir := os.Getenv("LOOP_CSI_E2E_NBD_DIR")
	if dir == "" {
		dir = t.TempDir()
	} else {
		var err error
		dir, err = os.MkdirTemp(dir, "nbd-e2e-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
	}

	img := filepath.Join(dir, "disk.img")
	const initialSize = 64 << 20
	const grownSize = 128 << 20

	f, err := os.OpenFile(img, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(initialSize); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	if out, err := exec.Command("mkfs.ext4", "-F", "-q", "-b", "4096", img).CombinedOutput(); err != nil {
		t.Fatalf("mkfs.ext4: %v: %s", err, out)
	}

	mgr1 := NewManager()
	bf1 := openNBDBacking(t, img)
	opts := Options{
		BlockSize:              DefaultBlockSize,
		DirectIO:               true,
		Connections:            4,
		WorkersPerConn:         4,
		DeadConnTimeoutSeconds: 30,
		BackendID:              "e2e-test-nbd",
		CoalesceStripeBytes:    4 << 20,
	}
	dev, err := mgr1.AttachFile(bf1, opts)
	_ = bf1.Close()
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if !dev.Netlink {
		_ = mgr1.Detach(dev.Path)
		t.Skip("NBD netlink unavailable in current network namespace")
	}

	mnt := filepath.Join(dir, "mnt")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		_ = mgr1.Detach(dev.Path)
		t.Fatal(err)
	}
	if err := unix.Mount(dev.Path, mnt, "ext4", 0, ""); err != nil {
		_ = mgr1.Detach(dev.Path)
		t.Fatalf("mount %s: %v", dev.Path, err)
	}
	cleaned := false
	t.Cleanup(func() {
		if !cleaned {
			_ = unix.Unmount(mnt, 0)
			_ = mgr1.Detach(dev.Path)
		}
	})

	// 1. Write 8 MiB payload and sync.
	file1 := filepath.Join(mnt, "payload1.bin")
	payload1 := writeRandomFile(t, file1, 8<<20)

	// 2. Grow backing file and online resize NBD + ext4 without dropping sockets.
	if err := os.Truncate(img, grownSize); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := mgr1.Resize(dev.Path, grownSize); err != nil {
		t.Fatalf("Resize: %v", err)
	}
	if out, err := exec.Command("resize2fs", dev.Path).CombinedOutput(); err != nil {
		t.Fatalf("resize2fs: %v: %s", err, out)
	}

	var st unix.Statfs_t
	if err := unix.Statfs(mnt, &st); err != nil {
		t.Fatalf("statfs: %v", err)
	}
	if totalBytes := st.Blocks * uint64(st.Bsize); totalBytes < 100<<20 {
		t.Fatalf("expected grown fs >= 100 MiB, got %d bytes", totalBytes)
	}
	file2 := filepath.Join(mnt, "payload2.bin")
	payload2 := writeRandomFile(t, file2, 16<<20)

	// 3. Simulate plugin restart: Close() pauses sockets without disconnecting,
	//    then a brand-new Manager reconnects to the exact same /dev/nbdN.
	mgr1.Close()

	mgr2 := NewManager()
	bf2 := openNBDBacking(t, img)
	dev2, err := mgr2.Reconnect(dev.Path, bf2, opts)
	_ = bf2.Close()
	if err != nil {
		t.Fatalf("Reconnect %s: %v", dev.Path, err)
	}
	if dev2.Path != dev.Path {
		t.Fatalf("reconnected path=%s want %s", dev2.Path, dev.Path)
	}

	verifyFileContent(t, file1, payload1)
	verifyFileContent(t, file2, payload2)
	if err := os.WriteFile(filepath.Join(mnt, "after-reconnect.txt"), []byte("alive-after-reconnect"), 0o600); err != nil {
		t.Fatalf("write after reconnect: %v", err)
	}
	unix.Sync()

	if err := unix.Unmount(mnt, 0); err != nil {
		t.Fatalf("unmount: %v", err)
	}
	if err := mgr2.Detach(dev.Path); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	cleaned = true
}
