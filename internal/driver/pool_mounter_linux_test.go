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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

func TestPoolMounterLinuxE2E(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root privileges for mount(2)")
	}
	base := t.TempDir()
	source := filepath.Join(base, "pvc-src")
	hostParent := filepath.Join(base, "host-pools")
	nodeSlave := filepath.Join(base, "node-pools")
	for _, d := range []string{source, hostParent, nodeSlave} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	const sentinel = "hello-from-pvc"
	if err := os.WriteFile(filepath.Join(source, "probe.txt"), []byte(sentinel), 0o600); err != nil {
		t.Fatal(err)
	}

	// Simulate Kubernetes Bidirectional hostPath (shared hostParent) and
	// loop-csi-node's HostToContainer hostPath (slave nodeSlave).
	if err := unix.Mount(hostParent, hostParent, "", unix.MS_BIND, ""); err != nil {
		t.Skipf("mount(2) unavailable in this environment: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(hostParent, unix.MNT_DETACH) })
	if err := unix.Mount("", hostParent, "", unix.MS_SHARED, ""); err != nil {
		t.Fatalf("make hostParent shared: %v", err)
	}

	if err := unix.Mount(hostParent, nodeSlave, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind nodeSlave: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(nodeSlave, unix.MNT_DETACH) })
	if err := unix.Mount("", nodeSlave, "", unix.MS_SLAVE, ""); err != nil {
		t.Fatalf("make nodeSlave slave: %v", err)
	}

	target := filepath.Join(hostParent, testMounterPool)
	t.Cleanup(func() { _ = unix.Unmount(target, unix.MNT_DETACH) })

	cfg := PoolMounterConfig{
		PoolName:           testMounterPool,
		Source:             source,
		Target:             target,
		AllowUnsharedPools: true,
		CheckInterval:      50 * time.Millisecond,
		HealthAddr:         "127.0.0.1:0",
		UnmountOnExit:      false,
	}

	// 1. RunPoolMounter binds source -> target and propagates into nodeSlave.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunPoolMounter(ctx, cfg, logr.Discard())
	}()

	propagatedProbe := filepath.Join(nodeSlave, testMounterPool, "probe.txt")
	deadline := time.Now().Add(3 * time.Second)
	for {
		b, err := os.ReadFile(propagatedProbe)
		if err == nil && string(b) == sentinel {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("mount did not propagate into slave view %s: %v", propagatedProbe, err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 2. Idempotent second EnsurePoolMounted succeeds without disrupting mount.
	if err := EnsurePoolMounted(cfg, logr.Discard()); err != nil {
		cancel()
		<-done
		t.Fatalf("idempotent EnsurePoolMounted failed: %v", err)
	}

	// 3. Stopping RunPoolMounter (SIGTERM) must leave both host target and
	// nodeSlave propagated mount intact.
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunPoolMounter exit error: %v", err)
	}
	b, err := os.ReadFile(propagatedProbe)
	if err != nil || string(b) != sentinel {
		t.Fatalf("propagated mount disappeared after RunPoolMounter exit: err=%v data=%q", err, string(b))
	}

	// 4. Verify host target is still reported mounted in /proc/self/mountinfo.
	ops := linuxPoolMounterOps{}
	mounted, err := ops.IsMounted(target)
	if err != nil || !mounted {
		t.Fatalf("target %s mounted = (%v, %v), want (true, nil)", target, mounted, err)
	}
}
