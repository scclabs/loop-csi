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
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

const (
	testMounterPool   = "mounter-pool"
	testMounterSource = "/mnt/pvc"
	testMounterTarget = "/var/lib/loop-csi/pools/mounter-pool"
)

var errFakeStale = errors.New("stale file handle")

type fakePoolMounterOps struct {
	mu sync.Mutex

	sourceErr     error
	targetErr     error
	sourceID      fileIdentity
	targetID      fileIdentity
	mounted       bool
	targetSymlink bool
	bindErr       error
	unmountErr    error
	mkdirCalls    int
	bindCalls     int
	unmountCalls  int
	unmountLazy   []bool
	verifyErr     error // returned on CheckPool(target) after a fresh bind
	afterBind     bool
}

func (f *fakePoolMounterOps) CheckPool(p Pool, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.Path == testMounterSource {
		return f.sourceErr
	}
	if f.afterBind && f.verifyErr != nil {
		return f.verifyErr
	}
	return f.targetErr
}

func (f *fakePoolMounterOps) IsMounted(string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mounted, nil
}

func (f *fakePoolMounterOps) StatIdentity(path string) (fileIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if path == testMounterSource {
		return f.sourceID, nil
	}
	return f.targetID, nil
}

func (f *fakePoolMounterOps) IsSymlink(string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.targetSymlink, nil
}

func (f *fakePoolMounterOps) MkdirAll(string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mkdirCalls++
	return nil
}

func (f *fakePoolMounterOps) BindMountPrivate(_, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bindCalls++
	if f.bindErr != nil {
		return f.bindErr
	}
	f.mounted = true
	f.afterBind = true
	f.targetErr = nil
	f.targetID = f.sourceID
	return nil
}

func (f *fakePoolMounterOps) Unmount(_ string, lazy bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unmountCalls++
	f.unmountLazy = append(f.unmountLazy, lazy)
	if f.unmountErr != nil {
		return f.unmountErr
	}
	f.mounted = false
	return nil
}

func (f *fakePoolMounterOps) IsStaleMountErr(err error) bool {
	return errors.Is(err, errFakeStale)
}

func validMounterCfg() PoolMounterConfig {
	return PoolMounterConfig{
		PoolName:      testMounterPool,
		Source:        testMounterSource,
		Target:        testMounterTarget,
		CheckInterval: 50 * time.Millisecond,
	}
}

func TestPoolMounterConfigValidate(t *testing.T) {
	cfg := validMounterCfg()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*PoolMounterConfig)
	}{
		{"invalid pool name", func(c *PoolMounterConfig) { c.PoolName = "Bad_Pool" }},
		{"relative source", func(c *PoolMounterConfig) { c.Source = "mnt/pvc" }},
		{"root source", func(c *PoolMounterConfig) { c.Source = "/" }},
		{"relative target", func(c *PoolMounterConfig) { c.Target = "pools/gpfs" }},
		{"root target", func(c *PoolMounterConfig) { c.Target = "/" }},
		{"same source and target", func(c *PoolMounterConfig) { c.Target = c.Source }},
		{"nested target under source", func(c *PoolMounterConfig) { c.Target = testMounterSource + "/sub" }},
		{"nested source under target", func(c *PoolMounterConfig) { c.Source = testMounterTarget + "/sub" }},
		{"negative check interval", func(c *PoolMounterConfig) { c.CheckInterval = -time.Second }},
	}
	for _, tc := range cases {
		c := validMounterCfg()
		tc.mutate(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: expected validation error", tc.name)
		}
	}
}

func TestEnsurePoolMountedFreshAndIdempotent(t *testing.T) {
	cfg := validMounterCfg()
	ops := &fakePoolMounterOps{sourceID: fileIdentity{Dev: 42, Ino: 7}}

	if err := ensurePoolMountedWithOps(cfg, ops, logr.Discard()); err != nil {
		t.Fatalf("initial mount: %v", err)
	}
	if ops.bindCalls != 1 || ops.mkdirCalls != 1 || !ops.mounted {
		t.Fatalf("unexpected ops state after initial mount: bind=%d mkdir=%d mounted=%v",
			ops.bindCalls, ops.mkdirCalls, ops.mounted)
	}

	// Second call must be a no-op because target is already mounted on the same dev/ino.
	if err := ensurePoolMountedWithOps(cfg, ops, logr.Discard()); err != nil {
		t.Fatalf("idempotent second mount: %v", err)
	}
	if ops.bindCalls != 1 || ops.unmountCalls != 0 {
		t.Fatalf("expected idempotent skip, got bind=%d unmount=%d", ops.bindCalls, ops.unmountCalls)
	}
}

func TestEnsurePoolMountedKeepsHealthyDifferentIdentity(t *testing.T) {
	cfg := validMounterCfg()
	ops := &fakePoolMounterOps{
		sourceID: fileIdentity{Dev: 42, Ino: 7},
		targetID: fileIdentity{Dev: 99, Ino: 7},
		mounted:  true,
	}

	if err := ensurePoolMountedWithOps(cfg, ops, logr.Discard()); err != nil {
		t.Fatalf("expected healthy mount to be kept: %v", err)
	}
	if ops.bindCalls != 0 || ops.unmountCalls != 0 {
		t.Fatalf("expected no disruption to healthy mount, got bind=%d unmount=%d", ops.bindCalls, ops.unmountCalls)
	}
}

func TestEnsurePoolMountedRecoversStaleMount(t *testing.T) {
	cfg := validMounterCfg()
	ops := &fakePoolMounterOps{
		sourceID:  fileIdentity{Dev: 42, Ino: 7},
		mounted:   true,
		targetErr: errFakeStale,
	}

	if err := ensurePoolMountedWithOps(cfg, ops, logr.Discard()); err != nil {
		t.Fatalf("stale recovery failed: %v", err)
	}
	if ops.unmountCalls != 1 || len(ops.unmountLazy) != 1 || !ops.unmountLazy[0] {
		t.Fatalf("expected one lazy unmount of stale mount, got calls=%d lazy=%v", ops.unmountCalls, ops.unmountLazy)
	}
	if ops.bindCalls != 1 || !ops.mounted {
		t.Fatalf("expected fresh bind mount after stale detach, got bind=%d mounted=%v", ops.bindCalls, ops.mounted)
	}
}

func TestEnsurePoolMountedRefusesUnexpectedMountAndSymlinkAndBadSource(t *testing.T) {
	cfg := validMounterCfg()

	// Unexpected non-shared mount already at target must not be silently unmounted.
	ops := &fakePoolMounterOps{
		sourceID:  fileIdentity{Dev: 42, Ino: 7},
		mounted:   true,
		targetErr: errors.New("not a shared filesystem"),
	}
	if err := ensurePoolMountedWithOps(cfg, ops, logr.Discard()); err == nil {
		t.Fatal("expected error for non-shared mount at target")
	}
	if ops.unmountCalls != 0 || ops.bindCalls != 0 {
		t.Fatalf("must not unmount or overwrite unexpected mount: unmount=%d bind=%d", ops.unmountCalls, ops.bindCalls)
	}

	// Symlink target must be rejected.
	symOps := &fakePoolMounterOps{sourceID: fileIdentity{Dev: 42, Ino: 7}, targetSymlink: true}
	if err := ensurePoolMountedWithOps(cfg, symOps, logr.Discard()); !errors.Is(err, ErrSymlink) {
		t.Fatalf("expected ErrSymlink, got %v", err)
	}
	if symOps.bindCalls != 0 {
		t.Fatalf("symlink target must not be mounted")
	}

	// Unusable source must be rejected before touching target.
	badSrc := &fakePoolMounterOps{sourceErr: errors.New("local ext4")}
	if err := ensurePoolMountedWithOps(cfg, badSrc, logr.Discard()); err == nil {
		t.Fatal("expected error for unusable source")
	}
	if badSrc.mkdirCalls != 0 || badSrc.bindCalls != 0 {
		t.Fatalf("bad source must not touch target: mkdir=%d bind=%d", badSrc.mkdirCalls, badSrc.bindCalls)
	}

	// Failed post-bind verification must roll back with lazy unmount.
	verifyFail := &fakePoolMounterOps{
		sourceID:  fileIdentity{Dev: 42, Ino: 7},
		verifyErr: errors.New("verify failed"),
	}
	if err := ensurePoolMountedWithOps(cfg, verifyFail, logr.Discard()); err == nil {
		t.Fatal("expected error when post-bind verification fails")
	}
	if verifyFail.unmountCalls != 1 {
		t.Fatalf("expected rollback unmount on verify failure, got %d", verifyFail.unmountCalls)
	}
}

func TestRunPoolMounterHealthSelfHealAndPreservesMountOnExit(t *testing.T) {
	cfg := validMounterCfg()
	cfg.HealthAddr = "127.0.0.1:0"
	cfg.CheckInterval = 20 * time.Millisecond
	cfg.UnmountOnExit = false

	ops := &fakePoolMounterOps{
		sourceID:  fileIdentity{Dev: 42, Ino: 7},
		sourceErr: errors.New("backing pvc still warming"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- runPoolMounterWithOps(ctx, cfg, ops, logr.Discard(), func(addr string) {
			addrCh <- addr
		})
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("health server did not start")
	}

	// Initially unhealthy because source check fails.
	resp, err := http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("initial /readyz status = %d, want 503", resp.StatusCode)
	}

	// Once source becomes healthy, periodic check binds target and flips ready.
	ops.mu.Lock()
	ops.sourceErr = nil
	ops.mu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for {
		r, gErr := http.Get("http://" + addr + "/readyz")
		if gErr == nil {
			_ = r.Body.Close()
			if r.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for /readyz to become 200")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Simulate an external host unmount and verify self-healing re-binds it.
	ops.mu.Lock()
	ops.mounted = false
	ops.mu.Unlock()

	deadline = time.Now().Add(2 * time.Second)
	for {
		ops.mu.Lock()
		bc := ops.bindCalls
		m := ops.mounted
		ops.mu.Unlock()
		if bc >= 2 && m {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for self-heal re-bind (bindCalls=%d mounted=%v)", bc, m)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Graceful exit must NOT unmount target when UnmountOnExit is false.
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunPoolMounter returned error: %v", err)
	}
	ops.mu.Lock()
	unmounts := ops.unmountCalls
	stillMounted := ops.mounted
	ops.mu.Unlock()
	if unmounts != 0 || !stillMounted {
		t.Fatalf("expected target to stay mounted on SIGTERM (unmounts=%d mounted=%v)", unmounts, stillMounted)
	}
}

func TestRunPoolMounterUnmountOnExitOption(t *testing.T) {
	cfg := validMounterCfg()
	cfg.HealthAddr = ""
	cfg.CheckInterval = 20 * time.Millisecond
	cfg.UnmountOnExit = true

	ops := &fakePoolMounterOps{sourceID: fileIdentity{Dev: 42, Ino: 7}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runPoolMounterWithOps(ctx, cfg, ops, logr.Discard(), nil)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		ops.mu.Lock()
		m := ops.mounted
		ops.mu.Unlock()
		if m {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for mount")
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunPoolMounter returned error: %v", err)
	}
	ops.mu.Lock()
	defer ops.mu.Unlock()
	if ops.unmountCalls != 1 || ops.mounted {
		t.Fatalf("expected clean unmount when UnmountOnExit=true, got unmounts=%d mounted=%v",
			ops.unmountCalls, ops.mounted)
	}
}

func TestWaitForPools(t *testing.T) {
	pools, err := NewPools([]Pool{{Name: testMounterPool, Path: testMounterTarget}})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Immediate return when already usable.
	var calls atomic.Int32
	start := time.Now()
	waitForPoolsWithCheck(context.Background(), pools, false, time.Second, 10*time.Millisecond,
		func(Pool, bool) error {
			calls.Add(1)
			return nil
		}, logr.Discard())
	if calls.Load() != 1 || time.Since(start) > 200*time.Millisecond {
		t.Fatalf("expected immediate return on ready pools (calls=%d elapsed=%s)", calls.Load(), time.Since(start))
	}

	// 2. Returns as soon as pool transitions to usable.
	calls.Store(0)
	start = time.Now()
	waitForPoolsWithCheck(context.Background(), pools, false, 2*time.Second, 10*time.Millisecond,
		func(Pool, bool) error {
			if calls.Add(1) < 3 {
				return errors.New("not mounted yet")
			}
			return nil
		}, logr.Discard())
	if calls.Load() < 3 || time.Since(start) > time.Second {
		t.Fatalf("expected wait to finish promptly after pool became usable (calls=%d elapsed=%s)",
			calls.Load(), time.Since(start))
	}

	// 3. Respects timeout without hanging.
	start = time.Now()
	waitForPoolsWithCheck(context.Background(), pools, false, 40*time.Millisecond, 10*time.Millisecond,
		func(Pool, bool) error { return errors.New("still missing") }, logr.Discard())
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond || elapsed > time.Second {
		t.Fatalf("unexpected timeout elapsed=%s", elapsed)
	}

	// 4. Respects context cancellation.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancel()
	}()
	start = time.Now()
	waitForPoolsWithCheck(ctx, pools, false, 5*time.Second, 10*time.Millisecond,
		func(Pool, bool) error { return errors.New("still missing") }, logr.Discard())
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("expected prompt return on context cancel, elapsed=%s", elapsed)
	}
}
