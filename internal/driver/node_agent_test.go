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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
)

// agentNode starts a node whose only freeze channel is the v1 inbox.
func (e *env) agentNode(name string) (*NodeServer, *fakeHost) {
	e.t.Helper()
	h := newFakeHost()
	n := &NodeServer{
		NodeID: name, Pools: e.pools, StateDir: filepath.Join(e.t.TempDir(), name), Host: h, Runner: e.runner,
		LeaseInterval: time.Hour, FreezePollInterval: 5 * time.Millisecond, LegacyFreezeWindow: -1,
		Log: logr.Discard(), Now: func() time.Time { return e.now }, AllowUnsharedPools: true,
	}
	if err := n.Start(context.Background()); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(n.Close)
	return n, h
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNodeLeaseKeepsClaimAliveAndInboxFreeze(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-inbox", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	a, ha := e.agentNode(testNodeA)
	target := filepath.Join(t.TempDir(), "a")
	if err := publish(a, vol, target, false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "node lease", func() bool {
		nl, _ := readNodeLease(e.pool.Path, testNodeA)
		return nl != nil && nl.ActiveVolumes == 1
	})

	// The per-volume lease is a static claim: once its own heartbeat is
	// stale, the node lease alone keeps the volume in use.
	claim, err := readLease(leasePath(e.pool, "pvc-inbox"))
	if err != nil || claim == nil {
		t.Fatalf("claim = %v, %v", claim, err)
	}
	if err := writeNodeLease(e.pool.Path, &NodeLease{Node: testNodeA, BootID: a.bootID, Heartbeat: e.now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(time.Minute + time.Second)
	b, _ := e.agentNode("node-b")
	wantCodeErr := publish(b, vol, filepath.Join(t.TempDir(), "b"), false)
	if wantCodeErr == nil {
		t.Fatal("node-b took over a volume whose holder renews its node lease")
	}
	if use, err := e.ctrl.inUse(e.pool, "pvc-inbox"); err != nil || !use.writer {
		t.Fatalf("inUse = %+v, %v; want writer", use, err)
	}

	// A live freeze goes through node-a's inbox; the legacy freeze.req is
	// never written.
	e.ctrl.FreezeWait = 2 * time.Second
	inbox := inboxFreezePath(e.pool.Path, testNodeA, "pvc-inbox")
	frozen, err := e.ctrl.withLiveFreezeCtx(context.Background(), e.pool, "pvc-inbox", func(context.Context) error {
		if !ha.has("freeze") {
			t.Error("copy ran before the node froze the volume")
		}
		if _, err := os.Stat(inbox); err != nil {
			t.Errorf("inbox request missing: %v", err)
		}
		if _, err := os.Stat(freezeReqPath(volumeDir(e.pool, "pvc-inbox"))); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("legacy freeze.req written: %v", err)
		}
		return nil
	})
	if err != nil || !frozen {
		t.Fatalf("withLiveFreezeCtx = %v, %v", frozen, err)
	}
	waitFor(t, "thaw", func() bool { return ha.has("thaw") })
	if _, err := os.Stat(inbox); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("inbox request left behind: %v", err)
	}

	// Unpublishing the last volume drops the node lease on the next pass.
	if err := unpublish(a, vol, target); err != nil {
		t.Fatal(err)
	}
	a.kickAgent()
	waitFor(t, "node lease removal", func() bool {
		nl, _ := readNodeLease(e.pool.Path, testNodeA)
		return nl == nil
	})
}

func TestControllerModifyVolumeNotifiesHolderInbox(t *testing.T) {
	e := newEnv(t)
	vol, err := e.create("pvc-attrs", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := e.agentNode(testNodeA)
	if err := publish(a, vol, filepath.Join(t.TempDir(), "a"), false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "node lease", func() bool {
		nl, _ := readNodeLease(e.pool.Path, testNodeA)
		return nl != nil
	})
	if _, err := e.ctrl.ControllerModifyVolume(context.Background(), &csi.ControllerModifyVolumeRequest{
		VolumeId:          vol.GetVolumeId(),
		MutableParameters: map[string]string{ParamTrimInterval: "7m"},
	}); err != nil {
		t.Fatal(err)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := a.get(id)
	// LeaseInterval is an hour, so only the inbox notice can apply it.
	waitFor(t, "attrs reload", func() bool {
		v.mu.Lock()
		defer v.mu.Unlock()
		return v.TrimInterval == 7*time.Minute
	})
	waitFor(t, "inbox notice consumed", func() bool {
		_, err := os.Stat(inboxAttrsPath(e.pool.Path, testNodeA, "pvc-attrs"))
		return errors.Is(err, os.ErrNotExist)
	})
}

func TestCleanOrphanEphemeral(t *testing.T) {
	root := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: root}
	now := time.Now()
	old := now.Add(-2 * time.Hour)
	mk := func(name string, lease *Lease) string {
		t.Helper()
		dir := ephemeralVolumeDir(pool, name)
		if err := mkdirShardParents(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ImageName), []byte("img"), 0o600); err != nil {
			t.Fatal(err)
		}
		if lease != nil {
			if err := writeLease(filepath.Join(dir, LeaseName), lease); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	dead := mk("csi-dead", &Lease{Node: "node-dead", Heartbeat: old})
	alive := mk("csi-alive", &Lease{Node: "node-alive", Heartbeat: old})
	noLease := mk("csi-nolease", nil)
	if err := writeNodeLease(root, &NodeLease{Node: "node-alive", Heartbeat: now}); err != nil {
		t.Fatal(err)
	}
	young := mk("csi-young", &Lease{Node: "node-dead", Heartbeat: old})
	if err := os.Chtimes(young, now, now); err != nil {
		t.Fatal(err)
	}

	n, err := CleanOrphanEphemeral(pool, time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("removed %d, want 2 (dead and lease-less)", n)
	}
	for _, d := range []string{dead, noLease} {
		if _, err := os.Stat(d); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s not removed: %v", d, err)
		}
	}
	for _, d := range []string{alive, young} {
		if _, err := os.Stat(d); err != nil {
			t.Errorf("%s removed: %v", d, err)
		}
	}
}

func TestGCLeaderIsExclusive(t *testing.T) {
	root := t.TempDir()
	release, ok, err := tryGCLeader(root)
	if err != nil || !ok {
		t.Fatalf("first tryGCLeader = %v, %v", ok, err)
	}
	if _, ok2, err := tryGCLeader(root); err != nil || ok2 {
		t.Fatalf("second tryGCLeader while held = %v, %v; want false", ok2, err)
	}
	release()
	release2, ok3, err := tryGCLeader(root)
	if err != nil || !ok3 {
		t.Fatalf("tryGCLeader after release = %v, %v", ok3, err)
	}
	release2()
}

func TestValidNodeName(t *testing.T) {
	for _, ok := range []string{"node-a", "gn-10-243-145-103", "a.b.c", "n1"} {
		if !validNodeName(ok) {
			t.Errorf("validNodeName(%q) = false", ok)
		}
	}
	for _, bad := range []string{"", ".hidden", "-x", "a/b", "a..b", "Node", "a b", "a\x00"} {
		if validNodeName(bad) {
			t.Errorf("validNodeName(%q) = true", bad)
		}
	}
}
