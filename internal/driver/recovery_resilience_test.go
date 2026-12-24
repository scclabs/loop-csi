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
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

type blockingThawNBDHost struct {
	*fakeNBDHost
	thawStarted chan struct{}
	thawRelease chan struct{}
	thawOnce    sync.Once
}

func newBlockingThawNBDHost() *blockingThawNBDHost {
	return &blockingThawNBDHost{
		fakeNBDHost: newFakeNBDHost(),
		thawStarted: make(chan struct{}),
		thawRelease: make(chan struct{}),
	}
}

func (h *blockingThawNBDHost) Thaw(_ string) error {
	h.thawOnce.Do(func() { close(h.thawStarted) })
	<-h.thawRelease
	return nil
}

// TestRecoveryDoesNotBlockOnHungFITHAW verifies that a stalled defensive
// FITHAW ioctl during node restart recovery (e.g. in-flight NBD writes waiting
// on nbd_xmit_timeout) cannot block NodeServer.Start() or starve lease renewal.
func TestRecoveryDoesNotBlockOnHungFITHAW(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-hung-thaw",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamIOBackend: string(IOBackendNBD),
			ParamDirectIO:  string(loopdev.DirectIORequired),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	target := filepath.Join(t.TempDir(), "target")
	host := newFakeNBDHost()
	node1 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := node1.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         resp.GetVolume().GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    resp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	node1.Close()

	// Create stale freeze ack/req files to confirm clearStaleFreezeFiles still
	// runs synchronously even while FITHAW executes asynchronously.
	volDir := volumeDir(pool, "nbd-hung-thaw")
	if err := os.WriteFile(freezeAckPath(volDir), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Restart with a host whose Thaw() blocks until test cleanup.
	hungHost := newBlockingThawNBDHost()
	hungHost.fakeNBDHost = host
	defer close(hungHost.thawRelease)

	node2 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               hungHost,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	startDone := make(chan error, 1)
	go func() {
		startDone <- node2.Start(ctx)
	}()
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("node2.Start failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NodeServer.Start() blocked on stalled defensive FITHAW")
	}
	defer node2.Close()

	if _, err := os.Stat(freezeAckPath(volDir)); !os.IsNotExist(err) {
		t.Fatalf("expected stale freeze.ack removed synchronously, stat err=%v", err)
	}
	select {
	case <-hungHost.thawStarted:
	case <-time.After(time.Second):
		t.Fatal("background recovery Thaw was not invoked")
	}
}

// TestRecoveryAgentKickDoesNotFalseSelfFence reproduces the multi-volume
// restart race where an aged (but still valid, < LeaseTTL) pre-restart
// NodeLease combined with back-to-back recovery agentKick signals previously
// triggered an immediate false self-fence before the first healthy lease
// renewal finished.
func TestRecoveryAgentKickDoesNotFalseSelfFence(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()

	stateDir := filepath.Join(t.TempDir(), "state")
	host := newFakeNBDHost()
	node1 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      10 * time.Second,
		LeaseTTL:           90 * time.Second,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	volIDs := make([]VolumeID, 0, 2)
	for _, name := range []string{"nbd-rec-1", "nbd-rec-2"} {
		resp, cErr := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               name,
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			Parameters: map[string]string{
				ParamPool:      testPoolShared,
				ParamIOBackend: string(IOBackendNBD),
			},
		})
		if cErr != nil {
			t.Fatal(cErr)
		}
		if _, pErr := node1.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId:         resp.GetVolume().GetVolumeId(),
			TargetPath:       filepath.Join(t.TempDir(), name),
			VolumeCapability: rwCap,
			VolumeContext:    resp.GetVolume().GetVolumeContext(),
		}); pErr != nil {
			t.Fatal(pErr)
		}
		id, _ := ParseVolumeID(resp.GetVolume().GetVolumeId())
		volIDs = append(volIDs, id)
	}
	// Ensure node1's initial node lease has been written before stopping it.
	nlPath := nodeLeasePath(poolDir, testNodeA)
	waitLeaseWritten(t, nlPath)
	node1.Close()

	// Age both the JSON heartbeat and mtime of the on-disk NodeLease to 75s
	// ago: past selfFenceThreshold (~66s) but strictly below LeaseTTL (90s),
	// matching a slow pod restart on healthy shared storage.
	ageNodeLease(t, poolDir, testNodeA, 75*time.Second)

	node2 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      10 * time.Second,
		LeaseTTL:           90 * time.Second,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node2.Start(ctx); err != nil {
		t.Fatalf("node2.Start: %v", err)
	}
	defer node2.Close()

	// Fire additional kicks immediately after Start to stress the renewInFlight
	// collision path.
	for range 5 {
		node2.kickAgent()
	}

	// Wait until the healthy NodeLease is refreshed on disk.
	deadline := time.Now().Add(2 * time.Second)
	refreshed := false
	for time.Now().Before(deadline) {
		if st, sErr := os.Stat(nlPath); sErr == nil && time.Since(st.ModTime()) < 5*time.Second {
			refreshed = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !refreshed {
		t.Fatal("expected NodeLease to be renewed after recovery")
	}

	for _, id := range volIDs {
		v := node2.get(id)
		if v == nil {
			t.Fatalf("missing recovered volume %s", id)
		}
		if v.selfFenced.Load() {
			t.Fatalf("volume %s was falsely self-fenced during healthy restart recovery", id)
		}
	}
}

// TestRecoveryRealLeaseFailureStillSelfFencesImmediately ensures that a real
// lease write failure during recovery still triggers immediate self-fencing
// without waiting for recoveryRenewGrace.
func TestRecoveryRealLeaseFailureStillSelfFencesImmediately(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	runner := &fakeRunner{t: t}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-real-fail",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamIOBackend: string(IOBackendNBD),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	host := newFakeNBDHost()
	node1 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      10 * time.Second,
		LeaseTTL:           90 * time.Second,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := node1.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         resp.GetVolume().GetVolumeId(),
		TargetPath:       filepath.Join(t.TempDir(), "t"),
		VolumeCapability: rwCap,
		VolumeContext:    resp.GetVolume().GetVolumeContext(),
	}); err != nil {
		t.Fatal(err)
	}
	nlPath := nodeLeasePath(poolDir, testNodeA)
	waitLeaseWritten(t, nlPath)
	node1.Close()

	ageNodeLease(t, poolDir, testNodeA, 75*time.Second)
	// Make .nodes read-only so writeNodeLease fails immediately.
	if err := os.Chmod(nodesDir(poolDir), 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(nodesDir(poolDir), 0o755) })

	node2 := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           stateDir,
		Host:               host,
		Runner:             runner,
		LeaseInterval:      10 * time.Second,
		LeaseTTL:           90 * time.Second,
		FreezePollInterval: time.Hour,
		SelfFence:          true,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node2.Start(ctx); err != nil {
		t.Fatalf("node2.Start: %v", err)
	}
	defer node2.Close()

	id, _ := ParseVolumeID(resp.GetVolume().GetVolumeId())
	v := node2.get(id)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if v != nil && v.selfFenced.Load() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("expected volume to self-fence immediately when recovery lease renewal fails")
}

func waitLeaseWritten(t *testing.T, nlPath string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(nlPath); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for node lease %s to be written", nlPath)
}

func ageNodeLease(t *testing.T, poolDir, nodeID string, age time.Duration) {
	t.Helper()
	nlPath := nodeLeasePath(poolDir, nodeID)
	nl, _, err := readNodeLeaseWithMtime(poolDir, nodeID)
	if err != nil || nl == nil {
		t.Fatalf("readNodeLeaseWithMtime: (%+v, %v)", nl, err)
	}
	aged := time.Now().Add(-age)
	nl.Heartbeat = aged
	if err := writeNodeLease(poolDir, nl); err != nil {
		t.Fatalf("writeNodeLease: %v", err)
	}
	if err := os.Chtimes(nlPath, aged, aged); err != nil {
		t.Fatalf("chtimes node lease: %v", err)
	}
}
