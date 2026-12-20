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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

type fakeNBDHost struct {
	*fakeHost

	nbdMu        sync.Mutex
	nbdAvailErr  error
	reconnectErr error
	nextNBD      int
	nbdDevs      map[string]*fakeNBDEntry
	reconnects   int
	resizes      map[string]int64
	fenced       map[string]bool
	memLimit     int64
	closed       bool
}

type fakeNBDEntry struct {
	image    string
	file     *os.File
	directIO bool
	size     int64
}

func newFakeNBDHost() *fakeNBDHost {
	return &fakeNBDHost{
		fakeHost: newFakeHost(),
		nbdDevs:  make(map[string]*fakeNBDEntry),
		resizes:  make(map[string]int64),
		fenced:   make(map[string]bool),
	}
}

func (h *fakeNBDHost) NBDAvailable() error { return h.nbdAvailErr }

func (h *fakeNBDHost) OpenNBDBacking(path string, readOnly, _ bool) (*os.File, error) {
	return loopdev.OpenBacking(path, readOnly, false)
}

func (h *fakeNBDHost) AttachNBD(f *os.File, opts nbddev.Options) (*nbddev.Device, error) {
	fd, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = syscall.Close(fd)
		return nil, err
	}
	h.nbdMu.Lock()
	idx := h.nextNBD
	h.nextNBD++
	devPath := fmt.Sprintf("/dev/nbd%d", idx)
	h.nbdDevs[devPath] = &fakeNBDEntry{
		image:    f.Name(),
		file:     os.NewFile(uintptr(fd), f.Name()),
		directIO: opts.DirectIO,
		size:     st.Size(),
	}
	h.nbdMu.Unlock()
	return &nbddev.Device{
		Path:        devPath,
		Number:      idx,
		DirectIO:    opts.DirectIO,
		BackingFile: f.Name(),
		Netlink:     true,
	}, nil
}

func (h *fakeNBDHost) ReconnectNBD(devPath string, f *os.File, opts nbddev.Options) (*nbddev.Device, error) {
	h.nbdMu.Lock()
	rErr := h.reconnectErr
	h.nbdMu.Unlock()
	if rErr != nil {
		return nil, rErr
	}
	fd, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		return nil, err
	}
	idx, _ := nbddev.ParseNBDIndex(devPath)
	h.nbdMu.Lock()
	if prev := h.nbdDevs[devPath]; prev != nil && prev.file != nil {
		_ = prev.file.Close()
	}
	h.nbdDevs[devPath] = &fakeNBDEntry{
		image:    f.Name(),
		file:     os.NewFile(uintptr(fd), f.Name()),
		directIO: opts.DirectIO,
	}
	h.reconnects++
	h.nbdMu.Unlock()
	return &nbddev.Device{
		Path:        devPath,
		Number:      idx,
		DirectIO:    opts.DirectIO,
		BackingFile: f.Name(),
		Netlink:     true,
	}, nil
}

func (h *fakeNBDHost) ResizeNBD(devPath string, newSize int64) error {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	e, ok := h.nbdDevs[devPath]
	if !ok {
		return fmt.Errorf("unknown nbd device %s", devPath)
	}
	e.size = newSize
	h.resizes[devPath] = newSize
	return nil
}

func (h *fakeNBDHost) DetachNBD(devPath string) error {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	if e := h.nbdDevs[devPath]; e != nil {
		if e.file != nil {
			_ = e.file.Close()
		}
		delete(h.nbdDevs, devPath)
	}
	return nil
}

func (h *fakeNBDHost) DetachNBDMatching(devPath, image, _ string) error {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	if e := h.nbdDevs[devPath]; e != nil && e.image == image {
		if e.file != nil {
			_ = e.file.Close()
		}
		delete(h.nbdDevs, devPath)
	}
	return nil
}

func (h *fakeNBDHost) NBDMatches(devPath, image string) (bool, error) {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	e := h.nbdDevs[devPath]
	return e != nil && e.image == image, nil
}

func (h *fakeNBDHost) FenceNBD(devPath string) error {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	if h.fenced == nil {
		h.fenced = make(map[string]bool)
	}
	h.fenced[devPath] = true
	return nil
}

func (h *fakeNBDHost) SetNBDCoalesceMemoryLimit(limitBytes int64) {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	h.memLimit = limitBytes
}

func (h *fakeNBDHost) CloseNBD() {
	h.nbdMu.Lock()
	defer h.nbdMu.Unlock()
	h.closed = true
	for _, e := range h.nbdDevs {
		if e.file != nil {
			_ = e.file.Close()
			e.file = nil
		}
	}
}

func (h *fakeNBDHost) MountFS(dev, target, fsType string, opts []string) error {
	if nbddev.IsNBDDevicePath(dev) {
		h.nbdMu.Lock()
		_, ok := h.nbdDevs[dev]
		h.nbdMu.Unlock()
		if !ok {
			return fmt.Errorf("no nbd device %s", dev)
		}
		h.mu.Lock()
		h.mounts[target] = dev
		h.mu.Unlock()
		return nil
	}
	return h.fakeHost.MountFS(dev, target, fsType, opts)
}

func TestParseIOBackendAndParams(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    IOBackend
		wantErr bool
	}{
		{"", IOBackendLoop, false},
		{string(IOBackendLoop), IOBackendLoop, false},
		{string(IOBackendNBD), IOBackendNBD, false},
		{"NBD", IOBackendNBD, false},
		{string(IOBackendAuto), IOBackendAuto, false},
		{"invalid", "", true},
	} {
		got, err := ParseIOBackend(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseIOBackend(%q) err=%v wantErr=%v", tc.raw, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseIOBackend(%q) = %q want %q", tc.raw, got, tc.want)
		}
	}

	vp, err := ParseVolumeParams(map[string]string{
		ParamPool:      testPoolShared,
		ParamIOBackend: string(IOBackendNBD),
		ParamDirectIO:  string(loopdev.DirectIORequired),
	})
	if err != nil {
		t.Fatalf("ParseVolumeParams: %v", err)
	}
	if vp.IOBackend != IOBackendNBD {
		t.Fatalf("IOBackend = %q want %q", vp.IOBackend, IOBackendNBD)
	}
	ctx := vp.Context()
	if ctx[ParamIOBackend] != string(IOBackendNBD) {
		t.Fatalf("Context[ioBackend] = %q want %q", ctx[ParamIOBackend], IOBackendNBD)
	}
}

func TestNodeNBDPublishExpandRecoverUnpublish(t *testing.T) {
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
	createResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-vol",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{rwCap},
		Parameters: map[string]string{
			ParamPool:      testPoolShared,
			ParamIOBackend: string(IOBackendNBD),
			ParamDirectIO:  string(loopdev.DirectIORequired),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	vol := createResp.GetVolume()

	stateDir := filepath.Join(t.TempDir(), "state")
	target := filepath.Join(t.TempDir(), "target")
	host := newFakeNBDHost()
	node := &NodeServer{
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
	if err := node.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Publish filesystem volume via NBD backend.
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: rwCap,
		VolumeContext:    vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume: %v", err)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := node.get(id)
	if v == nil || v.Backend != IOBackendNBD || !nbddev.IsNBDDevicePath(v.Device) || !v.DirectIO {
		t.Fatalf("unexpected nodeVolume: %+v", v)
	}

	// Online expand: ControllerExpandVolume + NodeExpandVolume calls ResizeNBD.
	newSize := 2 * MinVolumeSize
	if _, err := ctrl.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId:      vol.GetVolumeId(),
		CapacityRange: &csi.CapacityRange{RequiredBytes: newSize},
	}); err != nil {
		t.Fatalf("ControllerExpandVolume: %v", err)
	}
	if _, err := node.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		VolumePath:       target,
		CapacityRange:    &csi.CapacityRange{RequiredBytes: newSize},
		VolumeCapability: rwCap,
	}); err != nil {
		t.Fatalf("NodeExpandVolume: %v", err)
	}
	if got := host.resizes[v.Device]; got != newSize {
		t.Fatalf("ResizeNBD size = %d want %d", got, newSize)
	}

	// Simulate node plugin restart: Close() pauses NBD without disconnecting;
	// new NodeServer.Start() calls ReconnectNBD on recovery!
	node.Close()
	if !host.closed {
		t.Fatal("expected CloseNBD called on NodeServer.Close")
	}

	node2 := &NodeServer{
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
	if err := node2.Start(ctx); err != nil {
		t.Fatalf("Start node2: %v", err)
	}
	defer node2.Close()
	if host.reconnects != 1 {
		t.Fatalf("expected 1 NBD reconnect on recovery, got %d", host.reconnects)
	}

	// Unpublish disconnects NBD and frees OFD lock.
	if _, err := node2.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   vol.GetVolumeId(),
		TargetPath: target,
	}); err != nil {
		t.Fatalf("NodeUnpublishVolume: %v", err)
	}
	host.nbdMu.Lock()
	remaining := len(host.nbdDevs)
	host.nbdMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 NBD devices after unpublish, got %d", remaining)
	}
}

func TestNodeNBDBlockVolumeLifecycle(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: poolDir}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &ControllerServer{
		Pools:              pools,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	blkCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	createResp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
		Name:               "nbd-blk",
		CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
		VolumeCapabilities: []*csi.VolumeCapability{blkCap},
		Parameters: map[string]string{
			ParamPool:       testPoolShared,
			ParamVolumeMode: string(VolModeBlock),
			ParamIOBackend:  string(IOBackendNBD),
			ParamDirectIO:   string(loopdev.DirectIORequired),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	vol := createResp.GetVolume()
	host := newFakeNBDHost()
	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		Host:               host,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	target := filepath.Join(t.TempDir(), "blk-target")
	if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         vol.GetVolumeId(),
		TargetPath:       target,
		VolumeCapability: blkCap,
		VolumeContext:    vol.GetVolumeContext(),
	}); err != nil {
		t.Fatalf("NodePublishVolume block: %v", err)
	}
	id, _ := ParseVolumeID(vol.GetVolumeId())
	v := node.get(id)
	if v == nil || v.Backend != IOBackendNBD || v.Mode != ModeBlock || !nbddev.IsNBDDevicePath(v.Device) {
		t.Fatalf("unexpected block nodeVolume: %+v", v)
	}
	if _, err := node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   vol.GetVolumeId(),
		TargetPath: target,
	}); err != nil {
		t.Fatalf("NodeUnpublishVolume block: %v", err)
	}
}
