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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

func makeVolumeIDs(n int) []string {
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("vast/pvc-%06d-volume-data", i)
	}
	return ids
}

func makeSnapshotIDs(n int) []string {
	ids := make([]string, n)
	for i := range n {
		if i%2 == 0 {
			ids[i] = fmt.Sprintf("vast/snap/snapshot-%06d", i)
		} else {
			ids[i] = fmt.Sprintf("vast/snapdir/pvc-%06d/snapshot-%06d", i, i)
		}
	}
	return ids
}

func BenchmarkVolLock_100(b *testing.B)   { benchmarkVolLock(b, 100) }
func BenchmarkVolLock_10000(b *testing.B) { benchmarkVolLock(b, 10000) }

func benchmarkVolLock(b *testing.B, count int) {
	ids := makeVolumeIDs(count)
	var lm stripedMutex
	var idx atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := int(idx.Add(1) % uint64(count))
			tok := lm.lock(ids[i])
			lm.unlock(tok)
		}
	})
}

func BenchmarkValidateAndParseIDs_100(b *testing.B)   { benchmarkValidateAndParseIDs(b, 100) }
func BenchmarkValidateAndParseIDs_10000(b *testing.B) { benchmarkValidateAndParseIDs(b, 10000) }

func benchmarkValidateAndParseIDs(b *testing.B, count int) {
	vids := makeVolumeIDs(count)
	sids := makeSnapshotIDs(count)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for i := range count {
			if _, err := ParseVolumeID(vids[i]); err != nil {
				b.Fatal(err)
			}
			if _, err := ParseSnapshotID(sids[i]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkParseMountInfo_1000Lines(b *testing.B) {
	var buf bytes.Buffer
	for i := range 999 {
		fmt.Fprintf(&buf, "%d 22 7:%d / /var/lib/kubelet/pods/pod-%04d/volumes/kubernetes.io~csi/pvc-%04d/mount rw,noatime shared:5 - ext4 /dev/loop%d rw,errors=remount-ro\n",
			100+i, i%256, i, i, i%256)
	}
	const target = "/var/lib/kubelet/plugins/loop.csi.scclabs.dev/mounts/vast_pvc-target"
	fmt.Fprintf(&buf, "2000 22 7:99 / %s rw,noatime shared:5 - ext4 /dev/loop99 rw,errors=remount-ro\n", target)
	data := buf.Bytes()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		st, err := parseMountInfo(bytes.NewReader(data), target)
		if err != nil || !st.Mounted {
			b.Fatalf("parseMountInfo = %+v, %v", st, err)
		}
	}
}

func BenchmarkReadSuperblock(b *testing.B) {
	p := filepath.Join(b.TempDir(), ImageName)
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	if err := f.Truncate(4096); err != nil {
		b.Fatal(err)
	}
	_ = f.Close()
	// Write valid magic + block size in superblock.
	buf := make([]byte, sbOffset+sbSize)
	buf[sbOffset+offMagic] = 0x53
	buf[sbOffset+offMagic+1] = 0xEF
	buf[sbOffset+offLogBlockSize] = 2
	buf[sbOffset+offBlocksCountLo+2] = 1
	if err := os.WriteFile(p, buf, 0o600); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := readSuperblock(p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSparseCopy_64MiB(b *testing.B) {
	dir := b.TempDir()
	src := filepath.Join(dir, "src.img")
	f, err := os.Create(src)
	if err != nil {
		b.Fatal(err)
	}
	const size = 64 << 20
	if err := f.Truncate(size); err != nil {
		b.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("superblock-data"), 1024); err != nil {
		b.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("tail-data"), size-16); err != nil {
		b.Fatal(err)
	}
	_ = f.Close()
	dst := filepath.Join(dir, "dst.img")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := copyImageWithContext(context.Background(), src, dst, "", StrategyCopy, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNodePublishStatsUnpublish_100Volumes(b *testing.B) {
	pool := Pool{Name: testPoolShared, Path: b.TempDir()}
	pools, _ := NewPools([]Pool{pool})
	runner := &benchRunner{}
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             runner,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	const nVols = 100
	vols := make([]*csi.Volume, nVols)
	targets := make([]string, nVols)
	targetRoot := b.TempDir()
	ctx := context.Background()
	for i := range nVols {
		name := fmt.Sprintf("pvc-%04d", i)
		resp, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               name,
			CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
			VolumeCapabilities: []*csi.VolumeCapability{rwCap},
			Parameters:         map[string]string{ParamPool: testPoolShared},
		})
		if err != nil {
			b.Fatal(err)
		}
		vols[i] = resp.GetVolume()
		targets[i] = filepath.Join(targetRoot, name)
	}

	h := newBenchHost()
	node := &NodeServer{
		NodeID:             testNodeA,
		Pools:              pools,
		StateDir:           filepath.Join(b.TempDir(), "state"),
		Host:               h,
		Runner:             runner,
		LeaseInterval:      time.Hour,
		LeaseTTL:           DefaultLeaseTTL,
		FreezePollInterval: time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(ctx); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(node.Close)

	b.ReportAllocs()
	b.ResetTimer()
	procs := runtime.GOMAXPROCS(0)
	var nextWorker atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		w := int(nextWorker.Add(1) - 1)
		step := 0
		for pb.Next() {
			i := (w + step*procs) % nVols
			step++
			vol := vols[i]
			tpath := targets[i]
			if _, err := node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
				VolumeId:         vol.GetVolumeId(),
				TargetPath:       tpath,
				VolumeCapability: rwCap,
				VolumeContext:    vol.GetVolumeContext(),
			}); err != nil {
				b.Fatal(err)
			}
			if _, err := node.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{
				VolumeId:   vol.GetVolumeId(),
				VolumePath: tpath,
			}); err != nil {
				b.Fatal(err)
			}
			if _, err := node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
				VolumeId:   vol.GetVolumeId(),
				TargetPath: tpath,
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

type benchRunner struct{}

func (benchRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	if name == "mkfs.ext4" {
		path := args[len(args)-1]
		st, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sbSize)
		blocks := uint64(st.Size() / 4096)
		buf[offBlocksCountLo] = byte(blocks)
		buf[offBlocksCountLo+1] = byte(blocks >> 8)
		buf[offBlocksCountLo+2] = byte(blocks >> 16)
		buf[offBlocksCountLo+3] = byte(blocks >> 24)
		buf[offLogBlockSize] = 2
		buf[offMagic] = 0x53
		buf[offMagic+1] = 0xEF
		buf[offState] = 1
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		_, werr := f.WriteAt(buf, sbOffset)
		_ = f.Close()
		return nil, werr
	}
	return nil, nil
}

type benchHost struct {
	mu       sync.Mutex
	next     int
	loops    map[string]*fakeLoop
	mounts   map[string]string
	readOnly map[string]bool
}

func newBenchHost() *benchHost {
	return &benchHost{
		loops:    make(map[string]*fakeLoop),
		mounts:   make(map[string]string),
		readOnly: make(map[string]bool),
	}
}

func (h *benchHost) OpenBacking(path string, readOnly, _ bool) (*os.File, error) {
	return loopdev.OpenBacking(path, readOnly, false)
}

type benchLoopHandle struct {
	h   *benchHost
	dev string
}

func (l benchLoopHandle) Close() error {
	l.h.mu.Lock()
	defer l.h.mu.Unlock()
	l.h.release(l.dev)
	return nil
}

func (h *benchHost) release(dev string) {
	lp := h.loops[dev]
	if lp == nil {
		return
	}
	lp.held--
	if lp.held <= 0 && !lp.keep {
		_ = lp.file.Close()
		delete(h.loops, dev)
	}
}

func (h *benchHost) Attach(f *os.File, opts loopdev.Options) (*loopdev.Device, io.Closer, error) {
	fd, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		return nil, nil, err
	}
	h.mu.Lock()
	dev := fmt.Sprintf("/dev/loop%d", h.next)
	h.next++
	h.loops[dev] = &fakeLoop{image: f.Name(), file: os.NewFile(uintptr(fd), f.Name()), held: 1, keep: opts.KeepBound}
	h.mu.Unlock()
	return &loopdev.Device{Path: dev, DirectIO: opts.DirectIO != loopdev.DirectIOOff, BackingFile: f.Name()}, benchLoopHandle{h, dev}, nil
}

func (h *benchHost) FindLoops(image string) ([]loopdev.Device, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []loopdev.Device
	for dev, lp := range h.loops {
		if lp.image == image {
			out = append(out, loopdev.Device{Path: dev, BackingFile: image})
		}
	}
	return out, nil
}

func (h *benchHost) LoopMatches(dev, image string) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	lp := h.loops[dev]
	return lp != nil && lp.image == image, nil
}

func (h *benchHost) Detach(dev string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if lp := h.loops[dev]; lp != nil {
		_ = lp.file.Close()
		delete(h.loops, dev)
	}
	return nil
}

func (h *benchHost) SetCapacity(string) error { return nil }

func (h *benchHost) MountFS(dev, target, _ string, _ []string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	lp := h.loops[dev]
	if lp == nil {
		return fmt.Errorf("no device %s", dev)
	}
	lp.held++
	h.mounts[target] = dev
	return nil
}

func (h *benchHost) BindMount(source, target string, readOnly bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.mounts[target] = source
	h.readOnly[target] = readOnly
	return nil
}

func (h *benchHost) BindMountFile(source, target string, readOnly bool) error {
	return h.BindMount(source, target, readOnly)
}

func (h *benchHost) Unmount(target string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	src, ok := h.mounts[target]
	if !ok {
		return nil
	}
	delete(h.mounts, target)
	delete(h.readOnly, target)
	if strings.HasPrefix(src, "/dev/loop") {
		h.release(src)
	}
	return nil
}

func (h *benchHost) MountState(path string) (MountState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.mounts[path]
	return MountState{Mounted: ok, ReadOnly: h.readOnly[path]}, nil
}

func (h *benchHost) Freeze(string) error                 { return nil }
func (h *benchHost) Thaw(string) error                   { return nil }
func (h *benchHost) Trim(string, uint64) (uint64, error) { return 0, nil }
func (h *benchHost) Statfs(string) (Usage, error) {
	return Usage{TotalBytes: 100, UsedBytes: 40, AvailableBytes: 60, TotalInodes: 10, UsedInodes: 1, FreeInodes: 9}, nil
}

func BenchmarkControllerCreateDelete_100Volumes(b *testing.B) {
	pool := Pool{Name: testPoolShared, Path: b.TempDir()}
	pools, _ := NewPools([]Pool{pool})
	ctrl := &ControllerServer{
		Pools:              pools,
		Runner:             &benchRunner{},
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	ctx := context.Background()
	const nVols = 100
	names := make([]string, nVols)
	volIDs := make([]string, nVols)
	for i := range nVols {
		names[i] = fmt.Sprintf("pvc-ctrl-%04d", i)
		volIDs[i] = testPoolShared + "/" + names[i]
	}

	b.ReportAllocs()
	b.ResetTimer()
	procs := runtime.GOMAXPROCS(0)
	var nextWorker atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		w := int(nextWorker.Add(1) - 1)
		step := 0
		for pb.Next() {
			i := (w + step*procs) % nVols
			step++
			if _, err := ctrl.CreateVolume(ctx, &csi.CreateVolumeRequest{
				Name:               names[i],
				CapacityRange:      &csi.CapacityRange{RequiredBytes: MinVolumeSize},
				VolumeCapabilities: []*csi.VolumeCapability{rwCap},
				Parameters:         map[string]string{ParamPool: testPoolShared},
			}); err != nil {
				b.Fatal(err)
			}
			if _, err := ctrl.DeleteVolume(ctx, &csi.DeleteVolumeRequest{
				VolumeId: volIDs[i],
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
