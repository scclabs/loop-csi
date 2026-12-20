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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
)

const (
	nfNodeB       = "node-b"
	nfPodUID      = "11111111-2222-3333-4444-555555555555"
	nfDriverName  = "custom.csi.node.dev"
	nfEphID       = "csi-ephemeral-0123456789abcdef"
	nfSecKey      = "encryptionKey"
	nfBadMountOpt = "errors=panic"
	nfBlkVol      = "pvc-blk"
	nfXFSVol      = "pvc-xfs"
	nfQoSVol      = "pvc-qos"
	nfEncVol      = "pvc-enc"
	nfEncBlkVol   = "pvc-enc-blk"
	nfEncXFSVol   = "pvc-enc-xfs"
	nfTrimInt     = "15ms"
)

type featureHost struct {
	*fakeHost

	fmu          sync.Mutex
	featureCalls []string
	trimHook     func(path string, minLen uint64) (uint64, error)
	onEvent      func(ev string)
	cryptRef     func(mapperDev string) string
	mountErr     error
}

func newFeatureHost() *featureHost {
	return &featureHost{fakeHost: newFakeHost()}
}

func (h *featureHost) addFeatureCall(s string) {
	h.fmu.Lock()
	h.featureCalls = append(h.featureCalls, s)
	cb := h.onEvent
	h.fmu.Unlock()
	if cb != nil {
		cb(s)
	}
}

func (h *featureHost) hasFeatureCall(substr string) bool {
	h.fmu.Lock()
	defer h.fmu.Unlock()
	return slices.ContainsFunc(h.featureCalls, func(c string) bool {
		return strings.Contains(c, substr)
	})
}

func (h *featureHost) MountFS(dev, target, fsType string, options []string) error {
	h.fmu.Lock()
	mountErr := h.mountErr
	h.fmu.Unlock()
	if mountErr != nil {
		return mountErr
	}
	ft, err := ParseFSType(fsType)
	if err != nil {
		return err
	}
	h.mu.Lock()
	lp := h.loops[dev]
	if lp != nil {
		lp.held++
		h.mounts[target] = dev
		h.mu.Unlock()
		h.addFeatureCall(fmt.Sprintf("mountfs %s %s %s", ft, dev, strings.Join(options, ",")))
		return nil
	}
	h.mu.Unlock()

	if h.cryptRef != nil && h.cryptRef(dev) != "" {
		h.mu.Lock()
		h.mounts[target] = dev
		h.mu.Unlock()
		h.addFeatureCall(fmt.Sprintf("mountfs %s %s %s", ft, dev, strings.Join(options, ",")))
		return nil
	}
	return fmt.Errorf("no device %s", dev)
}

func (h *featureHost) BindMountFile(source, target string, readOnly bool) error {
	if source == "" || target == "" {
		return fmt.Errorf("empty bind source or target")
	}
	if st, err := os.Lstat(target); err == nil && st.IsDir() {
		return fmt.Errorf("bind target %s is a directory", target)
	}
	h.mu.Lock()
	h.mounts[target] = source
	h.readOnly[target] = readOnly
	h.mu.Unlock()
	h.addFeatureCall(fmt.Sprintf("bindfile %s ro=%v", source, readOnly))
	return nil
}

func (h *featureHost) Unmount(target string) error {
	h.addFeatureCall("unmount " + target)
	return h.fakeHost.Unmount(target)
}

func (h *featureHost) Detach(dev string) error {
	h.addFeatureCall("detach " + dev)
	return h.fakeHost.Detach(dev)
}

func (h *featureHost) Trim(path string, minLen uint64) (uint64, error) {
	h.fmu.Lock()
	hook := h.trimHook
	h.fmu.Unlock()
	if hook != nil {
		return hook(path, minLen)
	}
	return h.fakeHost.Trim(path, minLen)
}

func (h *featureHost) holdLoop(dev string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if lp := h.loops[dev]; lp != nil {
		lp.held++
	}
}

func (h *featureHost) releaseLoop(dev string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.release(dev)
}

type fakeCrypt struct {
	mu          sync.Mutex
	host        *featureHost
	formatted   map[string]bool
	passphrases map[string]string
	opened      map[string]string // mapperName -> loopPath
	calls       []string
	openErr     error
	closeErr    error
	onEvent     func(ev string)
}

func newFakeCrypt() *fakeCrypt {
	return &fakeCrypt{
		formatted:   map[string]bool{},
		passphrases: map[string]string{},
		opened:      map[string]string{},
	}
}

func (c *fakeCrypt) record(op string) {
	c.mu.Lock()
	c.calls = append(c.calls, op)
	cb := c.onEvent
	c.mu.Unlock()
	if cb != nil {
		cb(op)
	}
}

func (c *fakeCrypt) hasCall(prefix string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.calls, func(s string) bool {
		return strings.HasPrefix(s, prefix)
	})
}

func (c *fakeCrypt) MapperName(id VolumeID) string {
	return mapperNameForVolume(id)
}

func (c *fakeCrypt) DevicePath(mapperName string) string {
	return mapperDevicePath(mapperName)
}

func (c *fakeCrypt) loopForDevice(dev string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, loopDev := range c.opened {
		if mapperDevicePath(name) == dev {
			return loopDev
		}
	}
	return ""
}

func (c *fakeCrypt) IsLuks(_ context.Context, devPath string) (bool, error) {
	c.record("isluks " + devPath)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.formatted[devPath], nil
}

func (c *fakeCrypt) Format(_ context.Context, devPath string, passphrase []byte) error {
	if len(passphrase) == 0 {
		return errors.New("passphrase empty")
	}
	c.record("format " + devPath)
	c.mu.Lock()
	c.formatted[devPath] = true
	if c.passphrases == nil {
		c.passphrases = map[string]string{}
	}
	c.passphrases[devPath] = string(passphrase)
	c.mu.Unlock()
	return nil
}

func (c *fakeCrypt) Open(_ context.Context, devPath, mapperName string, passphrase []byte, readOnly bool) (string, error) {
	if len(passphrase) == 0 {
		return "", errors.New("passphrase empty")
	}
	if readOnly {
		c.record("open-ro " + devPath + " " + mapperName)
	} else {
		c.record("open " + devPath + " " + mapperName)
	}
	c.mu.Lock()
	if c.openErr != nil {
		err := c.openErr
		c.mu.Unlock()
		return "", err
	}
	if !c.formatted[devPath] {
		c.mu.Unlock()
		return "", fmt.Errorf("%s is not a LUKS device", devPath)
	}
	if want, ok := c.passphrases[devPath]; ok && want != string(passphrase) {
		c.mu.Unlock()
		return "", errors.New("wrong passphrase")
	}
	if c.passphrases == nil {
		c.passphrases = map[string]string{}
	}
	c.passphrases[devPath] = string(passphrase)
	c.opened[mapperName] = devPath
	host := c.host
	c.mu.Unlock()
	if host != nil {
		host.holdLoop(devPath)
	}
	return mapperDevicePath(mapperName), nil
}

func (c *fakeCrypt) VerifyPassphrase(_ context.Context, devPath string, passphrase []byte) error {
	if len(passphrase) == 0 {
		return errors.New("passphrase empty")
	}
	c.record("verify " + devPath)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.formatted[devPath] {
		return fmt.Errorf("%s is not a LUKS device", devPath)
	}
	if want, ok := c.passphrases[devPath]; ok && want != string(passphrase) {
		return errors.New("wrong passphrase")
	}
	return nil
}

func (c *fakeCrypt) Close(_ context.Context, mapperName string) error {
	c.record("close " + mapperName)
	c.mu.Lock()
	if c.closeErr != nil {
		err := c.closeErr
		c.mu.Unlock()
		return err
	}
	devPath := c.opened[mapperName]
	delete(c.opened, mapperName)
	host := c.host
	c.mu.Unlock()
	if host != nil && devPath != "" {
		host.releaseLoop(devPath)
	}
	return nil
}

func (c *fakeCrypt) Resize(_ context.Context, mapperName string) error {
	c.record("resize " + mapperName)
	return nil
}

func (c *fakeCrypt) IsOpen(mapperName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opened[mapperName] != ""
}

type fakeQoS struct {
	mu      sync.Mutex
	applied map[string]QoSLimits
	calls   []string
	err     error
	onEvent func(ev string)
}

func newFakeQoS() *fakeQoS {
	return &fakeQoS{applied: map[string]QoSLimits{}}
}

func (q *fakeQoS) record(op string) {
	q.mu.Lock()
	q.calls = append(q.calls, op)
	cb := q.onEvent
	q.mu.Unlock()
	if cb != nil {
		cb(op)
	}
}

func (q *fakeQoS) Apply(podUID, devPath string, limits QoSLimits) error {
	q.record(fmt.Sprintf("apply %s %s ri=%d wi=%d rb=%d wb=%d", podUID, devPath, limits.ReadIOPS, limits.WriteIOPS, limits.ReadBPS, limits.WriteBPS))
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.err != nil {
		return q.err
	}
	q.applied[podUID+"|"+devPath] = limits
	return nil
}

func (q *fakeQoS) Clear(podUID, devPath string) error {
	q.record("clear " + podUID + " " + devPath)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.err != nil {
		return q.err
	}
	delete(q.applied, podUID+"|"+devPath)
	return nil
}

func (q *fakeQoS) currentLoop() (QoSLimits, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	v, ok := q.applied[nfPodUID+"|"+testLoopDev]
	return v, ok
}

type featureRunner struct {
	t      *testing.T
	mu     sync.Mutex
	calls  []string
	devSBs map[string]Superblock
	devSzs map[string]int64
}

func newFeatureRunner(t *testing.T) *featureRunner {
	t.Helper()
	return &featureRunner{
		t:      t,
		devSBs: map[string]Superblock{},
		devSzs: map[string]int64{},
	}
}

func (r *featureRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	call := name + " " + strings.Join(args, " ")
	r.mu.Lock()
	r.calls = append(r.calls, call)
	r.mu.Unlock()

	if len(args) > 0 {
		target := args[len(args)-1]
		if strings.HasPrefix(target, "/dev/mapper/") {
			r.recordMapperFormat(name, args, target)
			return nil, nil
		}
		switch name {
		case cmdMkfsExt4:
			st, err := os.Stat(target)
			if err != nil {
				return nil, err
			}
			mmp := slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, "mmp") })
			fakeSuperblock(r.t, target, st.Size(), mmp, false)
		case cmdMkfsXFS:
			st, err := os.Stat(target)
			if err != nil {
				return nil, err
			}
			fakeXFSSuperblock(r.t, target, 4096, uint64(st.Size()/4096))
		}
	}
	return nil, nil
}

func (r *featureRunner) recordMapperFormat(name string, args []string, target string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sz := r.devSzs[target]
	if sz == 0 {
		sz = MinVolumeSize
	}
	switch name {
	case cmdMkfsExt4:
		mmp := slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, "mmp") })
		r.devSBs[target] = Superblock{
			FSType:      FSTypeExt4,
			BlockSize:   4096,
			BlocksCount: uint64(sz / 4096),
			MMP:         mmp,
		}
	case cmdMkfsXFS:
		r.devSBs[target] = Superblock{
			FSType:      FSTypeXFS,
			BlockSize:   4096,
			BlocksCount: uint64(sz / 4096),
		}
	}
}

func (r *featureRunner) ran(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.calls {
		if strings.HasPrefix(c, name+" ") {
			n++
		}
	}
	return n
}

func (r *featureRunner) hasExact(call string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.calls, call)
}

func (r *featureRunner) allHaveTerminator() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.calls {
		if !strings.Contains(c, " -- ") {
			return false
		}
	}
	return true
}

func (r *featureRunner) readDevSB(devPath string) (Superblock, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sb, ok := r.devSBs[devPath]
	if !ok {
		return Superblock{}, errUnrecognizedFS
	}
	return sb, nil
}

func (r *featureRunner) readDevSz(devPath string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sz, ok := r.devSzs[devPath]
	if !ok {
		return 0, os.ErrNotExist
	}
	return sz, nil
}

type nodeTestEnv struct {
	t      *testing.T
	pool   Pool
	pools  Pools
	runner *featureRunner
	nowMu  sync.Mutex
	now    time.Time
}

func (e *nodeTestEnv) clockNow() time.Time {
	e.nowMu.Lock()
	defer e.nowMu.Unlock()
	return e.now
}

func (e *nodeTestEnv) advance(d time.Duration) {
	e.nowMu.Lock()
	e.now = e.now.Add(d)
	e.nowMu.Unlock()
}

func newNodeTestEnv(t *testing.T) *nodeTestEnv {
	t.Helper()
	pool := Pool{Name: testPoolShared, Path: t.TempDir()}
	pools, err := NewPools([]Pool{pool})
	if err != nil {
		t.Fatal(err)
	}
	return &nodeTestEnv{
		t:      t,
		pool:   pool,
		pools:  pools,
		runner: newFeatureRunner(t),
		now:    time.Now(),
	}
}

func (e *nodeTestEnv) node(name string) (*NodeServer, *featureHost, *fakeCrypt, *fakeQoS) {
	e.t.Helper()
	return e.nodeWith(name, nil)
}

// nodeWith is node with a hook to adjust the configuration before Start.
func (e *nodeTestEnv) nodeWith(name string, configure func(*NodeServer)) (*NodeServer, *featureHost, *fakeCrypt, *fakeQoS) {
	e.t.Helper()
	fh := newFeatureHost()
	fc := newFakeCrypt()
	fq := newFakeQoS()
	fh.cryptRef = fc.loopForDevice
	fc.host = fh
	n := &NodeServer{
		NodeID:             name,
		Pools:              e.pools,
		StateDir:           filepath.Join(e.t.TempDir(), name),
		Host:               fh,
		Runner:             e.runner,
		Crypt:              fc,
		QoS:                fq,
		Metrics:            NewMetrics(),
		LeaseInterval:      time.Hour,
		Log:                logr.Discard(),
		Now:                e.clockNow,
		AllowUnsharedPools: true,
		readDevSB:          e.runner.readDevSB,
		readDevSz:          e.runner.readDevSz,
	}
	if configure != nil {
		configure(n)
	}
	if err := n.Start(e.t.Context()); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(n.Close)
	return n, fh, fc, fq
}

func (e *nodeTestEnv) createDisk(name string, opts CreateImageOptions) string {
	e.t.Helper()
	volDir := volumeDir(e.pool, name)
	if err := os.MkdirAll(volDir, 0o750); err != nil {
		e.t.Fatal(err)
	}
	if opts.Size == 0 {
		opts.Size = MinVolumeSize
	}
	if err := createImageWithOptions(e.t.Context(), e.runner, imagePath(e.pool, name), opts); err != nil {
		e.t.Fatal(err)
	}
	return testPoolShared + "/" + name
}

func makeMountCap(fsType string, flags []string, ro bool) *csi.VolumeCapability {
	mode := csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
	if ro {
		mode = csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{
			Mount: &csi.VolumeCapability_MountVolume{
				FsType:     fsType,
				MountFlags: flags,
			},
		},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func makeBlockCap(ro bool) *csi.VolumeCapability {
	mode := csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
	if ro {
		mode = csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY
	}
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

func TestNodeGetInfoTopologyAndMaxVolumes(t *testing.T) {
	usableA := Pool{Name: "alpha", Path: t.TempDir()}
	usableB := Pool{Name: "beta", Path: t.TempDir()}
	missing := Pool{Name: "gamma", Path: filepath.Join(t.TempDir(), "does-not-exist")}
	filePoolPath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(filePoolPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	notDir := Pool{Name: "delta", Path: filePoolPath}

	pools, err := NewPools([]Pool{usableA, usableB, missing, notDir})
	if err != nil {
		t.Fatal(err)
	}

	n := &NodeServer{
		NodeID:             testNodeA,
		DriverName:         nfDriverName,
		Pools:              pools,
		StateDir:           t.TempDir(),
		Host:               newFeatureHost(),
		MaxVolumesPerNode:  64,
		EnableTopology:     false,
		AllowUnsharedPools: true,
		Log:                logr.Discard(),
	}
	resp, err := n.NodeGetInfo(t.Context(), &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetNodeId() != testNodeA || resp.GetMaxVolumesPerNode() != 64 || resp.GetAccessibleTopology() != nil {
		t.Fatalf("NodeGetInfo(EnableTopology=false) = %+v", resp)
	}

	n.EnableTopology = true
	resp, err = n.NodeGetInfo(t.Context(), &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	segs := resp.GetAccessibleTopology().GetSegments()
	wantKeyA := TopologyKey(nfDriverName, "alpha")
	wantKeyB := TopologyKey(nfDriverName, "beta")
	if len(segs) != 2 || segs[wantKeyA] != testBoolTrue || segs[wantKeyB] != testBoolTrue {
		t.Fatalf("NodeGetInfo(EnableTopology=true) segments = %v", segs)
	}
	if _, hasMissing := segs[TopologyKey(nfDriverName, "gamma")]; hasMissing {
		t.Errorf("unusable missing pool leaked into topology: %v", segs)
	}

	// When AllowUnsharedPools is false on a local temp filesystem, no pool is usable.
	n.AllowUnsharedPools = false
	resp, err = n.NodeGetInfo(t.Context(), &csi.NodeGetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetAccessibleTopology().GetSegments()) != 0 {
		t.Errorf("expected empty topology for unshared local pools, got %v", resp.GetAccessibleTopology())
	}
}

func TestValidateNodeCapabilityAndBlockTargetPath(t *testing.T) {
	for _, good := range []*csi.VolumeCapability{
		makeBlockCap(false),
		makeBlockCap(true),
		makeMountCap("", nil, false),
		makeMountCap(string(FSTypeExt4), []string{mountOptRelatime}, false),
		makeMountCap(string(FSTypeXFS), []string{"allocsize=16m"}, true),
	} {
		if err := validateNodeCapability(good, ""); err != nil {
			t.Errorf("validateNodeCapability(%+v) failed: %v", good, err)
		}
	}

	rwxBlock := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
	}
	badMountFlag := makeMountCap(string(FSTypeExt4), []string{nfBadMountOpt}, false)
	badFS := makeMountCap(testFSBtrfs, nil, false)
	noAccessType := &csi.VolumeCapability{
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	for _, bad := range []*csi.VolumeCapability{nil, rwxBlock, badMountFlag, badFS, noAccessType} {
		if err := validateNodeCapability(bad, ""); err == nil {
			t.Errorf("validateNodeCapability(%+v) unexpectedly succeeded", bad)
		}
	}
	if err := validateNodeCapability(makeMountCap(string(FSTypeExt4), nil, false), FSTypeXFS); err == nil {
		t.Error("validateNodeCapability accepted conflicting ext4 vs xfs")
	}

	base := t.TempDir()
	existingDir := filepath.Join(base, "dir")
	if err := os.MkdirAll(existingDir, 0o750); err != nil {
		t.Fatal(err)
	}
	existingFile := filepath.Join(base, "file")
	if err := os.WriteFile(existingFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	symTarget := filepath.Join(base, "sym-target")
	if err := os.Symlink(existingFile, symTarget); err != nil {
		t.Fatal(err)
	}
	symParent := filepath.Join(base, "sym-parent")
	if err := os.Symlink(existingDir, symParent); err != nil {
		t.Fatal(err)
	}

	for _, badTarget := range []string{
		"",
		"/",
		"relative/block",
		base + "/../escape",
		filepath.Join(base, "null\x00byte"),
		existingDir,
		symTarget,
		filepath.Join(symParent, "dev"),
		filepath.Join(existingFile, "child"),
	} {
		if _, err := validateBlockTargetPath(badTarget); err == nil {
			t.Errorf("validateBlockTargetPath(%q) succeeded, want error", badTarget)
		}
	}

	if got, err := validateBlockTargetPath(existingFile); err != nil || got != existingFile {
		t.Errorf("validateBlockTargetPath(existingFile) = %q, %v", got, err)
	}
	newTarget := filepath.Join(base, "newdir", "dev")
	if got, err := validateBlockTargetPath(newTarget); err != nil || got != newTarget {
		t.Errorf("validateBlockTargetPath(newTarget) = %q, %v", got, err)
	}
}

func TestNodePublishBlockLifecycle(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfBlkVol, CreateImageOptions{SkipFormat: true})

	a, ha, _, _ := e.node(testNodeA)
	b, _, _, _ := e.node(nfNodeB)
	ctx := t.Context()

	ta1 := filepath.Join(t.TempDir(), "blk1")
	ta2 := filepath.Join(t.TempDir(), "blk2")
	tb := filepath.Join(t.TempDir(), "blkb")

	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta1,
		VolumeCapability: makeBlockCap(false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	}); err != nil {
		t.Fatalf("publish RW block: %v", err)
	}

	st, err := os.Lstat(ta1)
	if err != nil || st.IsDir() {
		t.Fatalf("block target stat = %v, %v; want regular file", st, err)
	}
	if !ha.has("attach /dev/loop0 pvc-blk keep=true") || !ha.hasFeatureCall("bindfile /dev/loop0 ro=false") {
		t.Fatalf("expected KeepBound attach + bindfile, host=%v feat=%v", ha.calls, ha.featureCalls)
	}
	if held, excl, _ := probeLock(imagePath(e.pool, nfBlkVol)); !held || !excl {
		t.Errorf("block RW lock held=%v excl=%v, want held exclusive", held, excl)
	}

	// Idempotent republish + second target succeed; mount capability on block mode fails.
	for _, tgt := range []string{ta1, ta2} {
		if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId:         volID,
			TargetPath:       tgt,
			VolumeCapability: makeBlockCap(false),
			VolumeContext:    map[string]string{ParamPool: testPoolShared},
		}); err != nil {
			t.Fatalf("publish additional target %s: %v", tgt, err)
		}
	}
	_, err = a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       filepath.Join(t.TempDir(), "fs-mismatch"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	})
	wantCode(t, err, codes.InvalidArgument, "mount capability on volumeMode=block")

	// Cross-node single-writer fencing.
	_, err = b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       tb,
		VolumeCapability: makeBlockCap(false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.FailedPrecondition, "second writer on block volume")

	// Stats for ModeBlock report image usage and detect expired lease.
	stats, err := a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: volID, VolumePath: ta1})
	if err != nil || len(stats.GetUsage()) != 1 || stats.GetUsage()[0].GetTotal() != MinVolumeSize || stats.GetVolumeCondition().GetAbnormal() {
		t.Fatalf("block stats = %+v, %v", stats, err)
	}
	e.advance(DefaultLeaseTTL + time.Second)
	staleStats, err := a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: volID, VolumePath: ta1})
	if err != nil || !staleStats.GetVolumeCondition().GetAbnormal() || !strings.Contains(staleStats.GetVolumeCondition().GetMessage(), "lease") {
		t.Fatalf("stale block stats = %+v, %v", staleStats, err)
	}
	e.advance(-DefaultLeaseTTL - time.Second)

	// Unpublish both targets; ModeBlock skips thaw/trim and detaches KeepBound loop device.
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: ta1}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: ta2}); err != nil {
		t.Fatal(err)
	}
	if ha.has("thaw") || ha.has("trim") || !ha.hasFeatureCall("detach "+testLoopDev) {
		t.Errorf("unexpected block teardown calls host=%v feat=%v", ha.calls, ha.featureCalls)
	}
	if l, _ := readLease(leasePath(e.pool, nfBlkVol)); l != nil {
		t.Errorf("block lease survived unpublish: %+v", l)
	}

	// RO ModeBlock publish holds shared lock without lease and rejects RW upgrade on same node.
	roTarget := filepath.Join(t.TempDir(), "blk-ro")
	if _, err := b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       roTarget,
		Readonly:         true,
		VolumeCapability: makeBlockCap(true),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	}); err != nil {
		t.Fatalf("publish RO block: %v", err)
	}
	if held, excl, _ := probeLock(imagePath(e.pool, nfBlkVol)); !held || excl {
		t.Errorf("block RO lock held=%v excl=%v, want shared", held, excl)
	}
	if l, _ := readLease(leasePath(e.pool, nfBlkVol)); l != nil {
		t.Errorf("RO block publish wrote lease: %+v", l)
	}
	_, err = b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       filepath.Join(t.TempDir(), "blk-rw-conflict"),
		VolumeCapability: makeBlockCap(false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.FailedPrecondition, "RW block publish while RO published on same node")
}

func TestNodePublishBlockRecoveryAndExpand(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfBlkVol+"-rec", CreateImageOptions{SkipFormat: true})

	a, ha, _, _ := e.node(testNodeA)
	ctx := t.Context()
	ta := filepath.Join(t.TempDir(), "blk-rec")

	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeBlockCap(false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamVolumeMode: string(VolModeBlock)},
	}); err != nil {
		t.Fatal(err)
	}

	restarted := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           a.StateDir,
		Host:               ha,
		Runner:             e.runner,
		LeaseInterval:      time.Hour,
		Log:                logr.Discard(),
		Now:                e.clockNow,
		AllowUnsharedPools: true,
	}
	if err := restarted.Start(ctx); err != nil {
		t.Fatalf("restart Start: %v", err)
	}
	t.Cleanup(restarted.Close)

	id, _ := ParseVolumeID(volID)
	rv := restarted.get(id)
	if rv == nil || rv.Mode != ModeBlock || rv.heartbeat.Load() == nil || len(rv.Targets) != 1 {
		t.Fatalf("recovered block volume = %+v", rv)
	}

	if err := growImage(imagePath(e.pool, nfBlkVol+"-rec"), 2<<30); err != nil {
		t.Fatal(err)
	}
	expResp, err := restarted.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: volID, VolumePath: ta})
	if err != nil || expResp.GetCapacityBytes() != 2<<30 {
		t.Fatalf("NodeExpandVolume(block) = %+v, %v", expResp, err)
	}
	if !ha.has("setcapacity " + testLoopDev) {
		t.Errorf("expected SetCapacity on block expand, calls=%v", ha.calls)
	}
	if _, err := restarted.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: ta}); err != nil {
		t.Fatal(err)
	}
}

func TestNodeXFSMountGrowAndReadOnlyNouuid(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfXFSVol, CreateImageOptions{FSType: FSTypeXFS})

	// Simulate an image grown offline before first publish so mount triggers xfs_growfs.
	if err := growImage(imagePath(e.pool, nfXFSVol), 2<<30); err != nil {
		t.Fatal(err)
	}

	a, ha, _, _ := e.node(testNodeA)
	b, hb, _, _ := e.node(nfNodeB)
	ctx := t.Context()
	ta := filepath.Join(t.TempDir(), "xfs-a")

	_, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	})
	wantCode(t, err, codes.InvalidArgument, "conflicting fsType")

	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeMountCap(string(FSTypeXFS), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	}); err != nil {
		t.Fatalf("publish RW xfs: %v", err)
	}
	if !ha.hasFeatureCall("mountfs xfs " + testLoopDev + " noatime") {
		t.Errorf("expected RW xfs mount with noatime, calls=%v", ha.featureCalls)
	}
	if e.runner.ran(cmdXFSGrowfs) != 1 || e.runner.ran(cmdResize2fs) != 0 || e.runner.ran(cmdE2fsck) != 0 {
		t.Errorf("unexpected runner calls after RW xfs publish: %v", e.runner.calls)
	}

	// Online NodeExpandVolume on XFS runs xfs_growfs -- <mount>, not resize2fs.
	if err := growImage(imagePath(e.pool, nfXFSVol), 3<<30); err != nil {
		t.Fatal(err)
	}
	exp, err := a.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: volID, VolumePath: ta})
	if err != nil || exp.GetCapacityBytes() != 3<<30 {
		t.Fatalf("NodeExpandVolume(xfs) = %+v, %v", exp, err)
	}
	if e.runner.ran(cmdXFSGrowfs) != 2 || e.runner.ran(cmdResize2fs) != 0 || !e.runner.allHaveTerminator() {
		t.Errorf("unexpected runner calls on XFS expand: %v", e.runner.calls)
	}

	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: ta}); err != nil {
		t.Fatal(err)
	}

	// RO XFS publish mounts with ro,norecovery,nouuid,noatime.
	tb := filepath.Join(t.TempDir(), "xfs-b")
	if _, err := b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       tb,
		Readonly:         true,
		VolumeCapability: makeMountCap(string(FSTypeXFS), nil, true),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	}); err != nil {
		t.Fatalf("publish RO xfs: %v", err)
	}
	if !hb.hasFeatureCall("mountfs xfs " + testLoopDev + " ro,norecovery,nouuid,noatime") {
		t.Errorf("expected RO xfs mount with nouuid, calls=%v", hb.featureCalls)
	}
}

func TestNodeMountFlagsValidationAndDeduplication(t *testing.T) {
	e := newNodeTestEnv(t)
	extVol := e.createDisk("pvc-flags-ext4", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	xfsVol := e.createDisk("pvc-flags-xfs", CreateImageOptions{FSType: FSTypeXFS})

	a, ha, _, _ := e.node(testNodeA)
	ctx := t.Context()

	_, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         extVol,
		TargetPath:       filepath.Join(t.TempDir(), "bad"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), []string{nfBadMountOpt}, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, err, codes.InvalidArgument, "disallowed ext4 mount flag")

	t1 := filepath.Join(t.TempDir(), "relatime")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         extVol,
		TargetPath:       t1,
		VolumeCapability: makeMountCap(string(FSTypeExt4), []string{mountOptRelatime, mountOptDiscard, mountOptDiscard}, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	}); err != nil {
		t.Fatalf("publish ext4 relatime: %v", err)
	}
	if !ha.hasFeatureCall("mountfs ext4 " + testLoopDev + " errors=remount-ro,noinit_itable,relatime,discard") {
		t.Errorf("unexpected ext4 mount options with relatime: %v", ha.featureCalls)
	}

	t2 := filepath.Join(t.TempDir(), "xfsflags")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         xfsVol,
		TargetPath:       t2,
		VolumeCapability: makeMountCap(string(FSTypeXFS), []string{"allocsize=64k", "inode32", optNoatime}, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamFsType: string(FSTypeXFS)},
	}); err != nil {
		t.Fatalf("publish xfs flags: %v", err)
	}
	if !ha.hasFeatureCall("mountfs xfs /dev/loop1 noatime,allocsize=64k,inode32") {
		t.Errorf("unexpected xfs mount options: %v", ha.featureCalls)
	}
}

func TestNodeInlineEphemeralLifecycle(t *testing.T) {
	e := newNodeTestEnv(t)
	a, _, _, _ := e.node(testNodeA)
	ctx := t.Context()

	t1 := filepath.Join(t.TempDir(), "eph-fs")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         nfEphID,
		TargetPath:       t1,
		VolumeCapability: makeMountCap("", nil, false),
		VolumeContext: map[string]string{
			csiParamEphemeral:      testBoolTrue,
			ParamPool:              testPoolShared,
			ParamEphemeralSize:     "4Gi",
			ParamBytesPerInode:     "8192",
			ParamReservedBlocksPct: "2",
		},
	}); err != nil {
		t.Fatalf("publish ephemeral fs: %v", err)
	}

	ephDir := ephemeralVolumeDir(e.pool, nfEphID)
	st, err := os.Stat(filepath.Join(ephDir, ImageName))
	if err != nil || st.Size() != 4<<30 {
		t.Fatalf("ephemeral image = %v, %v; want 4Gi", st, err)
	}
	if _, err := a.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: nfEphID, VolumePath: t1}); err != nil {
		t.Fatalf("NodeGetVolumeStats(ephemeral): %v", err)
	}
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: nfEphID, TargetPath: t1}); err != nil {
		t.Fatalf("NodeUnpublishVolume(ephemeral): %v", err)
	}
	if _, err := os.Stat(ephDir); !os.IsNotExist(err) {
		t.Fatalf("ephemeral directory survived unpublish: %v", err)
	}
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: nfEphID, TargetPath: t1}); err != nil {
		t.Fatalf("idempotent unpublish(ephemeral): %v", err)
	}

	// Unsafe/oversized ephemeral volume ID sanitizes safely inside <pool>/.ephemeral.
	weirdID := "Pod_Name/../UPPER/" + strings.Repeat("z", 120)
	t2 := filepath.Join(t.TempDir(), "eph-blk")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         weirdID,
		TargetPath:       t2,
		VolumeCapability: makeBlockCap(false),
		VolumeContext: map[string]string{
			csiParamEphemeral: testBoolTrue,
			ParamPool:         testPoolShared,
		},
	}); err != nil {
		t.Fatalf("publish ephemeral block: %v", err)
	}
	v := a.get(VolumeID{Name: sanitizeEphemeralName(weirdID)})
	if v == nil || !v.Ephemeral || !strings.HasPrefix(v.EphemeralDir, filepath.Join(e.pool.Path, ShardEphemeralDir)+string(filepath.Separator)) {
		t.Fatalf("unexpected ephemeral volume state: %+v", v)
	}

	// Simulate reboot recovery where mounts are gone: leftover ephemeral dir must be removed.
	a.Close()
	rebooted := &NodeServer{
		NodeID:             testNodeA,
		Pools:              e.pools,
		StateDir:           a.StateDir,
		Host:               newFeatureHost(),
		Runner:             e.runner,
		LeaseInterval:      time.Hour,
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := rebooted.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rebooted.Close)
	if _, err := os.Stat(v.EphemeralDir); !os.IsNotExist(err) {
		t.Errorf("reboot recovery left ephemeral dir %s behind (err=%v)", v.EphemeralDir, err)
	}
}

func TestNodeEncryptedLUKS2Filesystem(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfEncVol, CreateImageOptions{SkipFormat: true})

	a, ha, fc, fq := e.node(testNodeA)
	ctx := t.Context()
	ta := filepath.Join(t.TempDir(), "enc-fs")

	var orderMu sync.Mutex
	var events []string
	recordEvent := func(ev string) {
		orderMu.Lock()
		events = append(events, ev)
		orderMu.Unlock()
	}

	// Missing secret rejected with InvalidArgument.
	_, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue},
	})
	wantCode(t, err, codes.InvalidArgument, "missing encryption secret")

	// Crypt Open error on isolated node cleans up lease and loop cleanly.
	c, _, fcC, _ := e.node("node-c")
	fcC.mu.Lock()
	fcC.openErr = errors.New("cryptsetup open failed")
	fcC.mu.Unlock()
	_, err = c.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       filepath.Join(t.TempDir(), "enc-fail"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue},
		Secrets:          map[string]string{nfSecKey: testCryptPassphrase},
	})
	wantCode(t, err, codes.Internal, "crypt open failure")
	if l, _ := readLease(leasePath(e.pool, nfEncVol)); l != nil {
		t.Fatalf("failed encrypted publish left lease: %+v", l)
	}

	// RW encrypted ext4 publish using "encryptionKey" secret.
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext: map[string]string{
			ParamPool:      testPoolShared,
			ParamEncrypted: testBoolTrue,
			ParamIOPSLimit: "300",
			csiParamPodUID: nfPodUID,
		},
		Secrets: map[string]string{nfSecKey: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("publish encrypted ext4: %v", err)
	}
	id, _ := ParseVolumeID(volID)
	mapperName := fc.MapperName(id)
	mapperDev := fc.DevicePath(mapperName)
	if !fc.hasCall("format "+testLoopDev) || !fc.hasCall("open "+testLoopDev+" "+mapperName) || !fc.IsOpen(mapperName) {
		t.Fatalf("expected LUKS format + open, crypt calls=%v", fc.calls)
	}
	if !ha.hasFeatureCall("mountfs ext4 " + mapperDev) {
		t.Fatalf("expected mountfs on mapper device %s, calls=%v", mapperDev, ha.featureCalls)
	}
	if e.runner.ran(cmdMkfsExt4) != 1 || !e.runner.allHaveTerminator() {
		t.Errorf("expected mkfs.ext4 -- on mapper device, calls=%v", e.runner.calls)
	}

	// Online expand on encrypted ext4: SetCapacity -> Crypt.Resize -> resize2fs on mapperDev.
	if err := growImage(imagePath(e.pool, nfEncVol), 2<<30); err != nil {
		t.Fatal(err)
	}
	expResp, err := a.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: volID, VolumePath: ta})
	if err != nil || expResp.GetCapacityBytes() != 2<<30 {
		t.Fatalf("NodeExpandVolume(enc ext4) = %+v, %v", expResp, err)
	}
	if !fc.hasCall("resize "+mapperName) || !e.runner.hasExact(cmdResize2fs+" -- "+mapperDev) {
		t.Errorf("expected Crypt.Resize + resize2fs on %s, crypt=%v runner=%v", mapperDev, fc.calls, e.runner.calls)
	}

	// Verify teardown runs Unmount -> Crypt.Close -> QoS.Clear.
	ha.fmu.Lock()
	ha.onEvent = recordEvent
	ha.fmu.Unlock()
	fc.mu.Lock()
	fc.onEvent = recordEvent
	fc.mu.Unlock()
	fq.mu.Lock()
	fq.onEvent = recordEvent
	fq.mu.Unlock()

	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volID, TargetPath: ta}); err != nil {
		t.Fatal(err)
	}
	ha.fmu.Lock()
	ha.onEvent = nil
	ha.fmu.Unlock()
	fc.mu.Lock()
	fc.onEvent = nil
	fc.mu.Unlock()
	fq.mu.Lock()
	fq.onEvent = nil
	fq.mu.Unlock()

	orderMu.Lock()
	evCopy := slices.Clone(events)
	orderMu.Unlock()
	idxUnmount := slices.IndexFunc(evCopy, func(s string) bool { return strings.HasPrefix(s, "unmount ") && strings.Contains(s, "mounts") })
	idxClose := slices.Index(evCopy, "close "+mapperName)
	idxClear := slices.Index(evCopy, "clear "+nfPodUID+" "+devMapperDir+"/"+mapperName)
	if idxUnmount < 0 || idxClear < 0 || idxUnmount >= idxClear || idxClear >= idxClose {
		t.Errorf("unexpected teardown order (want unmount < qos.Clear(dm) < crypt.Close), events=%v", evCopy)
	}

	// RO publish on encrypted volume opens LUKS without reformatting.
	b, hb, fcB, _ := e.node(nfNodeB)
	fcB.mu.Lock()
	fcB.formatted[testLoopDev] = true
	fcB.mu.Unlock()
	e.runner.mu.Lock()
	e.runner.devSBs[mapperDev] = Superblock{FSType: FSTypeExt4, BlockSize: 4096, BlocksCount: uint64(MinVolumeSize / 4096)}
	e.runner.mu.Unlock()
	tb := filepath.Join(t.TempDir(), "enc-ro")
	if _, err := b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       tb,
		Readonly:         true,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, true),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("publish RO encrypted: %v", err)
	}
	if fcB.hasCall("format ") || !hb.hasFeatureCall("mountfs ext4 "+mapperDev+" ro,noload,noatime") {
		t.Errorf("RO encrypted unexpected calls: crypt=%v host=%v", fcB.calls, hb.featureCalls)
	}
}

func TestNodeEncryptedLUKS2Block(t *testing.T) {
	e := newNodeTestEnv(t)
	blkID := e.createDisk(nfEncBlkVol, CreateImageOptions{SkipFormat: true})
	a, ha, fc, _ := e.node(testNodeA)
	ctx := t.Context()

	// Encrypted ModeBlock publish + expand + unpublish.
	tBlk := filepath.Join(t.TempDir(), "enc-blk")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         blkID,
		TargetPath:       tBlk,
		VolumeCapability: makeBlockCap(false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("publish encrypted block: %v", err)
	}
	blkParsed, _ := ParseVolumeID(blkID)
	blkMapper := fc.MapperName(blkParsed)
	if !ha.hasFeatureCall("bindfile " + fc.DevicePath(blkMapper) + " ro=false") {
		t.Errorf("expected bindfile on encrypted mapper dev, calls=%v", ha.featureCalls)
	}
	if err := growImage(imagePath(e.pool, nfEncBlkVol), 2<<30); err != nil {
		t.Fatal(err)
	}
	if _, err := a.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: blkID, VolumePath: tBlk}); err != nil {
		t.Fatal(err)
	}
	if !fc.hasCall("resize " + blkMapper) {
		t.Errorf("expected Crypt.Resize on encrypted block expand, calls=%v", fc.calls)
	}
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: blkID, TargetPath: tBlk}); err != nil {
		t.Fatal(err)
	}
	if fc.IsOpen(blkMapper) {
		t.Error("encrypted block mapper stayed open after unpublish")
	}

	// Mount failure after openEncryptedFS must close LUKS mapper and release the loop device.
	failVol := e.createDisk("pvc-enc-mountfail", CreateImageOptions{SkipFormat: true})
	ha.fmu.Lock()
	ha.mountErr = errors.New("injected mount failure")
	ha.fmu.Unlock()
	_, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         failVol,
		TargetPath:       filepath.Join(t.TempDir(), "enc-mountfail"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	})
	ha.fmu.Lock()
	ha.mountErr = nil
	ha.fmu.Unlock()
	wantCode(t, err, codes.Internal, "mount failure after crypt open")
	failID, _ := ParseVolumeID(failVol)
	if fc.IsOpen(fc.MapperName(failID)) {
		t.Error("encrypted mapper stayed open after MountFS failure")
	}
	ha.mu.Lock()
	leftoverLoops := len(ha.loops)
	ha.mu.Unlock()
	if leftoverLoops != 0 {
		t.Errorf("expected 0 bound loops after MountFS failure, got %d", leftoverLoops)
	}
}

func TestNodeQoSAndAttrsLiveReload(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfQoSVol, CreateImageOptions{FSType: FSTypeExt4, MMP: true})

	// Pre-existing attrs.json overrides VolumeContext QoS at publish time.
	riops := int64(750)
	if err := writeVolumeAttrs(attrsFilePath(e.pool, nfQoSVol), &VolumeAttrs{
		ReadIOPSLimit: &riops,
		Updated:       e.clockNow(),
	}); err != nil {
		t.Fatal(err)
	}

	a, _, _, fq := e.nodeWith(testNodeA, func(n *NodeServer) { n.LeaseInterval = 15 * time.Millisecond })
	ctx := t.Context()
	target := filepath.Join(t.TempDir(), "qos")

	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       target,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext: map[string]string{
			ParamPool:         testPoolShared,
			ParamIOPSLimit:    "100",
			ParamReadBPSLimit: "10Mi",
			csiParamPodUID:    nfPodUID,
		},
	}); err != nil {
		t.Fatalf("publish with QoS: %v", err)
	}
	got, ok := fq.currentLoop()
	if !ok || got != (QoSLimits{ReadIOPS: 750, WriteIOPS: 100, ReadBPS: 10 << 20}) {
		t.Fatalf("initial QoS applied = %+v, ok=%v", got, ok)
	}

	// Update attrs.json while mounted and wait for heartbeat live reload.
	newTrimOn := false
	newMinLen := uint64(4 << 20)
	newInterval := "20ms"
	newRI := int64(1200)
	if err := writeVolumeAttrs(attrsFilePath(e.pool, nfQoSVol), &VolumeAttrs{
		TrimOnUnmount:  &newTrimOn,
		TrimMinLength:  &newMinLen,
		TrimInterval:   &newInterval,
		ReadIOPSLimit:  &newRI,
		WriteIOPSLimit: &newRI,
		Updated:        e.clockNow().Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, exists := fq.currentLoop()
		if exists && cur.ReadIOPS == 1200 && cur.WriteIOPS == 1200 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if cur, exists := fq.currentLoop(); !exists || cur.ReadIOPS != 1200 || cur.WriteIOPS != 1200 {
		t.Fatalf("live reload QoS = %+v, exists=%v", cur, exists)
	}

	// Clear QoS by writing zero limits to attrs.json.
	zero := int64(0)
	if err := writeVolumeAttrs(attrsFilePath(e.pool, nfQoSVol), &VolumeAttrs{
		ReadIOPSLimit:  &zero,
		WriteIOPSLimit: &zero,
		ReadBPSLimit:   &zero,
		WriteBPSLimit:  &zero,
		Updated:        e.clockNow().Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, exists := fq.currentLoop(); !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, exists := fq.currentLoop(); exists {
		t.Fatalf("expected QoS to be cleared via attrs.json zero limits, calls=%v", fq.calls)
	}

	// ErrQoSUnsupported must NOT fail publish or teardown.
	volNoSupport := e.createDisk("pvc-qos-nosup", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	fq.mu.Lock()
	fq.err = ErrQoSUnsupported
	fq.mu.Unlock()
	tNoSup := filepath.Join(t.TempDir(), "qos-nosup")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volNoSupport,
		TargetPath:       tNoSup,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext: map[string]string{
			ParamPool:      testPoolShared,
			ParamIOPSLimit: "50",
			csiParamPodUID: nfPodUID,
		},
	}); err != nil {
		t.Fatalf("publish failed on ErrQoSUnsupported: %v", err)
	}
	if _, err := a.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: volNoSupport, TargetPath: tNoSup}); err != nil {
		t.Fatalf("unpublish failed on ErrQoSUnsupported: %v", err)
	}
}

func TestNodePeriodicTrimAndMetrics(t *testing.T) {
	e := newNodeTestEnv(t)
	v1 := e.createDisk("pvc-trim-1", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	v2 := e.createDisk("pvc-trim-2", CreateImageOptions{FSType: FSTypeExt4, MMP: true})

	a, ha, _, _ := e.nodeWith(testNodeA, func(n *NodeServer) {
		n.LeaseInterval = 20 * time.Millisecond
		n.FreezePollInterval = 10 * time.Millisecond
	})
	a.trimSem = make(chan struct{}, 1)

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var trimCount atomic.Int32
	ha.fmu.Lock()
	ha.trimHook = func(_ string, _ uint64) (uint64, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		inFlight.Add(-1)
		trimCount.Add(1)
		return 4096, nil
	}
	ha.fmu.Unlock()

	ctx := t.Context()
	prevMinTrim := minTrimInterval
	minTrimInterval = 0
	t.Cleanup(func() { minTrimInterval = prevMinTrim })
	t1 := filepath.Join(t.TempDir(), "trim1")
	t2 := filepath.Join(t.TempDir(), "trim2")
	for _, pair := range []struct{ id, tgt string }{{v1, t1}, {v2, t2}} {
		if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId:         pair.id,
			TargetPath:       pair.tgt,
			VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
			VolumeContext: map[string]string{
				ParamPool:         testPoolShared,
				ParamTrimInterval: nfTrimInt,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for trimCount.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if trimCount.Load() < 3 {
		t.Fatalf("expected >= 3 periodic trims, got %d", trimCount.Load())
	}
	if maxInFlight.Load() > 1 {
		t.Fatalf("MaxConcurrentTrims=1 violated: maxInFlight=%d", maxInFlight.Load())
	}

	body := scrapeMetricsOK(t, newMetricsHandler(a.Metrics.Registry()), metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_trim_runs_total{result="ok",trigger="periodic"}`,
		`loop_csi_trim_reclaimed_bytes_total`,
	})

	// Lock conflict + fsck metrics recorded on error superblock & lock conflict.
	errVol := e.createDisk("pvc-err-fsck", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	imgErr := imagePath(e.pool, "pvc-err-fsck")
	st, _ := os.Stat(imgErr)
	fakeSuperblock(t, imgErr, st.Size(), true, true)
	tErr := filepath.Join(t.TempDir(), "fsck")
	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         errVol,
		TargetPath:       tErr,
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	}); err != nil {
		t.Fatal(err)
	}
	b, _, _, _ := e.node(nfNodeB)
	b.Metrics = a.Metrics
	_, conflictErr := b.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         errVol,
		TargetPath:       filepath.Join(t.TempDir(), "conflict"),
		VolumeCapability: makeMountCap(string(FSTypeExt4), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared},
	})
	wantCode(t, conflictErr, codes.FailedPrecondition, "node lock conflict")

	body = scrapeMetricsOK(t, newMetricsHandler(a.Metrics.Registry()), metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_fsck_runs_total{result="repaired"} 1`,
		`loop_csi_lock_conflicts_total{role="node"} 1`,
	})
}

func TestNodeEncryptedXFSAndLeaseFailureMetric(t *testing.T) {
	e := newNodeTestEnv(t)
	volID := e.createDisk(nfEncXFSVol, CreateImageOptions{SkipFormat: true})

	a, ha, fc, _ := e.node(testNodeA)
	ctx := t.Context()
	ta := filepath.Join(t.TempDir(), "enc-xfs")

	if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:         volID,
		TargetPath:       ta,
		VolumeCapability: makeMountCap(string(FSTypeXFS), nil, false),
		VolumeContext:    map[string]string{ParamPool: testPoolShared, ParamEncrypted: testBoolTrue, ParamFsType: string(FSTypeXFS)},
		Secrets:          map[string]string{secretKeyPassphrase: testCryptPassphrase},
	}); err != nil {
		t.Fatalf("publish encrypted xfs: %v", err)
	}
	id, _ := ParseVolumeID(volID)
	mapperName := fc.MapperName(id)
	mapperDev := fc.DevicePath(mapperName)
	if !ha.hasFeatureCall("mountfs xfs "+mapperDev+" noatime") || e.runner.ran(cmdMkfsXFS) != 1 {
		t.Errorf("expected encrypted mkfs.xfs + mountfs xfs, runner=%v host=%v", e.runner.calls, ha.featureCalls)
	}

	if err := growImage(imagePath(e.pool, nfEncXFSVol), 2<<30); err != nil {
		t.Fatal(err)
	}
	e.runner.mu.Lock()
	e.runner.devSzs[mapperDev] = 2 << 30
	e.runner.mu.Unlock()
	if _, err := a.NodeExpandVolume(ctx, &csi.NodeExpandVolumeRequest{VolumeId: volID, VolumePath: ta}); err != nil {
		t.Fatalf("NodeExpandVolume(enc xfs): %v", err)
	}
	if !fc.hasCall("resize "+mapperName) || e.runner.ran(cmdXFSGrowfs) != 1 {
		t.Errorf("expected Crypt.Resize + xfs_growfs on encrypted xfs expand, crypt=%v runner=%v", fc.calls, e.runner.calls)
	}

	// Simulate lease renewal failure by placing a non-empty directory at the
	// node lease path.
	v := a.get(id)
	v.heartbeat.Load().stop()
	lp := nodeLeasePath(e.pool.Path, a.NodeID)
	_ = os.Remove(lp)
	if err := os.MkdirAll(filepath.Join(lp, "keep"), 0o700); err != nil {
		t.Fatal(err)
	}
	a.LeaseInterval = 15 * time.Millisecond
	a.startHeartbeat(v)

	reg := newMetricsHandler(a.Metrics.Registry())
	var body string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		body = scrapeMetricsOK(t, reg, metricsTestPath)
		if strings.Contains(body, `loop_csi_lease_renewal_failures_total `) &&
			!strings.Contains(body, `loop_csi_lease_renewal_failures_total 0`) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	assertBodyContainsAll(t, body, []string{`loop_csi_lease_renewal_failures_total `})
	if strings.Contains(body, `loop_csi_lease_renewal_failures_total 0`) {
		t.Errorf("expected non-zero lease renewal failure metric, got:\n%s", body)
	}
}

func TestNodeMetricSnapshot(t *testing.T) {
	e := newNodeTestEnv(t)
	vRW := e.createDisk("pvc-snap-rw", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	vRO := e.createDisk("pvc-snap-ro", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	vRaw := e.createDisk("pvc-snap-raw", CreateImageOptions{FSType: FSTypeExt4, MMP: true})
	vBlk := e.createDisk("pvc-snap-blk", CreateImageOptions{SkipFormat: true})

	a, ha, _, _ := e.node(testNodeA)
	a.Metrics.RegisterNodeCollector(a.MetricSnapshot)
	ctx := t.Context()

	tRW := filepath.Join(t.TempDir(), "rw")
	tRO := filepath.Join(t.TempDir(), "ro")
	tRaw := filepath.Join(t.TempDir(), "raw")
	tBlk := filepath.Join(t.TempDir(), "blk")

	for _, tc := range []struct {
		id     string
		tgt    string
		ro     bool
		cap    *csi.VolumeCapability
		volCtx map[string]string
	}{
		{vRW, tRW, false, makeMountCap(string(FSTypeExt4), nil, false), map[string]string{ParamPool: testPoolShared}},
		{vRO, tRO, true, makeMountCap(string(FSTypeExt4), nil, true), map[string]string{ParamPool: testPoolShared}},
		{vRaw, tRaw, true, makeMountCap(string(FSTypeExt4), nil, true), map[string]string{ParamPool: testPoolShared, ParamReadOnlyMode: string(ReadOnlyRaw)}},
		{vBlk, tBlk, false, makeBlockCap(false), map[string]string{ParamPool: testPoolShared}},
	} {
		if _, err := a.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
			VolumeId:         tc.id,
			TargetPath:       tc.tgt,
			Readonly:         tc.ro,
			VolumeCapability: tc.cap,
			VolumeContext:    tc.volCtx,
		}); err != nil {
			t.Fatalf("publish %s: %v", tc.id, err)
		}
	}

	ha.mu.Lock()
	ha.readOnly[tRW] = true
	ha.mu.Unlock()
	e.advance(DefaultLeaseTTL + 15*time.Second)

	snap := a.MetricSnapshot()
	if snap.PublishedByMode[ModeReadWrite] != 1 ||
		snap.PublishedByMode[ModeReadOnlyMount] != 1 ||
		snap.PublishedByMode[ModeRaw] != 1 ||
		snap.PublishedByMode[ModeBlock] != 1 {
		t.Fatalf("PublishedByMode = %v", snap.PublishedByMode)
	}
	if snap.AbnormalByReason[reasonRemountRO] != 1 || snap.AbnormalByReason[reasonLeaseExpired] != 2 {
		t.Fatalf("AbnormalByReason = %v, want remount_ro=1 lease_expired=2", snap.AbnormalByReason)
	}
	if snap.MaxLeaseAgeSeconds < (DefaultLeaseTTL + 15*time.Second).Seconds() {
		t.Fatalf("MaxLeaseAgeSeconds = %v", snap.MaxLeaseAgeSeconds)
	}

	body := scrapeMetricsOK(t, newMetricsHandler(a.Metrics.Registry()), metricsTestPath)
	assertBodyContainsAll(t, body, []string{
		`loop_csi_node_published_volumes{mode="block"} 1`,
		`loop_csi_node_published_volumes{mode="raw"} 1`,
		`loop_csi_node_published_volumes{mode="ro"} 1`,
		`loop_csi_node_published_volumes{mode="rw"} 1`,
		`loop_csi_node_abnormal_volumes{reason="lease_expired"} 2`,
		`loop_csi_node_abnormal_volumes{reason="remount_ro"} 1`,
		fmt.Sprintf("loop_csi_node_lease_max_age_seconds %.0f", (DefaultLeaseTTL + 15*time.Second).Seconds()),
	})
}
