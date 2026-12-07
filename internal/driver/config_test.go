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
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scclabs/loop-csi/pkg/loopdev"
)

func TestParsePool(t *testing.T) {
	p, err := ParsePool("gpfs=/mnt/gpfs/devbox/")
	if err != nil || p.Name != "gpfs" || p.Path != "/mnt/gpfs/devbox" {
		t.Fatalf("ParsePool = %+v, %v", p, err)
	}
	for _, bad := range []string{"gpfs", "GPFS=/x", "gpfs=relative", "=/x", "a_b=/x"} {
		if _, err := ParsePool(bad); err == nil {
			t.Errorf("ParsePool(%q) succeeded", bad)
		}
	}
	pools, err := NewPools([]Pool{{Name: "a", Path: "/a"}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := pools.Resolve(""); err != nil || got.Name != "a" {
		t.Errorf("Resolve(\"\") with one pool = %+v, %v", got, err)
	}
	if _, err := NewPools([]Pool{{Name: "a"}, {Name: "a"}}); err == nil {
		t.Error("duplicate pool accepted")
	}
	two, _ := NewPools([]Pool{{Name: "a", Path: "/a"}, {Name: "b", Path: "/b"}})
	if _, err := two.Resolve(""); err == nil {
		t.Error("Resolve(\"\") with two pools succeeded")
	}
	if _, err := two.Resolve("c"); err == nil {
		t.Error("unknown pool resolved")
	}
}

func TestIDs(t *testing.T) {
	const testPool = "vast"
	v, err := ParseVolumeID(testPool + "/pvc-0b1c")
	if err != nil || v.Pool != testPool || v.Name != "pvc-0b1c" ||
		v.String() != testPool+"/pvc-0b1c" || v.Key() != testPool+"_pvc-0b1c" {
		t.Fatalf("ParseVolumeID = %+v, %v", v, err)
	}
	for _, bad := range []string{testPool, testPool + "/", testPool + "/.snapshots", testPool + "/a/b", "Vast/x", testPool + "/../x"} {
		if _, err := ParseVolumeID(bad); err == nil {
			t.Errorf("ParseVolumeID(%q) succeeded", bad)
		}
	}
	for _, raw := range []string{"p/snap/snapshot-1", "p/snapdir/pvc-1/snapshot-1"} {
		s, err := ParseSnapshotID(raw)
		if err != nil || s.String() != raw {
			t.Errorf("ParseSnapshotID(%q) = %+v, %v", raw, s, err)
		}
	}
	for _, bad := range []string{"p/snap", "p/snapdir/x", "p/other/x", "p/snap/a/b", "p/snap/.."} {
		if _, err := ParseSnapshotID(bad); err == nil {
			t.Errorf("ParseSnapshotID(%q) succeeded", bad)
		}
	}
}

func TestRoundSize(t *testing.T) {
	cases := []struct {
		req, limit, want int64
		err              bool
	}{
		{0, 0, MinVolumeSize, false},
		{MinVolumeSize + 1, 0, MinVolumeSize + sizeAlign, false},
		{50 << 30, 0, 50 << 30, false},
		{0, 512 << 20, 0, true},
		{MinVolumeSize + 1, MinVolumeSize + 10, 0, true},
		{MinVolumeSize + 1, 2 * MinVolumeSize, MinVolumeSize + sizeAlign, false},
		{-1, 0, 0, true},
	}
	for _, c := range cases {
		got, err := RoundSize(c.req, c.limit)
		if (err != nil) != c.err || got != c.want {
			t.Errorf("RoundSize(%d, %d) = %d, %v; want %d, err=%v", c.req, c.limit, got, err, c.want, c.err)
		}
	}
}

func TestParseParams(t *testing.T) {
	const testPool = "vast"
	p, err := ParseVolumeParams(map[string]string{
		ParamPool: testPool, "directIO": "preferred", "trimOnUnmount": "false", "trimMinLength": "65536", "mmp": "false",
		ParamReadOnlyMode:            "raw",
		"csi.storage.k8s.io/pv/name": "pvc-1",
		// external-provisioner writes this into the PV's volumeAttributes and
		// kubelet passes it to NodePublishVolume in the volume context.
		"storage.kubernetes.io/csiProvisionerIdentity": "1794922185608-3190-loop.csi.scclabs.dev",
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.Pool != testPool || p.DirectIO != loopdev.DirectIOPreferred || p.TrimOnUnmount || p.TrimMinLength != 65536 || p.MMP || p.ReadOnlyMode != ReadOnlyRaw {
		t.Fatalf("ParseVolumeParams = %+v", p)
	}
	back, err := ParseVolumeParams(p.Context())
	if err != nil || back.DirectIO != p.DirectIO || back.TrimMinLength != p.TrimMinLength || back.ReadOnlyMode != p.ReadOnlyMode {
		t.Fatalf("context round trip = %+v, %v", back, err)
	}
	d, _ := ParseVolumeParams(nil)
	if d.DirectIO != loopdev.DirectIORequired || !d.TrimOnUnmount || !d.MMP || d.ReadOnlyMode != ReadOnlyMount {
		t.Errorf("defaults = %+v", d)
	}
	for _, bad := range []map[string]string{{"directIO": "yes"}, {"readOnlyMode": "block"}, {"typo": "1"}, {"trimMinLength": "-1"}, {"storage.kubernetes.ioX/csiProvisionerIdentity": "1"}} {
		if _, err := ParseVolumeParams(bad); err == nil {
			t.Errorf("ParseVolumeParams(%v) succeeded", bad)
		}
	}
	// A node reading a volume context written by a newer controller ignores
	// keys it does not know, but still validates the ones it does.
	if c, err := parseVolumeContext(map[string]string{"futureKey": "1", ParamDirectIO: "off"}); err != nil || c.DirectIO != loopdev.DirectIOOff {
		t.Errorf("parseVolumeContext with an unknown key = %+v, %v", c, err)
	}
	if _, err := parseVolumeContext(map[string]string{ParamDirectIO: "yes"}); err == nil {
		t.Error("parseVolumeContext accepted a bad directIO")
	}
	const testTrue = "true"
	s, err := ParseSnapshotParams(map[string]string{ParamSnapshotStrategy: "cephfs-snapdir", ParamAllowLiveCopy: testTrue})
	if err != nil || s.Strategy != StrategyCephSnapDir || !s.AllowLiveCopy {
		t.Fatalf("ParseSnapshotParams = %+v, %v", s, err)
	}
	if _, err := ParseSnapshotParams(map[string]string{ParamSnapshotStrategy: "lvm"}); err == nil {
		t.Error("bad strategy accepted")
	}
}

func TestLease(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, LeaseName)
	if l, err := readLease(p); err != nil || l != nil {
		t.Fatalf("missing lease = %v, %v", l, err)
	}
	now := time.Now()
	if err := writeLease(p, &Lease{Node: "a", VolumeID: "p/v", Heartbeat: now}); err != nil {
		t.Fatal(err)
	}
	l, err := readLease(p)
	if err != nil || l.Node != "a" {
		t.Fatalf("readLease = %+v, %v", l, err)
	}
	if !l.ForeignAndFresh("b", now.Add(10*time.Second), 45*time.Second) {
		t.Error("fresh foreign lease not detected")
	}
	if l.ForeignAndFresh("b", now.Add(time.Minute), 45*time.Second) {
		t.Error("stale lease treated as fresh")
	}
	if l.ForeignAndFresh("a", now, 45*time.Second) {
		t.Error("own lease treated as foreign")
	}
	if err := removeLease(p, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Error("lease of another node removed")
	}
	if err := removeLease(p, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Error("own lease not removed")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Errorf("temp files left behind: %v", entries)
	}
}

func TestLockConflicts(t *testing.T) {
	p := filepath.Join(t.TempDir(), ImageName)
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	open := func() *os.File {
		f, err := os.OpenFile(p, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	if held, _, err := probeLock(p); err != nil || held {
		t.Fatalf("probe of unlocked file = %v, %v", held, err)
	}
	w := open()
	if err := lockFile(w, true); err != nil {
		t.Fatal(err)
	}
	// Two descriptions in one process conflict: this stands in for two nodes.
	r := open()
	if err := lockFile(r, false); err != ErrLocked {
		t.Fatalf("shared lock under exclusive = %v", err)
	}
	if held, excl, _ := probeLock(p); !held || !excl {
		t.Errorf("probe = %v, %v; want held exclusive", held, excl)
	}
	_ = w.Close()
	if err := lockFile(r, false); err != nil {
		t.Fatalf("shared lock after release = %v", err)
	}
	r2 := open()
	defer func() { _ = r2.Close() }()
	if err := lockFile(r2, false); err != nil {
		t.Fatalf("second shared lock = %v", err)
	}
	if held, excl, _ := probeLock(p); !held || excl {
		t.Errorf("probe = %v, %v; want held shared", held, excl)
	}
	w2 := open()
	defer func() { _ = w2.Close() }()
	if err := lockFile(w2, true); err != ErrLocked {
		t.Fatalf("exclusive under shared = %v", err)
	}
	_ = r.Close()
}

// fakeSuperblock writes an ext4 superblock with the given geometry.
func fakeSuperblock(t *testing.T, path string, size int64, mmp, errs bool) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sb := make([]byte, sbSize)
	le := binary.LittleEndian
	blocks := uint64(size / 4096)
	le.PutUint32(sb[offBlocksCountLo:], uint32(blocks))
	le.PutUint32(sb[offBlocksCountHi:], uint32(blocks>>32))
	le.PutUint32(sb[offLogBlockSize:], 2)
	le.PutUint16(sb[offMagic:], sbMagic)
	state := uint16(1)
	if errs {
		state |= sbStateErrors
	}
	le.PutUint16(sb[offState:], state)
	incompat := uint32(incompat64Bit)
	if mmp {
		incompat |= incompatMMP
	}
	le.PutUint32(sb[offIncompat:], incompat)
	if _, err := f.WriteAt(sb, sbOffset); err != nil {
		t.Fatal(err)
	}
}

func TestSuperblock(t *testing.T) {
	p := filepath.Join(t.TempDir(), ImageName)
	if err := os.WriteFile(p, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readSuperblock(p); err != errNoExt4 {
		t.Fatalf("zero file = %v", err)
	}
	fakeSuperblock(t, p, 20<<40, true, true)
	sb, err := readSuperblock(p)
	if err != nil {
		t.Fatal(err)
	}
	if sb.Size() != 20<<40 || !sb.MMP || !sb.Errors || sb.BlockSize != 4096 {
		t.Errorf("superblock = %+v", sb)
	}
}

func TestSparseCopy(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	f, err := os.Create(src)
	if err != nil {
		t.Fatal(err)
	}
	const size = 8 << 20
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	marks := map[int64][]byte{0: []byte("head"), 3<<20 + 17: []byte("middle"), size - 4: []byte("tail")}
	for off, b := range marks {
		if _, err := f.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
	}
	_ = f.Close()
	dst := filepath.Join(dir, "dst")
	method, err := copyImage(src, dst, StrategyAuto)
	if err != nil {
		t.Fatal(err)
	}
	if method != CopySparse && method != CopyReflink {
		t.Errorf("method = %q", method)
	}
	a, _ := os.ReadFile(src)
	b, _ := os.ReadFile(dst)
	if !bytes.Equal(a, b) {
		t.Fatal("copy differs from source")
	}
	if _, err := os.Stat(dst + ".copying"); !os.IsNotExist(err) {
		t.Error("temporary copy left behind")
	}
	if _, err := copyImage(src, filepath.Join(dir, "r"), StrategyReflink); err != nil && !strings.Contains(err.Error(), "reflink") {
		t.Errorf("reflink failure not reported as such: %v", err)
	}
}

func TestParseMountInfo(t *testing.T) {
	info := `22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
30 22 7:3 / /var/lib/kubelet/plugins/x/mounts/p_v rw,noatime shared:5 - ext4 /dev/loop3 rw,errors=remount-ro
31 22 7:3 / /var/lib/kubelet/pods/u/volumes/kubernetes.io~csi/pvc\040x/mount rw,noatime shared:5 - ext4 /dev/loop3 ro,errors=remount-ro
`
	st, err := parseMountInfo(strings.NewReader(info), "/var/lib/kubelet/plugins/x/mounts/p_v")
	if err != nil || !st.Mounted || st.ReadOnly {
		t.Errorf("private mount = %+v, %v", st, err)
	}
	st, _ = parseMountInfo(strings.NewReader(info), "/var/lib/kubelet/pods/u/volumes/kubernetes.io~csi/pvc x/mount")
	if !st.Mounted || !st.ReadOnly {
		t.Errorf("remounted-ro target = %+v", st)
	}
	st, _ = parseMountInfo(strings.NewReader(info), "/nope")
	if st.Mounted {
		t.Error("unmounted path reported mounted")
	}
}

func TestWaitWriteLockReleased(t *testing.T) {
	p := filepath.Join(t.TempDir(), ImageName)
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockFile(w, true); err != nil {
		t.Fatal(err)
	}
	if waitWriteLockReleased(p, 50*time.Millisecond) {
		t.Error("held write lock reported released")
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = w.Close()
	}()
	if !waitWriteLockReleased(p, 5*time.Second) {
		t.Error("released write lock not noticed")
	}
	r, _ := os.Open(p)
	defer func() { _ = r.Close() }()
	if err := lockFile(r, false); err != nil {
		t.Fatal(err)
	}
	if !waitWriteLockReleased(p, 50*time.Millisecond) {
		t.Error("a read lock blocked the wait for the write lock")
	}
}

const (
	testFSBtrfs   = "btrfs"
	testPoolA     = "pool-a"
	testBoolTrue  = "true"
	testBoolFalse = "false"
	testLoopDev   = "/dev/loop0"
	testFlagRO    = "ro"
)

func TestFSTypeAndVolModeAndTopology(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    FSType
		wantErr bool
	}{
		{"", FSTypeExt4, false},
		{string(FSTypeExt4), FSTypeExt4, false},
		{"EXT4", FSTypeExt4, false},
		{string(FSTypeXFS), FSTypeXFS, false},
		{"XFS", FSTypeXFS, false},
		{testFSBtrfs, "", true},
		{" ext4", "", true},
	} {
		got, err := ParseFSType(tc.raw)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ParseFSType(%q) = %q, %v; want %q, err=%v", tc.raw, got, err, tc.want, tc.wantErr)
		}
	}

	for _, tc := range []struct {
		raw     string
		want    VolMode
		wantErr bool
	}{
		{"", VolModeFilesystem, false},
		{string(VolModeFilesystem), VolModeFilesystem, false},
		{string(VolModeBlock), VolModeBlock, false},
		{string(ReadOnlyRaw), "", true},
	} {
		got, err := ParseVolMode(tc.raw)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ParseVolMode(%q) = %q, %v; want %q, err=%v", tc.raw, got, err, tc.want, tc.wantErr)
		}
	}

	if got := TopologyKey("", testPoolA); got != DefaultDriverName+"/pool-pool-a" {
		t.Errorf("TopologyKey default = %q", got)
	}
	if got := TopologyKey("custom.csi.dev", "gpfs"); got != "custom.csi.dev/pool-gpfs" {
		t.Errorf("TopologyKey custom = %q", got)
	}
}

func TestByteRateAndEphemeralSize(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    int64
		wantErr bool
	}{
		{"0", 0, false},
		{"0Mi", 0, false},
		{"1024", 1024, false},
		{"10Ki", 10 << 10, false},
		{"5Mi", 5 << 20, false},
		{"3Gi", 3 << 30, false},
		{"1Ti", 1 << 40, false},
		{"10K", 10_000, false},
		{"10k", 10_000, false},
		{"5M", 5_000_000, false},
		{"2G", 2_000_000_000, false},
		{"1T", 1_000_000_000_000, false},
		{"", 0, true},
		{"-1", 0, true},
		{"-10Mi", 0, true},
		{"Ki", 0, true},
		{"10MB", 0, true},
		{"abc", 0, true},
		{"9999999999Gi", 0, true},
	} {
		got, err := ParseByteRate(tc.raw)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ParseByteRate(%q) = %d, %v; want %d, err=%v", tc.raw, got, err, tc.want, tc.wantErr)
		}
	}

	for _, tc := range []struct {
		raw     string
		want    int64
		wantErr bool
	}{
		{"512Mi", MinVolumeSize, false},
		{"1Gi", MinVolumeSize, false},
		{"1500Mi", 1500 << 20, false},
		{"2G", ((2_000_000_000 + sizeAlign - 1) / sizeAlign) * sizeAlign, false},
		{"", 0, true},
		{"-1Gi", 0, true},
		{"9223372036854775807", 0, true},
	} {
		got, err := ParseEphemeralSize(tc.raw)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ParseEphemeralSize(%q) = %d, %v; want %d, err=%v", tc.raw, got, err, tc.want, tc.wantErr)
		}
	}

	var z QoSParams
	if !z.IsZero() {
		t.Error("zero QoSParams reported non-zero")
	}
	for _, nz := range []QoSParams{
		{ReadIOPS: 1},
		{WriteIOPS: 1},
		{ReadBPS: 1},
		{WriteBPS: 1},
	} {
		if nz.IsZero() {
			t.Errorf("QoSParams %+v reported zero", nz)
		}
	}
}

func TestVolumeParamsExtendedAndContext(t *testing.T) {
	def, err := ParseVolumeParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	if def.FSType != FSTypeExt4 || def.VolumeMode != VolModeFilesystem || def.CloneStrategy != StrategyAuto {
		t.Fatalf("unexpected defaults: %+v", def)
	}
	defCtx := def.Context()
	if len(defCtx) != 5 {
		t.Fatalf("default Context() has %d keys (%v), want 5", len(defCtx), defCtx)
	}

	p, err := ParseVolumeParams(map[string]string{
		ParamPool:                  testPoolA,
		ParamFsType:                string(FSTypeXFS),
		csiParamFsType:             string(FSTypeXFS),
		ParamBytesPerInode:         "16384",
		ParamReservedBlocksPct:     "5",
		ParamTrimInterval:          "1h",
		ParamAllowLiveClone:        testBoolTrue,
		ParamCloneStrategy:         string(StrategyCopy),
		ParamEncrypted:             testBoolTrue,
		ParamVolumeMode:            string(VolModeBlock),
		ParamIOPSLimit:             "1000",
		ParamReadIOPSLimit:         "500",
		ParamBPSLimit:              "10Mi",
		ParamWriteBPSLimit:         "5Mi",
		"csi.storage.k8s.io/pvc":   "data",
		"storage.kubernetes.io/id": "prov-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.FSType != FSTypeXFS || p.BytesPerInode != 16384 || p.ReservedBlocksPct != 5 ||
		p.TrimInterval != time.Hour || !p.AllowLiveClone || p.CloneStrategy != StrategyCopy ||
		!p.Encrypted || p.VolumeMode != VolModeBlock ||
		p.QoS != (QoSParams{ReadIOPS: 500, WriteIOPS: 1000, ReadBPS: 10 << 20, WriteBPS: 5 << 20}) {
		t.Fatalf("parsed params = %+v", p)
	}

	rt, err := ParseVolumeParams(p.Context())
	if err != nil {
		t.Fatal(err)
	}
	if rt != p {
		t.Fatalf("Context round-trip mismatch:\ngot:  %+v\nwant: %+v", rt, p)
	}

	// csi.storage.k8s.io/fstype used when fsType is omitted.
	csiOnly, err := ParseVolumeParams(map[string]string{csiParamFsType: string(FSTypeXFS)})
	if err != nil || csiOnly.FSType != FSTypeXFS {
		t.Fatalf("csi fstype fallback = %+v, %v", csiOnly, err)
	}

	// Individual zero override of iopsLimit.
	overrideZero, err := ParseVolumeParams(map[string]string{
		ParamIOPSLimit:     "100",
		ParamReadIOPSLimit: "0",
	})
	if err != nil || overrideZero.QoS.ReadIOPS != 0 || overrideZero.QoS.WriteIOPS != 100 {
		t.Fatalf("iops override zero = %+v, %v", overrideZero.QoS, err)
	}

	// Ephemeral size is ignored in non-strict context parsing, rejected in strict.
	if _, err := parseVolumeContext(map[string]string{ParamEphemeralSize: "2Gi"}); err != nil {
		t.Errorf("parseVolumeContext rejected ephemeral size: %v", err)
	}
	if _, err := ParseVolumeParams(map[string]string{ParamEphemeralSize: "2Gi"}); err == nil {
		t.Error("ParseVolumeParams accepted unknown size param")
	}

	for _, bad := range []map[string]string{
		{ParamFsType: testFSBtrfs},
		{csiParamFsType: testFSBtrfs},
		{ParamFsType: string(FSTypeExt4), csiParamFsType: string(FSTypeXFS)},
		{ParamBytesPerInode: "4095"},
		{ParamBytesPerInode: "67108865"},
		{ParamBytesPerInode: "-1"},
		{ParamReservedBlocksPct: "-1"},
		{ParamReservedBlocksPct: "51"},
		{ParamTrimInterval: "-5s"},
		{ParamTrimInterval: "not-a-dur"},
		{ParamAllowLiveClone: "maybe"},
		{ParamCloneStrategy: string(StrategyCephSnapDir)},
		{ParamCloneStrategy: ""},
		{ParamEncrypted: "nope"},
		{ParamVolumeMode: string(ReadOnlyRaw)},
		{ParamIOPSLimit: "-1"},
		{ParamReadIOPSLimit: "-2"},
		{ParamWriteIOPSLimit: "bad"},
		{ParamBPSLimit: "-10Mi"},
		{ParamReadBPSLimit: "bad"},
		{ParamWriteBPSLimit: ""},
	} {
		if _, err := ParseVolumeParams(bad); err == nil {
			t.Errorf("ParseVolumeParams(%v) unexpectedly succeeded", bad)
		}
	}
}

func TestValidateMountFlags(t *testing.T) {
	if got, err := ValidateMountFlags("", nil); err != nil || got != nil {
		t.Fatalf("empty flags = %v, %v", got, err)
	}
	ext4Flags := []string{
		"noatime", "relatime", "strictatime", "nodiratime", "discard", "nodiscard",
		"delalloc", "nodelalloc", "data=ordered", "data=writeback", "data=journal",
		"barrier=0", "barrier=1", "nobarrier", "commit=10", "nodev", "nosuid",
		"noexec", testFlagRO, "rw", "sync", "dirsync",
	}
	if got, err := ValidateMountFlags("", ext4Flags); err != nil || !slices.Equal(got, ext4Flags) {
		t.Fatalf("ext4 allowlist failed: %v, %v", got, err)
	}

	xfsFlags := []string{
		"noatime", "relatime", "nodiratime", "discard", "nodiscard",
		"allocsize=64k", "allocsize=1Mi", "logbsize=32k", "logbsize=65536",
		"inode32", "inode64", "nodev", "nosuid", "noexec", testFlagRO, "rw", "sync", "dirsync",
	}
	if got, err := ValidateMountFlags(string(FSTypeXFS), xfsFlags); err != nil || !slices.Equal(got, xfsFlags) {
		t.Fatalf("xfs allowlist failed: %v, %v", got, err)
	}

	for _, tc := range []struct {
		fs    string
		flags []string
	}{
		{testFSBtrfs, []string{testFlagRO}},
		{string(FSTypeExt4), []string{""}},
		{string(FSTypeExt4), []string{"noatime,ro"}},
		{string(FSTypeExt4), []string{" noatime"}},
		{string(FSTypeExt4), []string{"noatime "}},
		{string(FSTypeExt4), []string{"ro\x00"}},
		{string(FSTypeExt4), []string{"commit=0"}},
		{string(FSTypeExt4), []string{"commit=-5"}},
		{string(FSTypeExt4), []string{"commit=abc"}},
		{string(FSTypeExt4), []string{"inode64"}},
		{string(FSTypeExt4), []string{"errors=panic"}},
		{string(FSTypeXFS), []string{"strictatime"}},
		{string(FSTypeXFS), []string{"data=ordered"}},
		{string(FSTypeXFS), []string{"commit=5"}},
		{string(FSTypeXFS), []string{"allocsize=0"}},
		{string(FSTypeXFS), []string{"allocsize="}},
		{string(FSTypeXFS), []string{"logbsize=-32k"}},
		{string(FSTypeXFS), []string{"logbsize=32kb"}},
	} {
		if _, err := ValidateMountFlags(tc.fs, tc.flags); err == nil {
			t.Errorf("ValidateMountFlags(%q, %v) unexpectedly succeeded", tc.fs, tc.flags)
		}
	}
}

func TestParseMutableParams(t *testing.T) {
	empty, err := ParseMutableParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	if empty.TrimOnUnmount != nil || empty.TrimMinLength != nil || empty.TrimInterval != nil || empty.QoS != nil {
		t.Fatalf("empty mutable params = %+v", empty)
	}

	noQoS, err := ParseMutableParams(map[string]string{
		ParamTrimOnUnmount: testBoolFalse,
		ParamTrimMinLength: "8192",
		ParamTrimInterval:  "30m",
	})
	if err != nil {
		t.Fatal(err)
	}
	if noQoS.TrimOnUnmount == nil || *noQoS.TrimOnUnmount ||
		noQoS.TrimMinLength == nil || *noQoS.TrimMinLength != 8192 ||
		noQoS.TrimInterval == nil || *noQoS.TrimInterval != 30*time.Minute ||
		noQoS.QoS != nil {
		t.Fatalf("noQoS mutable params = %+v", noQoS)
	}

	withQoS, err := ParseMutableParams(map[string]string{
		ParamIOPSLimit:      "400",
		ParamWriteIOPSLimit: "800",
		ParamBPSLimit:       "20Mi",
		ParamReadBPSLimit:   "10M",
	})
	if err != nil {
		t.Fatal(err)
	}
	if withQoS.QoS == nil || *withQoS.QoS != (QoSParams{ReadIOPS: 400, WriteIOPS: 800, ReadBPS: 10_000_000, WriteBPS: 20 << 20}) {
		t.Fatalf("withQoS = %+v", withQoS.QoS)
	}

	clearQoS, err := ParseMutableParams(map[string]string{ParamIOPSLimit: "0"})
	if err != nil || clearQoS.QoS == nil || !clearQoS.QoS.IsZero() {
		t.Fatalf("clearQoS = %+v, %v", clearQoS.QoS, err)
	}

	for _, bad := range []map[string]string{
		{ParamPool: testPoolA},
		{ParamFsType: string(FSTypeXFS)},
		{ParamEncrypted: testBoolTrue},
		{ParamDirectIO: string(loopdev.DirectIOOff)},
		{ParamMMP: testBoolFalse},
		{ParamBytesPerInode: "4096"},
		{ParamReservedBlocksPct: "5"},
		{ParamAllowLiveClone: testBoolTrue},
		{ParamCloneStrategy: string(StrategyCopy)},
		{ParamVolumeMode: string(VolModeBlock)},
		{ParamReadOnlyMode: string(ReadOnlyRaw)},
		{csiParamFsType: string(FSTypeExt4)},
		{"unknownKey": "1"},
		{ParamTrimInterval: "-1s"},
		{ParamIOPSLimit: "-1"},
	} {
		if _, err := ParseMutableParams(bad); err == nil {
			t.Errorf("ParseMutableParams(%v) unexpectedly succeeded", bad)
		}
	}
}

func fakeXFSSuperblock(t *testing.T, path string, blockSize uint32, dblocks uint64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var buf [512]byte
	be := binary.BigEndian
	be.PutUint32(buf[xfsOffMagic:], xfsMagic)
	be.PutUint32(buf[xfsOffBlockSize:], blockSize)
	be.PutUint64(buf[xfsOffDBlocks:], dblocks)
	if _, err := f.WriteAt(buf[:], 0); err != nil {
		t.Fatal(err)
	}
}

type unitRunner struct {
	t     *testing.T
	mu    sync.Mutex
	calls []string
}

func (r *unitRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	r.calls = append(r.calls, name+" "+strings.Join(args, " "))
	r.mu.Unlock()
	if len(args) > 0 {
		target := args[len(args)-1]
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

func TestSuperblockXFSAndCreateImageWithOptions(t *testing.T) {
	for _, cmd := range []string{cmdMkfsXFS, cmdXFSGrowfs, cmdXFSRepair, cmdXFSAdmin, cmdTune2fs, cmdCryptset} {
		if _, ok := allowedCommands[cmd]; !ok {
			t.Errorf("command %q missing from allowedCommands", cmd)
		}
	}

	dir := t.TempDir()
	ext4Path := filepath.Join(dir, "ext4.img")
	runner := &unitRunner{t: t}
	if err := createImageWithOptions(context.Background(), runner, ext4Path, CreateImageOptions{
		Size:              2 << 20,
		FSType:            FSTypeExt4,
		MMP:               true,
		BytesPerInode:     16384,
		ReservedBlocksPct: 5,
	}); err != nil {
		t.Fatal(err)
	}
	ft, err := detectFSType(ext4Path)
	if err != nil || ft != FSTypeExt4 {
		t.Fatalf("detectFSType(ext4) = %q, %v", ft, err)
	}
	if !slices.ContainsFunc(runner.calls, func(c string) bool {
		return strings.HasPrefix(c, "mkfs.ext4 ") && strings.Contains(c, "-m 5") &&
			strings.Contains(c, "-i 16384") && strings.Contains(c, "metadata_csum_seed")
	}) {
		t.Errorf("mkfs.ext4 args missing -m/-i/metadata_csum_seed: %v", runner.calls)
	}

	xfsPath := filepath.Join(dir, "xfs.img")
	if err := createImageWithOptions(context.Background(), runner, xfsPath, CreateImageOptions{
		Size:   16 << 20,
		FSType: FSTypeXFS,
	}); err != nil {
		t.Fatal(err)
	}
	sb, err := readSuperblock(xfsPath)
	if err != nil || sb.FSType != FSTypeXFS || sb.BlockSize != 4096 || sb.Size() != 16<<20 {
		t.Fatalf("readSuperblock(xfs) = %+v, %v", sb, err)
	}
	if ft, err := detectFSType(xfsPath); err != nil || ft != FSTypeXFS {
		t.Fatalf("detectFSType(xfs) = %q, %v", ft, err)
	}
	// Idempotent re-create and grow on XFS should not rerun mkfs.xfs.
	callsBefore := len(runner.calls)
	if err := createImageWithOptions(context.Background(), runner, xfsPath, CreateImageOptions{
		Size:   20 << 20,
		FSType: FSTypeXFS,
	}); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != callsBefore {
		t.Errorf("XFS create was not idempotent: calls=%v", runner.calls[callsBefore:])
	}
	if st, err := os.Stat(xfsPath); err != nil || st.Size() != 20<<20 {
		t.Errorf("grown XFS image size = %v, %v", st, err)
	}
	// Mismatched filesystem type on existing image fails.
	if err := createImageWithOptions(context.Background(), runner, xfsPath, CreateImageOptions{
		Size:   20 << 20,
		FSType: FSTypeExt4,
	}); err == nil {
		t.Error("creating ext4 over existing xfs image succeeded")
	}

	// Bad XFS blocksize rejected.
	badXFS := filepath.Join(dir, "bad-xfs.img")
	fakeXFSSuperblock(t, badXFS, 1234, 100)
	if _, err := readSuperblock(badXFS); err == nil {
		t.Error("accepted invalid XFS block size")
	}
}

func TestCreateImageSkipFormatAndRegenerateUUID(t *testing.T) {
	dir := t.TempDir()
	runner := &unitRunner{t: t}

	// SkipFormat: atomic sparse truncate + idempotent grow.
	rawPath := filepath.Join(dir, "raw.img")
	if err := createImageWithOptions(context.Background(), runner, rawPath, CreateImageOptions{
		Size:       4 << 20,
		SkipFormat: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := createImageWithOptions(context.Background(), runner, rawPath, CreateImageOptions{
		Size:       8 << 20,
		SkipFormat: true,
	}); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != 0 {
		t.Errorf("SkipFormat invoked runner: %v", runner.calls)
	}
	if st, err := os.Stat(rawPath); err != nil || st.Size() != 8<<20 {
		t.Errorf("SkipFormat size = %v, %v", st, err)
	}

	ext4Path := filepath.Join(dir, "uuid-ext4.img")
	xfsPath := filepath.Join(dir, "uuid-xfs.img")
	fakeSuperblock(t, ext4Path, 4<<20, false, false)
	fakeXFSSuperblock(t, xfsPath, 4096, 1024)

	// regenerateFSUUID calls tune2fs / xfs_admin.
	if err := regenerateFSUUID(context.Background(), runner, ext4Path, FSTypeExt4); err != nil {
		t.Fatal(err)
	}
	if err := regenerateFSUUID(context.Background(), runner, xfsPath, FSTypeXFS); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(runner.calls, "tune2fs -U random -- "+ext4Path) {
		t.Errorf("missing tune2fs call in %v", runner.calls)
	}
	if !slices.Contains(runner.calls, "xfs_admin -U generate -- "+xfsPath) {
		t.Errorf("missing xfs_admin call in %v", runner.calls)
	}
	if err := regenerateFSUUID(context.Background(), runner, ext4Path, testFSBtrfs); err == nil {
		t.Error("regenerateFSUUID accepted unknown fsType")
	}
}

func TestCopyImageWithContextAndRateLimit(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src-paced")
	payload := bytes.Repeat([]byte{0x5a}, 256<<10)
	if err := os.WriteFile(src, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// Rate-limited copy with a non-zero bandwidth limit.
	dst := filepath.Join(dir, "dst-paced")
	start := time.Now()
	method, err := copyImageWithContext(context.Background(), src, dst, StrategyCopy, 512<<10)
	elapsed := time.Since(start)
	if err != nil || method != CopySparse {
		t.Fatalf("paced copy = %q, %v", method, err)
	}
	if elapsed < 350*time.Millisecond {
		t.Errorf("rate-limited copy finished too quickly (%v)", elapsed)
	}
	got, err := os.ReadFile(dst)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("paced copy content mismatch (err=%v)", err)
	}

	// Cancelled/timed-out copy fails cleanly and leaves no destination file.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	dstCancel := filepath.Join(dir, "dst-cancel")
	_, err = copyImageWithContext(ctx, src, dstCancel, StrategyCopy, 128<<10)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out copy error = %v, want DeadlineExceeded", err)
	}
	if _, statErr := os.Stat(dstCancel); !os.IsNotExist(statErr) {
		t.Errorf("cancelled copy left dst file behind: %v", statErr)
	}

	// Verify copyRangeSkippingZeros with a non-zero offset range.
	rangeSrc := filepath.Join(dir, "range-src")
	rangeDst := filepath.Join(dir, "range-dst")
	rangeData := make([]byte, 8192)
	copy(rangeData[4096:], []byte("offset-data"))
	if err := os.WriteFile(rangeSrc, rangeData, 0o600); err != nil {
		t.Fatal(err)
	}
	inF, err := os.Open(rangeSrc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inF.Close() }()
	outF, err := os.OpenFile(rangeDst, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = outF.Close() }()
	if err := outF.Truncate(8192); err != nil {
		t.Fatal(err)
	}
	if err := copyRangeSkippingZeros(outF, inF, 4096, 8192); err != nil {
		t.Fatalf("copyRangeSkippingZeros offset range: %v", err)
	}
	rangeGot, err := os.ReadFile(rangeDst)
	if err != nil || !bytes.Equal(rangeGot, rangeData) {
		t.Fatalf("range copy mismatch (err=%v)", err)
	}
}

func startMockFreezeAck(t *testing.T, volDir string) func() {
	t.Helper()
	stopCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if stopCtx.Err() != nil {
				return
			}
			b, err := os.ReadFile(freezeReqPath(volDir))
			if err == nil {
				var req freezeRequest
				if json.Unmarshal(b, &req) == nil && req.ID != "" {
					ackBytes, _ := json.Marshal(freezeAck{ID: req.ID, Node: "n1"})
					_ = writeFileAtomic(freezeAckPath(volDir), ackBytes)
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return func() {
		stop()
		<-done
	}
}

func TestWithLiveFreezeCtxEarlyThaw(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: "p", Path: poolDir}
	const volName = "vol-1"
	volDir := volumeDir(pool, volName)
	if err := os.MkdirAll(volDir, 0o750); err != nil {
		t.Fatal(err)
	}

	ctrl := &ControllerServer{
		FreezeTimeout: 2500 * time.Millisecond,
		FreezeWait:    time.Second,
	}

	// 1. Happy path: copyCtx deadline bounded by freezeTimeout - 500ms margin.
	waitAck := startMockFreezeAck(t, volDir)
	var seenDeadline time.Time
	frozen, err := ctrl.withLiveFreezeCtx(context.Background(), pool, volName, func(copyCtx context.Context) error {
		var ok bool
		seenDeadline, ok = copyCtx.Deadline()
		if !ok {
			t.Error("expected copyCtx to have a freeze deadline")
		}
		return nil
	})
	waitAck()
	if err != nil || !frozen {
		t.Fatalf("happy withLiveFreezeCtx = %v, %v", frozen, err)
	}
	if remaining := time.Until(seenDeadline); remaining > 2100*time.Millisecond {
		t.Errorf("expected 500ms safety margin on 2.5s freeze timeout, remaining=%v", remaining)
	}

	// 2. Early-thaw: node removes ack.json while fn is running -> ErrFreezeExpired.
	ctrlShort := &ControllerServer{
		FreezeTimeout: time.Second,
		FreezeWait:    time.Second,
	}
	waitAck = startMockFreezeAck(t, volDir)
	frozen, err = ctrlShort.withLiveFreezeCtx(context.Background(), pool, volName, func(context.Context) error {
		_ = os.Remove(freezeAckPath(volDir))
		return nil
	})
	waitAck()
	if !frozen || !errors.Is(err, ErrFreezeExpired) {
		t.Fatalf("early thaw = %v, %v; want frozen=true, ErrFreezeExpired", frozen, err)
	}

	// 3. Copy deadline expiry: fn honors copyCtx cancellation -> ErrFreezeExpired.
	ctrlExpire := &ControllerServer{
		FreezeTimeout: 60 * time.Millisecond,
		FreezeWait:    time.Second,
	}
	waitAck = startMockFreezeAck(t, volDir)
	frozen, err = ctrlExpire.withLiveFreezeCtx(context.Background(), pool, volName, func(copyCtx context.Context) error {
		<-copyCtx.Done()
		return copyCtx.Err()
	})
	waitAck()
	if !frozen || !errors.Is(err, ErrFreezeExpired) {
		t.Fatalf("expired copyCtx = %v, %v; want frozen=true, ErrFreezeExpired", frozen, err)
	}
}

type unitBaseHost struct {
	mountExt4Called bool
	bindCalled      bool
}

func (u *unitBaseHost) OpenBacking(string, bool, bool) (*os.File, error) {
	return nil, nil
}

func (u *unitBaseHost) Attach(*os.File, loopdev.Options) (*loopdev.Device, io.Closer, error) {
	return nil, nil, nil
}

func (u *unitBaseHost) FindLoops(string) ([]loopdev.Device, error) {
	return nil, nil
}

func (u *unitBaseHost) LoopMatches(string, string) (bool, error) {
	return false, nil
}

func (u *unitBaseHost) Detach(string) error {
	return nil
}

func (u *unitBaseHost) SetCapacity(string) error {
	return nil
}

func (u *unitBaseHost) MountExt4(string, string, []string) error {
	u.mountExt4Called = true
	return nil
}

func (u *unitBaseHost) BindMount(string, string, bool) error {
	u.bindCalled = true
	return nil
}

func (u *unitBaseHost) Unmount(string) error {
	return nil
}

func (u *unitBaseHost) MountState(string) (MountState, error) {
	return MountState{}, nil
}

func (u *unitBaseHost) Freeze(string) error {
	return nil
}

func (u *unitBaseHost) Thaw(string) error {
	return nil
}

func (u *unitBaseHost) Trim(string, uint64) (uint64, error) {
	return 0, nil
}

func (u *unitBaseHost) Statfs(string) (Usage, error) {
	return Usage{}, nil
}

type unitExtHost struct {
	unitBaseHost
	mountFSCalled  string
	bindFileCalled bool
}

func (u *unitExtHost) MountFS(_, _, fsType string, _ []string) error {
	u.mountFSCalled = fsType
	return nil
}

func (u *unitExtHost) BindMountFile(string, string, bool) error {
	u.bindFileCalled = true
	return nil
}

func TestHostOptionalInterfaces(t *testing.T) {
	base := &unitBaseHost{}
	if err := mountFS(base, testLoopDev, "/mnt/t", string(FSTypeExt4), nil); err != nil || !base.mountExt4Called {
		t.Fatalf("mountFS ext4 fallback = %v, called=%v", err, base.mountExt4Called)
	}
	if err := mountFS(base, "/dev/loop1", "/mnt/t2", string(FSTypeXFS), []string{optNoatime}); err == nil {
		t.Error("mountFS xfs on Host without FSMounter unexpectedly succeeded")
	}
	if err := bindMountFile(base, testLoopDev, "/mnt/f", true); err != nil || !base.bindCalled {
		t.Fatalf("bindMountFile fallback = %v, called=%v", err, base.bindCalled)
	}

	ext := &unitExtHost{}
	if err := mountFS(ext, "/dev/loop2", "/mnt/t3", string(FSTypeXFS), []string{testFlagRO}); err != nil || ext.mountFSCalled != string(FSTypeXFS) {
		t.Fatalf("mountFS xfs = %v, fs=%q", err, ext.mountFSCalled)
	}
	if err := bindMountFile(ext, "/dev/loop3", "/mnt/f2", false); err != nil || !ext.bindFileCalled {
		t.Fatalf("bindMountFile ext = %v, called=%v", err, ext.bindFileCalled)
	}
}

func TestMapperDeviceValidationAndReadDeviceSuperblock(t *testing.T) {
	const validMapper = "/dev/mapper/loop-csi-0123456789abcdef"
	for _, tc := range []struct {
		p    string
		want bool
	}{
		{validMapper, true},
		{"/dev/mapper/loop-csi-0123456789abcde", false},
		{"/dev/mapper/loop-csi-0123456789abcdef0", false},
		{"/dev/mapper/loop-csi-0123456789ABCDEF", false},
		{"/dev/mapper/other", false},
		{"/dev/dm-0", false},
	} {
		if got := isValidMapperDevicePath(tc.p); got != tc.want {
			t.Errorf("isValidMapperDevicePath(%q) = %v, want %v", tc.p, got, tc.want)
		}
	}

	for _, tc := range []struct {
		p    string
		want bool
	}{
		{"/dev/dm-7", true},
		{"/dev/dm-42", true},
		{"/dev/dm-", false},
		{"/dev/dm-0a", false},
		{"/dev/nvme0n1", false},
	} {
		if got := isDMDevicePath(tc.p); got != tc.want {
			t.Errorf("isDMDevicePath(%q) = %v, want %v", tc.p, got, tc.want)
		}
	}

	for _, bad := range []string{"/dev/vda", "/dev/dm-1", "/dev/mapper/bad", validMapper} {
		if sb, err := readDeviceSuperblock(bad); err == nil || sb.BlockSize != 0 {
			t.Errorf("readDeviceSuperblock(%q) = %+v, %v; want error", bad, sb, err)
		}
	}

	regFile := filepath.Join(t.TempDir(), "not-a-blk")
	fakeSuperblock(t, regFile, MinVolumeSize, false, false)
	if sb, err := readDeviceSuperblock(regFile); err == nil || sb.FSType != "" {
		t.Errorf("readDeviceSuperblock accepted regular file path: %+v, %v", sb, err)
	}

	// Verify readSuperblockFile parses both ext4 and XFS superblocks from *os.File.
	xfsFile := filepath.Join(t.TempDir(), "xfs-dev")
	fakeXFSSuperblock(t, xfsFile, 4096, 2048)
	xf, err := os.Open(xfsFile)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = xf.Close() }()
	sb, err := readSuperblockFile(xf, xfsFile)
	if err != nil || sb.FSType != FSTypeXFS || sb.Size() != 4096*2048 {
		t.Fatalf("readSuperblockFile(xfs) = %+v, %v", sb, err)
	}
}
