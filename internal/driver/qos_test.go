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
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const testQoSLoopDev = "/dev/loop3"

func TestQoSLimits(t *testing.T) {
	var zero QoSLimits
	if !zero.IsZero() {
		t.Fatal("zero QoSLimits reported non-zero")
	}
	a := QoSLimits{ReadIOPS: 1000, WriteBPS: 100 << 20}
	if a.IsZero() {
		t.Fatal("non-zero QoSLimits reported zero")
	}
	if !a.Equal(QoSLimits{ReadIOPS: 1000, WriteBPS: 100 << 20}) {
		t.Fatal("Equal returned false for identical limits")
	}
	if a.Equal(QoSLimits{ReadIOPS: 1000, WriteBPS: 200 << 20}) {
		t.Fatal("Equal returned true for differing limits")
	}
}

func TestVolumeAttrsRoundTrip(t *testing.T) {
	dir := t.TempDir()
	pool := Pool{Name: testPoolShared, Path: dir}
	volDir := volumeDir(pool, "pvc-attrs")
	if err := os.MkdirAll(volDir, 0o750); err != nil {
		t.Fatal(err)
	}
	path := attrsFilePath(pool, "pvc-attrs")
	if got, err := readVolumeAttrs(path); err != nil || got != nil {
		t.Fatalf("missing attrs = %v, %v; want nil, nil", got, err)
	}

	trimOn := false
	minLen := uint64(4 << 20)
	interval := "24h"
	riops := int64(500)
	wbps := int64(50 << 20)
	now := time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC)
	want := &VolumeAttrs{
		TrimOnUnmount: &trimOn,
		TrimMinLength: &minLen,
		TrimInterval:  &interval,
		ReadIOPSLimit: &riops,
		WriteBPSLimit: &wbps,
		Updated:       now,
	}
	if err := writeVolumeAttrs(path, want); err != nil {
		t.Fatal(err)
	}
	got, err := readVolumeAttrs(path)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.TrimOnUnmount == nil || *got.TrimOnUnmount != trimOn ||
		got.TrimMinLength == nil || *got.TrimMinLength != minLen ||
		got.TrimInterval == nil || *got.TrimInterval != interval ||
		got.ReadIOPSLimit == nil || *got.ReadIOPSLimit != riops ||
		got.WriteIOPSLimit != nil ||
		got.ReadBPSLimit != nil ||
		got.WriteBPSLimit == nil || *got.WriteBPSLimit != wbps ||
		!got.Updated.Equal(now) {
		t.Fatalf("attrs roundtrip = %+v, want %+v", got, want)
	}
	if err := writeVolumeAttrs(path, nil); err == nil {
		t.Error("expected error writing nil VolumeAttrs")
	}
	secondDir := volumeDir(pool, "pvc-attrs-2")
	if err := os.MkdirAll(secondDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := writeVolumeAttrs(attrsFilePath(pool, "pvc-attrs-2"), want); err != nil {
		t.Fatalf("write second attrs: %v", err)
	}

	// Refuse symlink attrs.json.
	symTarget := filepath.Join(dir, "target.json")
	if err := os.WriteFile(symTarget, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	symPath := filepath.Join(volDir, "sym-attrs.json")
	if err := os.Symlink(symTarget, symPath); err != nil {
		t.Fatal(err)
	}
	if _, err := readVolumeAttrs(symPath); !errors.Is(err, ErrSymlink) {
		t.Errorf("readVolumeAttrs(symlink) = %v, want ErrSymlink", err)
	}
}

func TestFindPodCgroupDirAndApplyClear(t *testing.T) {
	const podUID = "12345678-90ab-cdef-1234-567890abcdef"
	const podUIDUnder = "12345678_90ab_cdef_1234_567890abcdef"

	cases := []struct {
		name   string
		relDir string
	}{
		{
			name:   "cgroupfs guaranteed",
			relDir: filepath.Join(cgroupKubepodsDir, cgroupPodPrefix+podUID),
		},
		{
			name:   "cgroupfs burstable",
			relDir: filepath.Join(cgroupKubepodsDir, "burstable", cgroupPodPrefix+podUID),
		},
		{
			name:   "systemd underscored slice",
			relDir: filepath.Join(cgroupKubepodsSlice, cgroupPodPrefix+podUIDUnder+cgroupSliceSuffix),
		},
		{
			name:   "systemd burstable prefixed slice",
			relDir: filepath.Join(cgroupKubepodsSlice, "kubepods-burstable.slice", "kubepods-burstable-"+cgroupPodPrefix+podUIDUnder+cgroupSliceSuffix),
		},
		{
			name:   "nested custom slice walk",
			relDir: filepath.Join(cgroupKubepodsSlice, "kubepods-custom.slice", cgroupPodPrefix+podUIDUnder+cgroupSliceSuffix),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, cgroupControllersFile), []byte("cpu io memory pids\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			podDir := filepath.Join(root, tc.relDir)
			if err := os.MkdirAll(podDir, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(podDir, cgroupControllersFile), []byte("cpu io memory\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			ioMax := filepath.Join(podDir, cgroupIOMaxFile)
			if err := os.WriteFile(ioMax, nil, 0o600); err != nil {
				t.Fatal(err)
			}

			gotDir, err := findPodCgroupDir(root, podUID, true)
			if err != nil {
				t.Fatalf("findPodCgroupDir = %v", err)
			}
			if gotDir != podDir {
				t.Fatalf("findPodCgroupDir = %q, want %q", gotDir, podDir)
			}

			mgr := qosIOMaxWriter{
				root: root,
				statDev: func(devPath string) (uint32, uint32, error) {
					if devPath != testQoSLoopDev {
						t.Fatalf("unexpected devPath %q", devPath)
					}
					return 7, 3, nil
				},
			}
			limits := QoSLimits{
				ReadBPS:   100 << 20,
				WriteBPS:  0,
				ReadIOPS:  1500,
				WriteIOPS: 500,
			}
			if err := mgr.apply(podUID, testQoSLoopDev, limits); err != nil {
				t.Fatalf("apply: %v", err)
			}
			b, err := os.ReadFile(ioMax)
			if err != nil {
				t.Fatal(err)
			}
			wantLine := "7:3 rbps=104857600 wbps=max riops=1500 wiops=500"
			if string(b) != wantLine {
				t.Fatalf("io.max = %q, want %q", string(b), wantLine)
			}

			if err := mgr.clear(podUID, testQoSLoopDev); err != nil {
				t.Fatalf("clear: %v", err)
			}
			b, err = os.ReadFile(ioMax)
			if err != nil {
				t.Fatal(err)
			}
			wantClear := "7:3 rbps=max wbps=max riops=max wiops=max"
			if string(b) != wantClear {
				t.Fatalf("io.max after clear = %q, want %q", string(b), wantClear)
			}
		})
	}
}

func TestQoSUnsupportedAndValidation(t *testing.T) {
	const podUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

	t.Run("missing io.max returns ErrQoSUnsupported", func(t *testing.T) {
		root := t.TempDir()
		podDir := filepath.Join(root, cgroupKubepodsDir, cgroupPodPrefix+podUID)
		if err := os.MkdirAll(podDir, 0o750); err != nil {
			t.Fatal(err)
		}
		mgr := qosIOMaxWriter{root: root, statDev: func(string) (uint32, uint32, error) { return 7, 0, nil }}
		err := mgr.apply(podUID, testQoSLoopDev, QoSLimits{ReadIOPS: 100})
		if !errors.Is(err, ErrQoSUnsupported) {
			t.Fatalf("apply without io.max = %v, want ErrQoSUnsupported", err)
		}
	})

	t.Run("io controller disabled returns ErrQoSUnsupported", func(t *testing.T) {
		root := t.TempDir()
		podDir := filepath.Join(root, cgroupKubepodsDir, cgroupPodPrefix+podUID)
		if err := os.MkdirAll(podDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(podDir, cgroupControllersFile), []byte("cpu memory pids\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(podDir, cgroupIOMaxFile), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		mgr := qosIOMaxWriter{root: root, statDev: func(string) (uint32, uint32, error) { return 7, 0, nil }}
		err := mgr.apply(podUID, testQoSLoopDev, QoSLimits{WriteBPS: 1024})
		if !errors.Is(err, ErrQoSUnsupported) {
			t.Fatalf("apply without io controller = %v, want ErrQoSUnsupported", err)
		}
	})

	t.Run("rejects invalid podUID, non-loop device, negative limits, and symlinks", func(t *testing.T) {
		root := t.TempDir()
		mgr := qosIOMaxWriter{root: root, statDev: func(string) (uint32, uint32, error) { return 7, 0, nil }}

		for _, badUID := range []string{"", "../etc", "bad/uid", "uid with space"} {
			if err := mgr.apply(badUID, testQoSLoopDev, QoSLimits{ReadIOPS: 1}); err == nil {
				t.Errorf("apply accepted invalid podUID %q", badUID)
			}
		}
		for _, badDev := range []string{"", "/dev/vda", "/dev/loop-bad", "/dev/loop0p1", "/tmp/loop0"} {
			if err := mgr.apply(podUID, badDev, QoSLimits{ReadIOPS: 1}); err == nil {
				t.Errorf("apply accepted invalid devPath %q", badDev)
			}
		}
		if err := mgr.apply(podUID, testQoSLoopDev, QoSLimits{ReadIOPS: -1}); err == nil {
			t.Error("apply accepted negative limit")
		}

		podDir := filepath.Join(root, cgroupKubepodsDir, cgroupPodPrefix+podUID)
		if err := os.MkdirAll(podDir, 0o750); err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "outside")
		if err := os.WriteFile(outside, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(podDir, cgroupIOMaxFile)); err != nil {
			t.Fatal(err)
		}
		if err := mgr.apply(podUID, testQoSLoopDev, QoSLimits{ReadIOPS: 10}); !errors.Is(err, ErrSymlink) {
			t.Errorf("apply through symlink io.max = %v, want ErrSymlink", err)
		}
	})

	t.Run("missing pod cgroup directory returns ErrNotExist", func(t *testing.T) {
		root := t.TempDir()
		mgr := qosIOMaxWriter{root: root, statDev: func(string) (uint32, uint32, error) { return 7, 0, nil }}
		err := mgr.apply(podUID, testQoSLoopDev, QoSLimits{ReadIOPS: 10})
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("missing pod cgroup = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("NewQoSManager platform behavior", func(t *testing.T) {
		m := NewQoSManager(t.TempDir())
		err := m.Apply(podUID, testQoSLoopDev, QoSLimits{ReadIOPS: 10})
		if runtime.GOOS != "linux" {
			if !errors.Is(err, ErrQoSUnsupported) {
				t.Errorf("non-Linux Apply = %v, want ErrQoSUnsupported", err)
			}
			if clrErr := m.Clear(podUID, testQoSLoopDev); !errors.Is(clrErr, ErrQoSUnsupported) {
				t.Errorf("non-Linux Clear = %v, want ErrQoSUnsupported", clrErr)
			}
		} else if err == nil || (!errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrQoSUnsupported)) {
			t.Errorf("Linux Apply on empty cgroup root = %v", err)
		}
		if got := formatIOMaxLine(7, 12, QoSLimits{}); !strings.HasPrefix(got, "7:12 ") {
			t.Errorf("formatIOMaxLine = %q", got)
		}
	})
}

func TestPodCgroupCacheRevalidates(t *testing.T) {
	root := t.TempDir()
	const uid = "1234-abcd"
	podDir := filepath.Join(root, cgroupKubepodsSlice, "kubepods-pod1234_abcd.slice")
	if err := os.MkdirAll(podDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var c podCgroupCache
	got, err := c.find(root, uid, true)
	if err != nil || got != podDir {
		t.Fatalf("find = %q, %v", got, err)
	}
	// The pod moved (e.g. QoS class change): the stale entry is not used.
	if err := os.RemoveAll(podDir); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(root, cgroupKubepodsSlice, "kubepods-burstable.slice", "kubepods-burstable-pod1234_abcd.slice")
	if err := os.MkdirAll(moved, 0o755); err != nil {
		t.Fatal(err)
	}
	if got, err := c.find(root, uid, true); err != nil || got != moved {
		t.Fatalf("find after move = %q, %v; want %q", got, err, moved)
	}
}
