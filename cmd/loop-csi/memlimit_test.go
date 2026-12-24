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

package main

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/go-logr/logr"
)

func TestReadCgroupMemoryLimit(t *testing.T) {
	// Cgroup v2 finite limit in a cgroup-namespaced container (0::/).
	v2Dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(v2Dir, "memory.max"), []byte("1073741824\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := readCgroupMemoryLimitFrom(v2Dir, ""); !ok || got != 1<<30 {
		t.Fatalf("readCgroupMemoryLimit(v2) = (%d, %v), want (%d, true)", got, ok, 1<<30)
	}

	// Host-mounted /sys/fs/cgroup (node DaemonSet): /sys/fs/cgroup/memory.max
	// is absent, while /proc/self/cgroup resolves the container's own slice and
	// picks the tightest finite limit up the hierarchy.
	hostCG := t.TempDir()
	podDir := filepath.Join(hostCG, "kubepods.slice", "pod1.slice")
	ctrDir := filepath.Join(podDir, "cri-containerd-abc.scope")
	if err := os.MkdirAll(ctrDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(podDir, "memory.max"), []byte("4294967296\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ctrDir, "memory.max"), []byte("2147483648\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	procCG := filepath.Join(t.TempDir(), "cgroup")
	cgContent := "0::/kubepods.slice/pod1.slice/cri-containerd-abc.scope\n"
	if err := os.WriteFile(procCG, []byte(cgContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := readCgroupMemoryLimitFrom(hostCG, procCG); !ok || got != 2<<30 {
		t.Fatalf("readCgroupMemoryLimitFrom(hostPath v2) = (%d, %v), want (%d, true)", got, ok, 2<<30)
	}

	// Cgroup v2 "max" (unlimited) falls through and returns false.
	v2Max := t.TempDir()
	if err := os.WriteFile(filepath.Join(v2Max, "memory.max"), []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := readCgroupMemoryLimitFrom(v2Max, ""); ok {
		t.Fatalf("readCgroupMemoryLimit(max) = (%d, true), want (_, false)", got)
	}

	// Cgroup v1 finite limit.
	v1Dir := t.TempDir()
	v1MemDir := filepath.Join(v1Dir, "memory")
	if err := os.MkdirAll(v1MemDir, 0o755); err != nil {
		t.Fatal(err)
	}
	v1File := filepath.Join(v1MemDir, "memory.limit_in_bytes")
	if err := os.WriteFile(v1File, []byte("536870912\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := readCgroupMemoryLimitFrom(v1Dir, ""); !ok || got != 512<<20 {
		t.Fatalf("readCgroupMemoryLimit(v1) = (%d, %v), want (%d, true)", got, ok, 512<<20)
	}

	// Cgroup v1 unlimited sentinel is ignored.
	v1Unlim := t.TempDir()
	v1UnlimDir := filepath.Join(v1Unlim, "memory")
	if err := os.MkdirAll(v1UnlimDir, 0o755); err != nil {
		t.Fatal(err)
	}
	v1UnlimFile := filepath.Join(v1UnlimDir, "memory.limit_in_bytes")
	if err := os.WriteFile(v1UnlimFile, []byte("9223372036854771712\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := readCgroupMemoryLimitFrom(v1Unlim, ""); ok {
		t.Fatalf("readCgroupMemoryLimit(v1 unlimited) = (%d, true), want (_, false)", got)
	}
}

func TestConfigureAutoMemLimit(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	cgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cgDir, "memory.max"), []byte("1073741824\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Respects explicit GOMEMLIMIT env var.
	t.Setenv("GOMEMLIMIT", "500MiB")
	if got := configureAutoMemLimitFrom(cgDir, "", logr.Discard()); got != 0 {
		t.Fatalf("expected 0 when GOMEMLIMIT is set, got %d", got)
	}

	// Configures 80% of cgroup memory.max when GOMEMLIMIT is unset.
	t.Setenv("GOMEMLIMIT", "")
	want := int64(1<<30) * 80 / 100
	if got := configureAutoMemLimitFrom(cgDir, "", logr.Discard()); got != want {
		t.Fatalf("configureAutoMemLimitFrom = %d, want %d", got, want)
	}
	if actual := debug.SetMemoryLimit(-1); actual != want {
		t.Fatalf("debug.SetMemoryLimit = %d, want %d", actual, want)
	}
}
