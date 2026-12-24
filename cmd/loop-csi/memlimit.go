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
	"slices"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
)

const (
	minAutoMemLimitCgroupBytes int64 = 64 << 20 // 64 MiB
	maxAutoMemLimitCgroupBytes int64 = 1 << 50  // ignore cgroup v1 unlimited sentinel (~8 EiB)
	autoMemLimitNumerator      int64 = 80
	autoMemLimitDenominator    int64 = 100
	defaultProcSelfCgroup            = "/proc/self/cgroup"
)

// configureAutoMemLimit sets Go's soft memory limit (GOMEMLIMIT) to 80% of the
// container's cgroup memory limit when GOMEMLIMIT is not explicitly provided.
// This ensures Go GC reclaims pooled NBD buffers before the kernel OOM killer
// terminates the node plugin during burst writes.
func configureAutoMemLimit(cgroupRoot string, log logr.Logger) int64 {
	return configureAutoMemLimitFrom(cgroupRoot, defaultProcSelfCgroup, log)
}

func configureAutoMemLimitFrom(cgroupRoot, procCgroupPath string, log logr.Logger) int64 {
	if strings.TrimSpace(os.Getenv("GOMEMLIMIT")) != "" {
		return 0
	}
	if cgroupRoot == "" {
		return 0
	}
	cgroupBytes, ok := readCgroupMemoryLimitFrom(cgroupRoot, procCgroupPath)
	if !ok {
		return 0
	}
	target := cgroupBytes * autoMemLimitNumerator / autoMemLimitDenominator
	debug.SetMemoryLimit(target)
	log.Info("Configured Go memory limit from cgroup",
		"cgroupMemoryLimitBytes", cgroupBytes, "goMemLimitBytes", target)
	return target
}

func readCgroupMemoryLimitFrom(cgroupRoot, procCgroupPath string) (int64, bool) {
	v2Rel, v1Rel := parseProcCgroupPaths(procCgroupPath)
	best := int64(0)
	record := func(v int64, ok bool) {
		if ok && (best == 0 || v < best) {
			best = v
		}
	}

	// Check cgroup v2: walk from this container's cgroup up to cgroupRoot so
	// both cgroup-namespaced containers (0::/) and hostPath-/sys/fs/cgroup
	// DaemonSets (0::/kubepods.slice/.../cri-containerd-*.scope) resolve their
	// effective memory.max.
	record(walkCgroupMemFile(cgroupRoot, v2Rel, "memory.max"))
	if v2Rel != "" {
		record(parseCgroupMemFile(filepath.Join(cgroupRoot, "memory.max")))
	}
	if best > 0 {
		return best, true
	}

	// Fallback to cgroup v1 memory hierarchy.
	v1Root := filepath.Join(cgroupRoot, "memory")
	record(walkCgroupMemFile(v1Root, v1Rel, "memory.limit_in_bytes"))
	if v1Rel != "" {
		record(parseCgroupMemFile(filepath.Join(v1Root, "memory.limit_in_bytes")))
	}
	return best, best > 0
}

func parseProcCgroupPaths(procCgroupPath string) (v2Rel, v1MemRel string) {
	if procCgroupPath == "" {
		return "", ""
	}
	b, err := os.ReadFile(procCgroupPath)
	if err != nil {
		return "", ""
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		id, controllers, rel := parts[0], parts[1], cleanCgroupRelPath(parts[2])
		if id == "0" && controllers == "" {
			v2Rel = rel
			continue
		}
		if slices.Contains(strings.Split(controllers, ","), "memory") {
			v1MemRel = rel
		}
	}
	return v2Rel, v1MemRel
}

func cleanCgroupRelPath(raw string) string {
	cleaned := filepath.Clean("/" + strings.TrimSpace(raw))
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "." {
		return ""
	}
	return cleaned
}

func walkCgroupMemFile(root, rel, filename string) (int64, bool) {
	cleanRoot := filepath.Clean(root)
	cur := cleanRoot
	if rel != "" {
		cur = filepath.Join(cleanRoot, rel)
	}
	best := int64(0)
	for {
		if v, ok := parseCgroupMemFile(filepath.Join(cur, filename)); ok && (best == 0 || v < best) {
			best = v
		}
		if cur == cleanRoot {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur || !strings.HasPrefix(parent, cleanRoot) {
			break
		}
		cur = parent
	}
	return best, best > 0
}

func parseCgroupMemFile(p string) (int64, bool) {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0, false
	}
	raw := strings.TrimSpace(string(b))
	if raw == "" || raw == "max" {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < minAutoMemLimitCgroupBytes || v >= maxAutoMemLimitCgroupBytes {
		return 0, false
	}
	return v, true
}
