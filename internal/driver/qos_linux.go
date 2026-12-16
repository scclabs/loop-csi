//go:build linux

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
	"fmt"

	"golang.org/x/sys/unix"
)

// LinuxQoSManager applies cgroup v2 io.max limits for pods on Linux nodes.
type LinuxQoSManager struct {
	Root  string
	cache podCgroupCache
}

var _ QoSManager = (*LinuxQoSManager)(nil)

// NewQoSManager returns a cgroup v2 QoSManager rooted at cgroupRoot.
func NewQoSManager(cgroupRoot string) QoSManager {
	if cgroupRoot == "" {
		cgroupRoot = DefaultCgroupRoot
	}
	return &LinuxQoSManager{Root: cgroupRoot}
}

func (m *LinuxQoSManager) writer() qosIOMaxWriter {
	return qosIOMaxWriter{root: m.Root, statDev: statBlockDevice, cache: &m.cache}
}

// Apply sets per-device cgroup v2 io.max limits for podUID.
func (m *LinuxQoSManager) Apply(podUID, devPath string, limits QoSLimits) error {
	return m.writer().apply(podUID, devPath, limits)
}

// Clear resets per-device cgroup v2 io.max limits to max for podUID.
func (m *LinuxQoSManager) Clear(podUID, devPath string) error {
	return m.writer().clear(podUID, devPath)
}

func statBlockDevice(devPath string) (major, minor uint32, err error) {
	resolved, err := resolveBlockOrLoopDevice(devPath)
	if err != nil {
		return 0, 0, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(resolved, &st); err != nil {
		return 0, 0, fmt.Errorf("stat %s: %w", resolved, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, 0, fmt.Errorf("%s is not a block device", resolved)
	}
	return unix.Major(st.Rdev), unix.Minor(st.Rdev), nil
}
