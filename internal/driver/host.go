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
	"io"
	"os"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// Usage is filesystem usage for NodeGetVolumeStats.
type Usage struct {
	TotalBytes, AvailableBytes, UsedBytes int64
	TotalInodes, FreeInodes, UsedInodes   int64
}

// MountState describes a path in the mount table.
type MountState struct {
	Mounted  bool
	ReadOnly bool
}

// Host is everything the node plugin does to the kernel. The Linux
// implementation is LinuxHost; tests substitute a fake.
type Host interface {
	OpenBacking(path string, readOnly, directIO bool) (*os.File, error)
	// Attach binds an open image to a loop device and returns the device
	// together with an open handle that keeps it bound until closed.
	Attach(f *os.File, opts loopdev.Options) (*loopdev.Device, io.Closer, error)
	FindLoops(image string) ([]loopdev.Device, error)
	LoopMatches(dev, image string) (bool, error)
	Detach(dev string) error
	SetCapacity(dev string) error
	// MountFS mounts an ext4 or xfs filesystem on dev at target.
	MountFS(dev, target, fsType string, options []string) error
	// BindMount bind-mounts a directory source onto a directory target.
	BindMount(source, target string, readOnly bool) error
	// BindMountFile bind-mounts a regular file or block device node onto a
	// regular file target.
	BindMountFile(source, target string, readOnly bool) error
	Unmount(target string) error
	MountState(path string) (MountState, error)
	Freeze(path string) error
	Thaw(path string) error
	Trim(path string, minLen uint64) (uint64, error)
	Statfs(path string) (Usage, error)
}

// NBDHost is an optional Host extension implemented on Linux hosts to attach
// images through multi-connection userspace NBD (avoiding GPFS buffered loop
// serialization while preserving userspace O_DIRECT safety).
type NBDHost interface {
	NBDAvailable() error
	OpenNBDBacking(path string, readOnly, directIO bool) (*os.File, error)
	AttachNBD(f *os.File, opts nbddev.Options) (*nbddev.Device, error)
	ReconnectNBD(devPath string, f *os.File, opts nbddev.Options) (*nbddev.Device, error)
	ResizeNBD(devPath string, newSize int64) error
	DetachNBD(devPath string) error
	DetachNBDMatching(devPath, image, backendID string) error
	NBDMatches(devPath, image string) (bool, error)
	FenceNBD(devPath string) error
	SetNBDCoalesceMemoryLimit(limitBytes int64)
	CloseNBD()
}

// SelfFenceHost is an optional Host extension implemented on Linux hosts to
// enforce local read-only remounts / emergency shutdowns / block read-only
// fencing on lease loss and detect forced XFS filesystem shutdowns.
type SelfFenceHost interface {
	RemountReadOnly(target string) error
	FenceBlockDevice(devPath string) error
	CheckFSHealth(path string, fsType FSType) error
}
