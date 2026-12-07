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
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/scclabs/loop-csi/pkg/loopdev"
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
	MountExt4(dev, target string, options []string) error
	BindMount(source, target string, readOnly bool) error
	Unmount(target string) error
	MountState(path string) (MountState, error)
	Freeze(path string) error
	Thaw(path string) error
	Trim(path string, minLen uint64) (uint64, error)
	Statfs(path string) (Usage, error)
}

// FSMounter is an optional Host capability for mounting filesystems by type
// (ext4, xfs).
type FSMounter interface {
	MountFS(dev, target, fsType string, options []string) error
}

// FileBindMounter is an optional Host capability for bind-mounting a regular
// file or block device node onto a regular file target.
type FileBindMounter interface {
	BindMountFile(source, target string, readOnly bool) error
}

func mountFS(h Host, dev, target, fsType string, options []string) error {
	if h == nil {
		return errors.New("nil host")
	}
	if m, ok := h.(FSMounter); ok {
		return m.MountFS(dev, target, fsType, options)
	}
	if fsType == "" || strings.EqualFold(fsType, string(FSTypeExt4)) {
		return h.MountExt4(dev, target, options)
	}
	return fmt.Errorf("host %T does not support mounting %s", h, fsType)
}

func bindMountFile(h Host, source, target string, readOnly bool) error {
	if h == nil {
		return errors.New("nil host")
	}
	if b, ok := h.(FileBindMounter); ok {
		return b.BindMountFile(source, target, readOnly)
	}
	return h.BindMount(source, target, readOnly)
}
