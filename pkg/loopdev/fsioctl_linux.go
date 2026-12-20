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

package loopdev

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Filesystem ioctls golang.org/x/sys does not export (linux/fs.h).
const (
	ioctlFIFREEZE = 0xC0045877 // _IOWR('X', 119, int)
	ioctlFITHAW   = 0xC0045878 // _IOWR('X', 120, int)
	ioctlFITRIM   = 0xC0185879 // _IOWR('X', 121, struct fstrim_range)
)

type fstrimRange struct {
	Start  uint64
	Len    uint64
	MinLen uint64
}

func openMountRoot(mountpoint string) (*os.File, bool, error) {
	f, err := os.OpenFile(mountpoint, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, false, fmt.Errorf("open %s: %w", mountpoint, err)
	}
	var sx unix.Statx_t
	if err := unix.Statx(int(f.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_BASIC_STATS, &sx); err == nil &&
		sx.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		return f, sx.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0, nil
	}
	// Fail closed when statx is unavailable or does not report
	// STATX_ATTR_MOUNT_ROOT: verify mountpoint is on a different device than
	// its parent so FIFREEZE can never freeze the host root/kubelet filesystem.
	return f, isMountRootByDev(f, mountpoint), nil
}

func isMountRootByDev(f *os.File, mountpoint string) bool {
	clean := filepath.Clean(mountpoint)
	if clean == "/" || clean == "." {
		return false
	}
	var dirSt, parentSt unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &dirSt); err != nil {
		return false
	}
	if err := unix.Lstat(filepath.Dir(clean), &parentSt); err != nil {
		return false
	}
	return dirSt.Dev != parentSt.Dev
}

// Thaw unfreezes the filesystem mounted at mountpoint. A filesystem that is
// not frozen (or a directory that is no longer a mount point) is not an error:
// the node plugin calls Thaw defensively before every unmount because a freeze
// helper killed with SIGKILL leaves the filesystem frozen and an unmount of a
// frozen filesystem hangs.
func Thaw(mountpoint string) error {
	f, isMount, err := openMountRoot(mountpoint)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if !isMount {
		return nil
	}
	err = unix.IoctlSetInt(int(f.Fd()), ioctlFITHAW, 0)
	if err != nil && !errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("FITHAW %s: %w", mountpoint, err)
	}
	return nil
}

// Trim discards free filesystem blocks so the loop device punches holes in
// the backing image. It returns the number of bytes the filesystem reported
// as trimmed. Backends without hole punching return an error the caller is
// expected to log and ignore.
func Trim(mountpoint string, minLen uint64) (uint64, error) {
	f, isMount, err := openMountRoot(mountpoint)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	if !isMount {
		return 0, fmt.Errorf("FITRIM %s: not a mount point", mountpoint)
	}
	r := fstrimRange{Len: ^uint64(0), MinLen: minLen}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), ioctlFITRIM, uintptr(unsafe.Pointer(&r)))
	if errno != 0 {
		return 0, fmt.Errorf("FITRIM %s: %w", mountpoint, errno)
	}
	return r.Len, nil
}

// Freeze freezes the filesystem mounted at mountpoint (flushing dirty pages
// and pausing writes until Thaw is called). Used by the CSI node plugin during
// live snapshot copies so workload pods never need CAP_SYS_ADMIN.
func Freeze(mountpoint string) error {
	f, isMount, err := openMountRoot(mountpoint)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if !isMount {
		return fmt.Errorf("FIFREEZE %s: not a mount point", mountpoint)
	}
	if err := unix.IoctlSetInt(int(f.Fd()), ioctlFIFREEZE, 0); err != nil {
		return fmt.Errorf("FIFREEZE %s: %w", mountpoint, err)
	}
	return nil
}
