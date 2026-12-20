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
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// LinuxHost is the production Host.
type LinuxHost struct {
	nbd *nbddev.Manager
}

var (
	_ Host          = (*LinuxHost)(nil)
	_ NBDHost       = (*LinuxHost)(nil)
	_ SelfFenceHost = (*LinuxHost)(nil)

	linuxHostNBDMu sync.Mutex
)

// NewHost returns the production Host.
func NewHost() (Host, error) {
	return &LinuxHost{nbd: nbddev.NewManager()}, nil
}

func (h *LinuxHost) nbdManager() *nbddev.Manager {
	linuxHostNBDMu.Lock()
	defer linuxHostNBDMu.Unlock()
	if h.nbd == nil {
		h.nbd = nbddev.NewManager()
	}
	return h.nbd
}

// NBDAvailable reports whether Linux NBD devices can be attached on this node.
func (LinuxHost) NBDAvailable() error { return nbddev.Available() }

// OpenNBDBacking opens an image file for serving via NBD.
func (LinuxHost) OpenNBDBacking(path string, readOnly, directIO bool) (*os.File, error) {
	return nbddev.OpenBacking(path, readOnly, directIO)
}

// AttachNBD attaches an open image file to a multi-connection NBD block device.
func (h *LinuxHost) AttachNBD(f *os.File, opts nbddev.Options) (*nbddev.Device, error) {
	return h.nbdManager().AttachFile(f, opts)
}

// ReconnectNBD reconnects an existing paused netlink NBD device after restart.
func (h *LinuxHost) ReconnectNBD(devPath string, f *os.File, opts nbddev.Options) (*nbddev.Device, error) {
	return h.nbdManager().Reconnect(devPath, f, opts)
}

// ResizeNBD updates an attached NBD block device's size online.
func (h *LinuxHost) ResizeNBD(devPath string, newSize int64) error {
	return h.nbdManager().Resize(devPath, newSize)
}

// DetachNBD disconnects and releases an attached NBD block device.
func (h *LinuxHost) DetachNBD(devPath string) error {
	return h.nbdManager().Detach(devPath)
}

// DetachNBDMatching disconnects devPath only when it belongs to image/backendID.
func (h *LinuxHost) DetachNBDMatching(devPath, image, backendID string) error {
	return h.nbdManager().DetachMatching(devPath, image, backendID)
}

// NBDMatches reports whether devPath is currently served for image.
func (h *LinuxHost) NBDMatches(devPath, image string) (bool, error) {
	return h.nbdManager().IsBackingFile(devPath, image)
}

// FenceNBD blocks all mutating I/O on devPath during local self-fencing.
func (h *LinuxHost) FenceNBD(devPath string) error {
	return h.nbdManager().Fence(devPath)
}

// SetNBDCoalesceMemoryLimit configures the node-wide NBD coalescer memory cap.
func (h *LinuxHost) SetNBDCoalesceMemoryLimit(limitBytes int64) {
	h.nbdManager().SetCoalesceMemoryLimit(limitBytes)
}

// CloseNBD stops all in-process NBD servers on plugin shutdown.
func (h *LinuxHost) CloseNBD() {
	linuxHostNBDMu.Lock()
	mgr := h.nbd
	linuxHostNBDMu.Unlock()
	if mgr != nil {
		mgr.Close()
	}
}

// OpenBacking opens an image for attaching.
func (LinuxHost) OpenBacking(path string, readOnly, directIO bool) (*os.File, error) {
	return loopdev.OpenBacking(path, readOnly, directIO)
}

// Attach binds f to a loop device.
func (LinuxHost) Attach(f *os.File, opts loopdev.Options) (*loopdev.Device, io.Closer, error) {
	d, h, err := loopdev.AttachFile(f, opts)
	if err != nil {
		return nil, nil, err
	}
	return d, h, nil
}

// FindLoops lists devices backed by image.
func (LinuxHost) FindLoops(image string) ([]loopdev.Device, error) {
	return loopdev.FindByBackingFile(image)
}

// LoopMatches reports in O(1) whether dev is bound to image.
func (LinuxHost) LoopMatches(dev, image string) (bool, error) {
	return loopdev.IsBackingFile(dev, image)
}

// Detach releases dev.
func (LinuxHost) Detach(dev string) error { return loopdev.Detach(dev) }

// SetCapacity refreshes the size of dev.
func (LinuxHost) SetCapacity(dev string) error { return loopdev.SetCapacity(dev) }

// MountFS mounts an ext4 or xfs filesystem on a loop or validated mapper block
// device dev at target.
func (LinuxHost) MountFS(dev, target, fsType string, options []string) error {
	mountDev, err := resolveBlockOrLoopDevice(dev)
	if err != nil {
		return err
	}
	ft, err := ParseFSType(fsType)
	if err != nil {
		return err
	}
	if st, lErr := os.Lstat(target); lErr == nil && st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("mount target %s: %w", target, ErrSymlink)
	}
	flags, data := parseMountOptions(options)
	if err := unix.Mount(mountDev, target, string(ft), flags, strings.Join(data, ",")); err != nil {
		return fmt.Errorf("mount %s on %s: %w", mountDev, target, err)
	}
	return nil
}

func parseMountOptions(options []string) (uintptr, []string) {
	var flags uintptr
	var data []string
	for _, o := range options {
		switch o {
		case optNoatime:
			flags |= unix.MS_NOATIME
		case mountOptRelatime:
			flags |= unix.MS_RELATIME
		case mountOptStrictatime:
			flags |= unix.MS_STRICTATIME
		case mountOptNodiratime:
			flags |= unix.MS_NODIRATIME
		case mountOptNodev:
			flags |= unix.MS_NODEV
		case mountOptNosuid:
			flags |= unix.MS_NOSUID
		case mountOptNoexec:
			flags |= unix.MS_NOEXEC
		case "ro":
			flags |= unix.MS_RDONLY
		case "rw":
			flags &^= unix.MS_RDONLY
		case mountOptSync:
			flags |= unix.MS_SYNCHRONOUS
		case mountOptDirsync:
			flags |= unix.MS_DIRSYNC
		default:
			data = append(data, o)
		}
	}
	return flags, data
}

// BindMount binds source onto target, optionally read-only.
func (LinuxHost) BindMount(source, target string, readOnly bool) error {
	if st, err := os.Lstat(source); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("bind source %s: %w", source, ErrSymlink)
	}
	if st, err := os.Lstat(target); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("bind target %s: %w", target, ErrSymlink)
	}
	if readOnly {
		return bindMountReadOnly(source, target, true)
	}
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind %s on %s: %w", source, target, err)
	}
	return nil
}

// bindMountReadOnly attaches a read-only bind mount of source at target.
//
// On Linux 5.12+, it uses open_tree(OPEN_TREE_CLONE) + mount_setattr +
// move_mount instead of MS_BIND followed by MS_BIND|MS_REMOUNT|MS_RDONLY.
// In a CSI node container with Bidirectional mount propagation to the host,
// MS_REMOUNT only updates the container's own vfsmount and never propagates
// MS_RDONLY to the host copy (leaving submounts like raw disk.img writable
// inside workload pods). Attaching an already-MOUNT_ATTR_RDONLY detached
// mount tree propagates ro atomically to the host, and MS_PRIVATE prevents
// nested mounts under target from propagating back into source or sibling targets.
func bindMountReadOnly(source, target string, noDev bool) error {
	fd, err := unix.OpenTree(unix.AT_FDCWD, source,
		unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC|unix.AT_SYMLINK_NOFOLLOW)
	if err == nil {
		defer func() { _ = unix.Close(fd) }()
		attrSet := uint64(unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID)
		if noDev {
			attrSet |= unix.MOUNT_ATTR_NODEV
		}
		attr := unix.MountAttr{
			Attr_set:    attrSet,
			Propagation: unix.MS_PRIVATE,
		}
		err = unix.MountSetattr(fd, "", unix.AT_EMPTY_PATH, &attr)
		if err == nil {
			// Omitting MOVE_MOUNT_T_SYMLINKS ensures target trailing symlinks are not followed.
			if mErr := unix.MoveMount(fd, "", unix.AT_FDCWD, target, unix.MOVE_MOUNT_F_EMPTY_PATH); mErr != nil {
				if errors.Is(mErr, unix.ELOOP) {
					return fmt.Errorf("bind target %s: %w", target, ErrSymlink)
				}
				return fmt.Errorf("bind %s on %s: %w", source, target, mErr)
			}
			return nil
		}
		if !errors.Is(err, unix.ENOSYS) {
			return fmt.Errorf("configure read-only bind %s on %s: %w", source, target, err)
		}
	} else if !errors.Is(err, unix.ENOSYS) {
		if errors.Is(err, unix.ELOOP) {
			return fmt.Errorf("bind source %s: %w", source, ErrSymlink)
		}
		return fmt.Errorf("open mount tree %s: %w", source, err)
	}

	// Fallback for kernels older than Linux 5.12 lacking open_tree/mount_setattr.
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind %s on %s: %w", source, target, err)
	}
	flags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_RDONLY | unix.MS_NOSUID)
	if noDev {
		flags |= unix.MS_NODEV
	}
	if err := unix.Mount("", target, "", flags, ""); err != nil {
		_ = unix.Unmount(target, unix.UMOUNT_NOFOLLOW)
		return fmt.Errorf("remount %s read-only: %w", target, err)
	}
	// Do not switch directory targets (noDev==true, e.g. ModeRaw stageDir) to
	// MS_PRIVATE after attaching: severing peer propagation on target would
	// prevent subsequent submounts (target/disk.img) from propagating to host.
	if !noDev {
		_ = unix.Mount("", target, "", unix.MS_PRIVATE, "")
	}
	return nil
}

// BindMountFile bind-mounts a regular file or block device source (including a
// validated /dev/mapper/loop-csi-* symlink to /dev/dm-*) onto a regular file
// target without unsafe symlink traversal.
func (LinuxHost) BindMountFile(source, target string, readOnly bool) error {
	if err := validateCleanNoDotDotAbs(source, "bind source"); err != nil {
		return err
	}
	mountSource := source
	if isValidMapperDevicePath(source) {
		resolved, err := resolveMapperDevice(source)
		if err != nil {
			return err
		}
		mountSource = resolved
	} else {
		srcInfo, err := os.Lstat(source)
		if err != nil {
			return fmt.Errorf("bind source %s: %w", source, err)
		}
		if srcInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("bind source %s: %w", source, ErrSymlink)
		}
		if srcInfo.IsDir() || (!srcInfo.Mode().IsRegular() && !isBlockDevice(srcInfo.Mode())) {
			return fmt.Errorf("bind source %s must be a regular file or block device", source)
		}
	}
	cleanTarget, err := ensureBindFileTarget(target)
	if err != nil {
		return err
	}
	if readOnly {
		// Omit MOUNT_ATTR_NODEV / MS_NODEV on file/block device bind mounts so
		// opening a read-only block device target does not fail with EACCES.
		return bindMountReadOnly(mountSource, cleanTarget, false)
	}
	if err := unix.Mount(mountSource, cleanTarget, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind %s on %s: %w", mountSource, cleanTarget, err)
	}
	return nil
}

func validateCleanNoDotDotAbs(p, label string) error {
	if err := checkCleanAbsPath(p); err != nil {
		return err
	}
	if !filepath.IsAbs(p) {
		return fmt.Errorf("%s %q must be an absolute path", label, p)
	}
	for part := range strings.SplitSeq(p, string(filepath.Separator)) {
		if part == ".." {
			return fmt.Errorf("%s %q must not contain '..'", label, p)
		}
	}
	return nil
}

func ensureBindFileTarget(target string) (string, error) {
	if err := validateCleanNoDotDotAbs(target, "bind target"); err != nil {
		return "", err
	}
	clean := filepath.Clean(target)
	if clean == "/" {
		return "", fmt.Errorf("bind target must not be '/'")
	}
	parent := filepath.Dir(clean)
	if pst, err := os.Lstat(parent); err == nil {
		if pst.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("bind target parent %s: %w", parent, ErrSymlink)
		}
		if !pst.IsDir() {
			return "", fmt.Errorf("bind target parent %s is not a directory", parent)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(parent, 0o750); mkErr != nil {
			return "", fmt.Errorf("create bind target parent %s: %w", parent, mkErr)
		}
	} else {
		return "", err
	}
	if st, err := os.Lstat(clean); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("bind target %s: %w", clean, ErrSymlink)
		}
		if st.IsDir() {
			return "", fmt.Errorf("bind target %s is a directory", clean)
		}
		return clean, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	f, err := os.OpenFile(clean, os.O_CREATE|os.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return "", fmt.Errorf("bind target %s: %w", clean, ErrSymlink)
		}
		return "", fmt.Errorf("create bind target %s: %w", clean, err)
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return clean, nil
}

// Unmount unmounts target; a path that is not mounted or does not exist is
// not an error.
func (LinuxHost) Unmount(target string) error {
	err := unix.Unmount(target, unix.UMOUNT_NOFOLLOW)
	if err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	return fmt.Errorf("unmount %s: %w", target, err)
}

// MountState looks path up in the cached /proc/self/mountinfo table. It checks
// the cleaned path directly before falling back to filepath.EvalSymlinks so
// steady-state lookups on canonical kubelet/state paths avoid walking every
// ancestor component with Lstat.
func (LinuxHost) MountState(path string) (MountState, error) {
	clean := filepath.Clean(path)
	st, err := procMountTable.lookup(clean)
	if err != nil {
		return MountState{}, err
	}
	if st.Mounted {
		return st, nil
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if errors.Is(err, os.ErrNotExist) {
		return MountState{}, nil
	}
	if err != nil {
		return MountState{}, err
	}
	if resolved == clean {
		return MountState{}, nil
	}
	return procMountTable.lookup(resolved)
}

// Freeze freezes the filesystem at path so a live snapshot copy is consistent.
func (LinuxHost) Freeze(path string) error { return loopdev.Freeze(path) }

// Thaw unfreezes the filesystem at path.
func (LinuxHost) Thaw(path string) error { return loopdev.Thaw(path) }

// Trim discards free blocks of the filesystem at path.
func (LinuxHost) Trim(path string, minLen uint64) (uint64, error) { return loopdev.Trim(path, minLen) }

// RemountReadOnly remounts an active filesystem mount read-only to self-fence
// local writes after a node fails to renew its lease before TTL expiry. When
// open writable file descriptors cause MS_REMOUNT|MS_RDONLY to fail with EBUSY,
// it falls back to FS_IOC_GOINGDOWN (NOLOGFLUSH) so active writers are fenced
// immediately without waiting on unresponsive shared storage.
func (LinuxHost) RemountReadOnly(target string) error {
	if st, err := os.Lstat(target); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("remount target %s: %w", target, ErrSymlink)
	}
	err := unix.Mount("", target, "", unix.MS_REMOUNT|unix.MS_RDONLY, "")
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EBUSY) {
		if shutErr := loopdev.EmergencyShutdown(target); shutErr == nil {
			return nil
		}
	}
	return fmt.Errorf("remount %s read-only: %w", target, err)
}

// FenceBlockDevice marks a validated loop or dm-crypt block device read-only
// via BLKROSET so the kernel rejects further write bios on raw block or
// filesystem-backed loop volumes during self-fencing.
func (LinuxHost) FenceBlockDevice(devPath string) error {
	resolved, err := resolveBlockOrLoopDevice(devPath)
	if err != nil {
		return err
	}
	return loopdev.SetBlockReadOnly(resolved)
}

// CheckFSHealth verifies that a mounted filesystem has not entered a silent
// kernel shutdown state (notably XFS_FORCED_SHUTDOWN, which stays rw in
// /proc/self/mountinfo unlike ext4 errors=remount-ro).
func (LinuxHost) CheckFSHealth(path string, fsType FSType) error {
	if fsType != FSTypeXFS {
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	// On XFS, fsync on the mount root directory returns EIO immediately once
	// xfs_is_shutdown(mp) is true, without creating or modifying any file.
	if err := unix.Fsync(int(f.Fd())); err != nil {
		if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EROFS) {
			return nil
		}
		return err
	}
	return nil
}

// Statfs reports usage of the filesystem at path.
func (LinuxHost) Statfs(path string) (Usage, error) {
	var s unix.Statfs_t
	if err := unix.Statfs(path, &s); err != nil {
		return Usage{}, err
	}
	bs := int64(s.Bsize) //nolint:unconvert // Bsize is int32 on some architectures.
	if bs <= 0 {
		return Usage{}, fmt.Errorf("statfs %s: invalid block size %d", path, bs)
	}
	var usedBlocks uint64
	if s.Blocks > s.Bfree {
		usedBlocks = s.Blocks - s.Bfree
	}
	var usedInodes uint64
	if s.Files > s.Ffree {
		usedInodes = s.Files - s.Ffree
	}
	return Usage{
		TotalBytes:     clampMulBytes(s.Blocks, uint64(bs)),
		AvailableBytes: clampMulBytes(s.Bavail, uint64(bs)),
		UsedBytes:      clampMulBytes(usedBlocks, uint64(bs)),
		TotalInodes:    clampUint64ToInt64(s.Files),
		FreeInodes:     clampUint64ToInt64(s.Ffree),
		UsedInodes:     clampUint64ToInt64(usedInodes),
	}, nil
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
