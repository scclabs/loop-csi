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
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	loopControl = "/dev/loop-control"
	loopMajor   = 7
	// attachRetries bounds the LOOP_CTL_GET_FREE race with other losetup
	// users: the free device can be claimed between the two ioctls.
	attachRetries = 16
)

// AttachFile binds an open backing file to a free loop device. The kernel
// takes its own reference to the file's open file description, so OFD and
// flock locks taken on file stay held for as long as the device is bound,
// even after the caller closes file or exits.
//
// Unless opts.KeepBound is set, the device is created with
// LO_FLAGS_AUTOCLEAR, so it detaches itself when the last opener goes away: if
// the caller closes the returned device file before a mount takes a
// reference, the device is released, and after a successful mount the device
// lives exactly as long as the mount. The returned device file must be closed
// by the caller once the device is mounted (or on failure). A KeepBound device
// stays bound, and keeps its reference to the backing file, until Detach.
func AttachFile(file *os.File, opts Options) (*Device, *os.File, error) {
	if opts.BlockSize == 0 {
		opts.BlockSize = DefaultBlockSize
	}
	if opts.DirectIO == "" {
		opts.DirectIO = DirectIORequired
	}
	wantDIO := opts.DirectIO != DirectIOOff
	backing := file.Name()

	isGPFS, gpfsErr := isGPFSFile(file)
	if gpfsErr != nil && wantDIO {
		return nil, nil, fmt.Errorf("%s: inspect backing filesystem: %w", backing, gpfsErr)
	}
	if gpfsErr == nil && isGPFS {
		hasODirect, flagErr := hasODirectFlag(file)
		if flagErr != nil {
			return nil, nil, fmt.Errorf("%s: inspect file flags: %w", backing, flagErr)
		}
		if err := validateGPFSDirectIOMode(hasODirect, opts.DirectIO); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", backing, err)
		}
		wantDIO = false
	}

	var lastErr error
	ctl, err := os.OpenFile(loopControl, os.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", loopControl, err)
	}
	defer func() { _ = ctl.Close() }()

	for range attachRetries {
		num, err := getFreeFrom(ctl)
		if err != nil {
			return nil, nil, err
		}
		dev, err := openLoop(num, opts.ReadOnly)
		if err != nil {
			return nil, nil, err
		}
		err = configure(dev, file, opts, wantDIO)
		if errors.Is(err, unix.EBUSY) {
			_ = dev.Close()
			lastErr = err
			continue
		}
		if err != nil {
			_ = dev.Close()
			return nil, nil, fmt.Errorf("configure /dev/loop%d for %s: %w", num, backing, err)
		}
		// Clear any stale BLKROSET flag left on a reused /dev/loopN (for
		// example after self-fencing a previous volume on the same index);
		// LOOP_CONFIGURE updates GD_READ_ONLY but not bdev->bd_read_only.
		if !opts.ReadOnly {
			_ = unix.IoctlSetPointerInt(int(dev.Fd()), unix.BLKROSET, 0)
		}
		info, err := unix.IoctlLoopGetStatus64(int(dev.Fd()))
		if err != nil {
			_ = unix.IoctlSetInt(int(dev.Fd()), unix.LOOP_CLR_FD, 0)
			_ = dev.Close()
			return nil, nil, fmt.Errorf("read back /dev/loop%d status: %w", num, err)
		}
		d := &Device{
			Path:        dev.Name(),
			Number:      num,
			DirectIO:    info.Flags&unix.LO_FLAGS_DIRECT_IO != 0,
			BackingFile: backing,
		}
		if wantDIO && !d.DirectIO && opts.DirectIO == DirectIORequired {
			_ = unix.IoctlSetInt(int(dev.Fd()), unix.LOOP_CLR_FD, 0)
			_ = dev.Close()
			return nil, nil, fmt.Errorf("%s: %w", backing, ErrDirectIOUnavailable)
		}
		if !opts.ReadOnly {
			tuneLoopQueue(num)
		}
		return d, dev, nil
	}
	return nil, nil, fmt.Errorf("no free loop device for %s after %d attempts: %w", backing, attachRetries, lastErr)
}

// OpenBacking opens an image for AttachFile. O_DIRECT on the backing file is
// how current kernels (and losetup --direct-io) request direct I/O;
// filesystems that reject O_DIRECT at open time get a buffered descriptor and
// rely on LO_FLAGS_DIRECT_IO alone, whose effect is verified after
// configuration. On IBM Storage Scale (GPFS), opening a loop backing file
// with O_DIRECT triggers a kernel panic in mmfs26, so dio=true is refused.
func OpenBacking(path string, readOnly, dio bool) (*os.File, error) {
	flags := unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	if readOnly {
		flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	}
	var f *os.File
	var err error
	if dio {
		probe, probeErr := os.OpenFile(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if probeErr != nil {
			return nil, fmt.Errorf("open %s: %w", path, probeErr)
		}
		isGPFS, gpfsErr := isGPFSFile(probe)
		_ = probe.Close()
		if gpfsErr != nil {
			return nil, fmt.Errorf("statfs %s: %w", path, gpfsErr)
		}
		if isGPFS {
			return nil, fmt.Errorf("%s: %w", path, ErrGPFSDirectIOUnsafe)
		}
		f, err = os.OpenFile(path, flags|unix.O_DIRECT, 0)
		if err != nil && !errors.Is(err, unix.EINVAL) {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		if f != nil {
			if gpfsAfter, afterErr := isGPFSFile(f); afterErr != nil || gpfsAfter {
				_ = f.Close()
				if afterErr != nil {
					return nil, fmt.Errorf("statfs %s: %w", path, afterErr)
				}
				return nil, fmt.Errorf("%s: %w", path, ErrGPFSDirectIOUnsafe)
			}
		}
	}
	if f == nil {
		f, err = os.OpenFile(path, flags, 0)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
	}
	st, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat %s: %w", path, statErr)
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("backing path %s is not a regular file", path)
	}
	return f, nil
}

func isGPFSFile(f *os.File) (bool, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return false, err
	}
	return int64(st.Type) == GPFSSuperMagic, nil //nolint:unconvert // Type width differs across Linux architectures.
}

func hasODirectFlag(f *os.File) (bool, error) {
	flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	if err != nil {
		return false, err
	}
	return flags&unix.O_DIRECT != 0, nil
}

// Available reports whether loop devices can be allocated: the kernel provides
// LOOP_CONFIGURE and /dev/loop-control exists and opens read-write.
func Available() error {
	if !SupportsLoopConfigure() {
		return errors.New("LOOP_CONFIGURE is unavailable: Linux kernel >= 5.8 is required")
	}
	ctl, err := os.OpenFile(loopControl, os.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", loopControl, err)
	}
	return ctl.Close()
}

func getFreeFrom(ctl *os.File) (int, error) {
	n, err := unix.IoctlRetInt(int(ctl.Fd()), unix.LOOP_CTL_GET_FREE)
	if err != nil {
		return 0, fmt.Errorf("LOOP_CTL_GET_FREE: %w", err)
	}
	return n, nil
}

// tuneLoopQueue applies best-effort block queue optimizations for attached loop
// devices: enabling blk-mq request merging (loop defaults to nomerges=2),
// disabling writeback throttling stalls on remote/shared filesystems, and
// increasing nr_requests. Errors are ignored because /sys may be read-only or
// filtered in some container environments.
func tuneLoopQueue(num int) {
	base := fmt.Sprintf("/sys/block/loop%d/queue", num)
	for _, kv := range []struct {
		name  string
		value string
	}{
		{"nomerges", "0"},
		{"wbt_lat_usec", "0"},
		{"nr_requests", "256"},
	} {
		_ = os.WriteFile(filepath.Join(base, kv.name), []byte(kv.value), 0)
	}
}

func parseSysfsDev(raw string) (maj, minor uint32, ok bool) {
	majStr, minStr, found := strings.Cut(strings.TrimSpace(raw), ":")
	if !found {
		return 0, 0, false
	}
	majV, err1 := strconv.ParseUint(majStr, 10, 32)
	minV, err2 := strconv.ParseUint(minStr, 10, 32)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return uint32(majV), uint32(minV), true
}

func sysfsLoopRdev(sysBlockDir string, num int) (uint64, bool) {
	b, err := os.ReadFile(filepath.Join(sysBlockDir, fmt.Sprintf("loop%d", num), "dev"))
	if err != nil {
		return 0, false
	}
	maj, minor, ok := parseSysfsDev(string(b))
	if !ok || maj != loopMajor {
		return 0, false
	}
	return unix.Mkdev(maj, minor), true
}

// expectedLoopRdev resolves the kernel major:minor of /dev/loop<num>, honoring
// hosts configured with loop.max_part > 0 (where disk->first_minor = num << fls(max_part)).
func expectedLoopRdev(sysBlockDir, maxPartPath string, num int) uint64 {
	if rdev, ok := sysfsLoopRdev(sysBlockDir, num); ok {
		return rdev
	}
	if b, err := os.ReadFile(maxPartPath); err == nil {
		if mp, pErr := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 32); pErr == nil && mp > 0 {
			shift := bits.Len(uint(mp))
			if shift < 32 {
				return unix.Mkdev(loopMajor, uint32(num)<<shift)
			}
		}
	}
	return unix.Mkdev(loopMajor, uint32(num))
}

// openLoop opens /dev/loopN, creating the node when the plugin's /dev view
// lacks it (devtmpfs inside a container does not always follow the host).
func openLoop(num int, readOnly bool) (*os.File, error) {
	if num < 0 {
		return nil, fmt.Errorf("invalid loop device number %d", num)
	}
	path := fmt.Sprintf("/dev/loop%d", num)
	rdev := expectedLoopRdev("/sys/block", "/sys/module/loop/parameters/max_part", num)
	flags := os.O_RDWR
	if readOnly {
		flags = os.O_RDONLY
	}
	f, err := os.OpenFile(path, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := unix.Mknod(path, unix.S_IFBLK|0o660, int(rdev)); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return nil, fmt.Errorf("mknod %s: %w", path, mkErr)
		}
		f, err = os.OpenFile(path, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("fstat %s: %w", path, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK || st.Rdev != rdev {
		_ = f.Close()
		return nil, fmt.Errorf("%s is not loop block device %d:%d", path, unix.Major(rdev), unix.Minor(rdev))
	}
	return f, nil
}

func configure(dev, backing *os.File, opts Options, dio bool) error {
	var flags uint32
	if !opts.KeepBound {
		flags |= unix.LO_FLAGS_AUTOCLEAR
	}
	if opts.ReadOnly {
		flags |= unix.LO_FLAGS_READ_ONLY
	}
	if dio {
		flags |= unix.LO_FLAGS_DIRECT_IO
	}
	cfg := &unix.LoopConfig{
		Fd:   uint32(backing.Fd()),
		Size: opts.BlockSize,
	}
	cfg.Info.Flags = flags
	setFileName(&cfg.Info, backing.Name())

	err := unix.IoctlLoopConfigure(int(dev.Fd()), cfg)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTTY) {
		if !SupportsLoopConfigure() {
			return fmt.Errorf("LOOP_CONFIGURE: %w (kernel >= 5.8 is required)", err)
		}
		return fmt.Errorf("LOOP_CONFIGURE: %w", err)
	}
	return err
}

// SupportsLoopConfigure reports whether the running kernel is new enough
// (>= 5.8) to provide the atomic LOOP_CONFIGURE ioctl. The node plugin checks
// this at startup and refuses to run otherwise.
func SupportsLoopConfigure() bool {
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		return false
	}
	return kernelAtLeast(unix.ByteSliceToString(u.Release[:]), 5, 8)
}

func setFileName(info *unix.LoopInfo64, name string) {
	n := copy(info.File_name[:len(info.File_name)-1], name)
	info.File_name[n] = 0
}

func openLoopDeviceRO(devPath string) (*os.File, error) {
	num, ok := parseLoopIndex(devPath)
	if !ok {
		return nil, fmt.Errorf("invalid loop device path %q", devPath)
	}
	f, err := os.OpenFile(devPath, os.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		// If the kernel device still exists in sysfs after a container restart
		// with a fresh /dev, recreate the node so Detach/SetCapacity/Find work.
		if rdev, exists := sysfsLoopRdev("/sys/block", num); exists {
			if mkErr := unix.Mknod(devPath, unix.S_IFBLK|0o660, int(rdev)); mkErr == nil || errors.Is(mkErr, os.ErrExist) {
				f, err = os.OpenFile(devPath, os.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("fstat %s: %w", devPath, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK || unix.Major(st.Rdev) != loopMajor {
		_ = f.Close()
		return nil, fmt.Errorf("%s is not a loop block device", devPath)
	}
	return f, nil
}

// Detach releases a loop device. A device that is still mounted is only
// marked for autoclear by the kernel and goes away at unmount; a device that
// is already gone is not an error.
func Detach(devPath string) error {
	f, err := openLoopDeviceRO(devPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open %s: %w", devPath, err)
	}
	defer func() { _ = f.Close() }()
	err = unix.IoctlSetInt(int(f.Fd()), unix.LOOP_CLR_FD, 0)
	if err != nil && !errors.Is(err, unix.ENXIO) {
		return fmt.Errorf("LOOP_CLR_FD %s: %w", devPath, err)
	}
	// If the loop device is now unbound (cleared now or auto-cleared on
	// unmount), reset BLKROSET so a previously self-fenced /dev/loopN does
	// not remain stuck read-only for subsequent host users.
	if _, statErr := unix.IoctlLoopGetStatus64(int(f.Fd())); errors.Is(statErr, unix.ENXIO) {
		_ = unix.IoctlSetPointerInt(int(f.Fd()), unix.BLKROSET, 0)
	}
	return nil
}

// SetCapacity makes the device pick up a grown backing file.
func SetCapacity(devPath string) error {
	f, err := openLoopDeviceRO(devPath)
	if err != nil {
		return fmt.Errorf("open %s: %w", devPath, err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.IoctlSetInt(int(f.Fd()), unix.LOOP_SET_CAPACITY, 0); err != nil {
		return fmt.Errorf("LOOP_SET_CAPACITY %s: %w", devPath, err)
	}
	return nil
}

// IsBackingFile reports in O(1) whether devPath is currently bound to the same
// inode as imagePath.
func IsBackingFile(devPath, imagePath string) (bool, error) {
	var imgSt unix.Stat_t
	if err := unix.Lstat(imagePath, &imgSt); err != nil {
		return false, err
	}
	f, err := openLoopDeviceRO(devPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	info, err := unix.IoctlLoopGetStatus64(int(f.Fd()))
	_ = f.Close()
	if err != nil {
		if errors.Is(err, unix.ENXIO) {
			return false, nil
		}
		return false, err
	}
	return info.Device == imgSt.Dev && info.Inode == imgSt.Ino, nil
}

// FindByBackingFile lists the loop devices whose backing file is the same
// inode as path. Matching is by device and inode number, not by name, so it
// works across mount namespaces and bind mounts.
func FindByBackingFile(path string) ([]Device, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	nums, err := candidateLoopNumbers()
	if err != nil {
		return nil, err
	}
	var out []Device
	for _, num := range nums {
		devPath := fmt.Sprintf("/dev/loop%d", num)
		f, err := openLoopDeviceRO(devPath)
		if err != nil {
			continue
		}
		info, err := unix.IoctlLoopGetStatus64(int(f.Fd()))
		_ = f.Close()
		if err != nil {
			continue
		}
		if info.Device != st.Dev || info.Inode != st.Ino {
			continue
		}
		bf := backingFileOf(num)
		if bf == "" {
			bf = unix.ByteSliceToString(info.File_name[:])
		}
		out = append(out, Device{
			Path:        devPath,
			Number:      num,
			DirectIO:    info.Flags&unix.LO_FLAGS_DIRECT_IO != 0,
			BackingFile: bf,
		})
	}
	return out, nil
}

// candidateLoopNumbers returns loop device numbers that may be bound. It
// prefers /sys/block (where unbound devices can be skipped without an ioctl),
// and falls back to /dev/loop* when /sys/block is filtered or virtualized
// (e.g. by an NRI plugin such as resview-nri) and exposes no loop* entries.
func candidateLoopNumbers() ([]int, error) {
	nums, sawSysfsLoop, sysErr := sysfsLoopNumbers("/sys/block")
	if sysErr == nil && sawSysfsLoop {
		return nums, nil
	}
	devNums, devErr := devLoopNumbers("/dev")
	if devErr == nil {
		return devNums, nil
	}
	if sysErr != nil {
		return nil, sysErr
	}
	return nums, nil
}

func sysfsLoopNumbers(sysBlockDir string) ([]int, bool, error) {
	dir, err := os.Open(sysBlockDir)
	if err != nil {
		return nil, false, fmt.Errorf("list %s: %w", sysBlockDir, err)
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		return nil, false, fmt.Errorf("list %s: %w", sysBlockDir, err)
	}
	var out []int
	sawLoop := false
	for _, name := range names {
		if !strings.HasPrefix(name, "loop") {
			continue
		}
		num, err := strconv.Atoi(strings.TrimPrefix(name, "loop"))
		if err != nil {
			continue
		}
		sawLoop = true
		if _, err := os.Stat(filepath.Join(sysBlockDir, name, "loop", "backing_file")); err != nil {
			continue // unbound
		}
		out = append(out, num)
	}
	return out, sawLoop, nil
}

func devLoopNumbers(devDir string) ([]int, error) {
	dir, err := os.Open(devDir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", devDir, err)
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", devDir, err)
	}
	var out []int
	for _, name := range names {
		if !strings.HasPrefix(name, "loop") {
			continue
		}
		num, err := strconv.Atoi(strings.TrimPrefix(name, "loop"))
		if err != nil || num < 0 {
			continue
		}
		out = append(out, num)
	}
	return out, nil
}

func backingFileOf(num int) string {
	b, err := os.ReadFile(fmt.Sprintf("/sys/block/loop%d/loop/backing_file", num))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
