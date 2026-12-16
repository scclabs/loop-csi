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
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// openat2Unsupported is set once the kernel reports that openat2(2) is not
// available (before 5.6), so later opens go straight to the fallback.
var openat2Unsupported atomic.Bool

const (
	maxOpenat2EAGAIN = 16
	opOpenat2        = "openat2"
)

// openBeneath opens rel inside root in one kernel path walk that refuses
// symlinks, magic links and any escape from root, so no component can be
// swapped for a symlink between a check and the open. ok is false when
// openat2 is unavailable; the caller then falls back to O_NOFOLLOW on the
// last component.
//
// The root is opened per call rather than held: a held descriptor would keep
// pointing at the old directory after the shared filesystem is remounted.
func openBeneath(root, rel string, flags int) (f *os.File, ok bool, err error) {
	if openat2Unsupported.Load() {
		return nil, false, nil
	}
	path := root + string(os.PathSeparator) + rel
	dirfd, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, true, &os.PathError{Op: "open", Path: root, Err: err}
	}
	defer func() { _ = unix.Close(dirfd) }()
	how := unix.OpenHow{
		Flags:   uint64(flags | unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK),
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	}
	eagain := 0
	for {
		fd, err := unix.Openat2(dirfd, rel, &how)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			// Bound EAGAIN retries so O_NONBLOCK on a file undergoing an NFS
			// delegation / F_SETLEASE break or a special file cannot spin forever.
			eagain++
			if eagain > maxOpenat2EAGAIN {
				return nil, true, &os.PathError{Op: opOpenat2, Path: path, Err: err}
			}
			time.Sleep(time.Millisecond)
			continue
		case errors.Is(err, unix.ENOSYS):
			openat2Unsupported.Store(true)
			return nil, false, nil
		case errors.Is(err, unix.ELOOP), errors.Is(err, unix.EXDEV):
			return nil, true, &os.PathError{Op: opOpenat2, Path: path, Err: ErrSymlink}
		case err != nil:
			return nil, true, &os.PathError{Op: opOpenat2, Path: path, Err: err}
		}
		return os.NewFile(uintptr(fd), path), true, nil
	}
}
