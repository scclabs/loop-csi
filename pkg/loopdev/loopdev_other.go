//go:build !linux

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

	"golang.org/x/sys/unix"
)

// ErrUnsupported is returned on platforms without loop devices.
var ErrUnsupported = errors.New("loop devices are only supported on Linux")

// Available reports that loop devices are not supported outside Linux.
func Available() error { return ErrUnsupported }

// AttachFile is not supported outside Linux.
func AttachFile(*os.File, Options) (*Device, *os.File, error) { return nil, nil, ErrUnsupported }

// OpenBacking opens path without O_DIRECT outside Linux so callers and tests
// can exercise locking while preserving symlink and regular-file checks.
func OpenBacking(path string, readOnly, _ bool) (*os.File, error) {
	flags := unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	if readOnly {
		flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	}
	f, err := os.OpenFile(path, flags, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("backing path %s is not a regular file", path)
	}
	return f, nil
}

// Detach is not supported outside Linux.
func Detach(string) error { return ErrUnsupported }

// SetCapacity is not supported outside Linux.
func SetCapacity(string) error { return ErrUnsupported }

// FindByBackingFile is not supported outside Linux.
func FindByBackingFile(string) ([]Device, error) { return nil, ErrUnsupported }

// IsBackingFile is not supported outside Linux.
func IsBackingFile(string, string) (bool, error) { return false, ErrUnsupported }

// Thaw is not supported outside Linux.
func Thaw(string) error { return ErrUnsupported }

// Trim is not supported outside Linux.
func Trim(string, uint64) (uint64, error) { return 0, ErrUnsupported }

// Freeze is not supported outside Linux.
func Freeze(string) error { return ErrUnsupported }

// EmergencyShutdown is not supported outside Linux.
func EmergencyShutdown(string) error { return ErrUnsupported }

// SetBlockReadOnly is not supported outside Linux.
func SetBlockReadOnly(string) error { return ErrUnsupported }
