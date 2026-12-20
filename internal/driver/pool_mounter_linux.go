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
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

type linuxPoolMounterOps struct{}

func newPoolMounterOps() (poolMounterOps, error) {
	return linuxPoolMounterOps{}, nil
}

func (linuxPoolMounterOps) CheckPool(p Pool, allowUnshared bool) error {
	return CheckPool(p, allowUnshared)
}

func (linuxPoolMounterOps) IsMounted(path string) (bool, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	st := parseMountTable(data)[filepath.Clean(path)]
	return st.Mounted, nil
}

func (linuxPoolMounterOps) StatIdentity(path string) (fileIdentity, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return fileIdentity{}, err
	}
	return fileIdentity{Dev: uint64(st.Dev), Ino: st.Ino}, nil //nolint:unconvert // Dev width differs across Linux architectures.
}

func (linuxPoolMounterOps) IsSymlink(path string) (bool, error) {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return st.Mode()&os.ModeSymlink != 0, nil
}

func (linuxPoolMounterOps) MkdirAll(path string) error {
	return os.MkdirAll(path, 0o755)
}

func (linuxPoolMounterOps) BindMountPrivate(source, target string) error {
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind mount %s -> %s: %w", source, target, err)
	}
	if err := unix.Mount("", target, "", unix.MS_PRIVATE, ""); err != nil {
		_ = unix.Unmount(target, unix.MNT_DETACH)
		return fmt.Errorf("set private mount propagation on %s: %w", target, err)
	}
	return nil
}

func (linuxPoolMounterOps) Unmount(target string, lazy bool) error {
	flags := 0
	if lazy {
		flags = unix.MNT_DETACH
	}
	err := unix.Unmount(target, flags)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

func (linuxPoolMounterOps) IsStaleMountErr(err error) bool {
	return errors.Is(err, unix.ESTALE) ||
		errors.Is(err, unix.EIO) ||
		errors.Is(err, unix.ENOTCONN) ||
		errors.Is(err, unix.ENOENT) ||
		errors.Is(err, os.ErrNotExist)
}
