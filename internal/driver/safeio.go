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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// ErrSymlink is returned when a pool path or target traverses a symlink.
var ErrSymlink = errors.New("refusing symlink")

const maxMetadataBytes int64 = 1 << 20 // 1 MiB cap for JSON metadata / freeze files

func checkCleanAbsPath(path string) error {
	if path == "" || strings.ContainsRune(path, 0) {
		return fmt.Errorf("invalid path %q", path)
	}
	return nil
}

// anchorRoots are the directories (pool roots, the node state directory)
// below which every path is opened with openat2 RESOLVE_BENEATH |
// RESOLVE_NO_SYMLINKS. Symlinks above an anchor are the operator's choice
// and are followed.
var anchorRoots atomic.Pointer[[]string]

// registerAnchorRoot adds dir to the anchor roots.
func registerAnchorRoot(dir string) {
	dir = filepath.Clean(dir)
	if !filepath.IsAbs(dir) || dir == "/" {
		return
	}
	for {
		old := anchorRoots.Load()
		var list []string
		if old != nil {
			if slices.Contains(*old, dir) {
				return
			}
			list = slices.Clone(*old)
		}
		list = append(list, dir)
		if anchorRoots.CompareAndSwap(old, &list) {
			return
		}
	}
}

// anchorFor returns the deepest anchor root strictly containing path and the
// path relative to it.
func anchorFor(path string) (root, rel string, ok bool) {
	list := anchorRoots.Load()
	if list == nil {
		return "", "", false
	}
	for _, r := range *list {
		if len(r) > len(root) && strings.HasPrefix(path, r+string(filepath.Separator)) {
			root = r
		}
	}
	if root == "" {
		return "", "", false
	}
	return root, path[len(root)+1:], true
}

// openNoFollowRegular opens a regular file without following symlinks and
// without blocking on FIFOs. Below an anchor root (a pool or the state
// directory) no component may be a symlink: on Linux the whole walk is one
// openat2 call; elsewhere only the last component is checked.
func openNoFollowRegular(path string, flags int) (*os.File, error) {
	if err := checkCleanAbsPath(path); err != nil {
		return nil, err
	}
	var f *os.File
	var err error
	opened := false
	if root, rel, ok := anchorFor(filepath.Clean(path)); ok {
		f, opened, err = openBeneath(root, rel, flags)
		if opened && err != nil {
			return nil, err
		}
	}
	if !opened {
		f, err = os.OpenFile(path, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
		if err != nil {
			if errors.Is(err, unix.ELOOP) {
				return nil, fmt.Errorf("%s: %w", path, ErrSymlink)
			}
			return nil, err
		}
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return f, nil
}

// readFileNoFollow reads up to maxMetadataBytes from a regular file without
// following symlinks.
func readFileNoFollow(path string) ([]byte, error) {
	b, _, err := readFileNoFollowWithMtime(path)
	return b, err
}

func readFileNoFollowWithMtime(path string) ([]byte, time.Time, error) {
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, time.Time{}, err
	}
	mtime := info.ModTime()
	size := info.Size()
	if size > maxMetadataBytes {
		return nil, time.Time{}, fmt.Errorf("%s exceeds %d bytes (%d)", path, maxMetadataBytes, size)
	}
	if size == 0 {
		// Virtual filesystems (kernfs/cgroup2fs/procfs) report st_size == 0 even
		// when read(2) yields data (e.g. /sys/fs/cgroup/cgroup.controllers).
		b, readErr := io.ReadAll(io.LimitReader(f, maxMetadataBytes+1))
		if readErr != nil {
			return nil, time.Time{}, readErr
		}
		if int64(len(b)) > maxMetadataBytes {
			return nil, time.Time{}, fmt.Errorf("%s exceeds %d bytes", path, maxMetadataBytes)
		}
		return b, mtime, nil
	}
	buf := make([]byte, size)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, time.Time{}, err
	}
	return buf[:n], mtime, nil
}

// ensurePoolPathSafe verifies that every existing component from poolRoot down
// to targetPath is inside poolRoot and is not a symlink.
func ensurePoolPathSafe(poolRoot, targetPath string) error {
	if poolRoot == "" || targetPath == "" || strings.ContainsRune(poolRoot, 0) || strings.ContainsRune(targetPath, 0) {
		return fmt.Errorf("invalid path %q for pool root %q", targetPath, poolRoot)
	}
	for part := range strings.SplitSeq(targetPath, string(filepath.Separator)) {
		if part == ".." {
			return fmt.Errorf("path %q must not contain '..'", targetPath)
		}
	}
	poolRoot = filepath.Clean(poolRoot)
	targetPath = filepath.Clean(targetPath)
	var rel string
	if poolRoot == "/" {
		if !strings.HasPrefix(targetPath, "/") || len(targetPath) <= 1 {
			return fmt.Errorf("path %q escapes pool root %q", targetPath, poolRoot)
		}
		rel = targetPath[1:]
	} else {
		prefix := poolRoot + string(filepath.Separator)
		if !strings.HasPrefix(targetPath, prefix) {
			return fmt.Errorf("path %q escapes pool root %q", targetPath, poolRoot)
		}
		rel = targetPath[len(prefix):]
	}
	if rel == "" {
		return fmt.Errorf("path %q escapes pool root %q", targetPath, poolRoot)
	}
	for i := 0; i < len(rel); {
		slash := strings.IndexByte(rel[i:], filepath.Separator)
		var sub string
		if slash < 0 {
			sub = targetPath
			i = len(rel)
		} else {
			end := len(targetPath) - len(rel) + i + slash
			sub = targetPath[:end]
			i += slash + 1
		}
		st, err := os.Lstat(sub)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s: %w", sub, ErrSymlink)
		}
	}
	return nil
}

// validateTargetPath checks that target is a safe, absolute, clean path that
// is not "/" and does not traverse "..". If target exists, it must be a real
// directory (not a symlink).
func validateTargetPath(target string) (string, error) {
	if target == "" || strings.ContainsRune(target, 0) || !filepath.IsAbs(target) {
		return "", fmt.Errorf("target_path must be an absolute path")
	}
	for part := range strings.SplitSeq(target, string(filepath.Separator)) {
		if part == ".." {
			return "", fmt.Errorf("target_path %q must not contain '..'", target)
		}
	}
	clean := filepath.Clean(target)
	if clean == "/" {
		return "", fmt.Errorf("target_path must not be '/'")
	}
	if st, err := os.Lstat(clean); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("target_path %s: %w", clean, ErrSymlink)
		}
		if !st.IsDir() {
			return "", fmt.Errorf("target_path %s is not a directory", clean)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return clean, nil
}

// readJSONRaw decodes a JSON metadata file read without following symlinks
// and returns its content as well.
func readJSONRaw[T any](path string) (T, []byte, error) {
	var v T
	b, err := readFileNoFollow(path)
	if err != nil {
		return v, nil, err
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return v, nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return v, b, nil
}

// readJSON decodes a JSON metadata file read without following symlinks.
func readJSON[T any](path string) (T, error) {
	v, _, err := readJSONRaw[T](path)
	return v, err
}

// writeJSON replaces path atomically with the indented JSON of v.
func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(b, '\n'))
}
