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
	"path/filepath"
	"strings"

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

// openNoFollowRegular opens a regular file without following symlinks and
// without blocking on FIFOs.
func openNoFollowRegular(path string, flags int) (*os.File, error) {
	if err := checkCleanAbsPath(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%s: %w", path, ErrSymlink)
		}
		return nil, err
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
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return nil, err
	}
	if st.Size > maxMetadataBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes (%d)", path, maxMetadataBytes, st.Size)
	}
	buf := make([]byte, st.Size)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	return buf[:n], nil
}

// ensurePoolPathSafe verifies that every existing component from poolRoot down
// to targetPath is inside poolRoot and is not a symlink.
func ensurePoolPathSafe(poolRoot, targetPath string) error {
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
