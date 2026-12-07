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
	"strings"
	"time"
)

const ephemeralDirName = ".ephemeral"

// CleanPoolTempFiles scans <pool>/<vol>, <pool>/.snapshots/<snap>, and
// <pool>/.ephemeral/<vol> for regular non-symlink temporary files matching
// ".disk.img.creating-*", ".disk.img.copying-*", or ".*.tmp-*" whose ModTime
// is at least minAge older than now, verifies path safety, and removes them.
func CleanPoolTempFiles(pool Pool, minAge time.Duration, now time.Time, skipDir func(name string) bool) (int, error) {
	if now.IsZero() {
		now = time.Now()
	}
	poolRoot := filepath.Clean(pool.Path)
	st, err := os.Lstat(poolRoot)
	if err != nil {
		return 0, fmt.Errorf("stat pool %s (%s): %w", pool.Name, poolRoot, err)
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("pool %s (%s): %w", pool.Name, poolRoot, ErrSymlink)
	}
	if !st.IsDir() {
		return 0, fmt.Errorf("pool %s (%s) is not a directory", pool.Name, poolRoot)
	}

	containers := []string{
		poolRoot,
		filepath.Join(poolRoot, SnapshotsDir),
		filepath.Join(poolRoot, ephemeralDirName),
	}
	removed := 0
	var errs []error
	for _, container := range containers {
		n, cleanErr := cleanContainerSubdirs(poolRoot, container, minAge, now, skipDir)
		removed += n
		if cleanErr != nil {
			errs = append(errs, cleanErr)
		}
	}
	return removed, errors.Join(errs...)
}

func cleanContainerSubdirs(poolRoot, container string, minAge time.Duration, now time.Time, skipDir func(name string) bool) (int, error) {
	if container != poolRoot {
		st, err := os.Lstat(container)
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			return 0, nil
		}
	}
	entries, err := os.ReadDir(container)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	removed := 0
	var errs []error
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		subDir := filepath.Join(container, name)
		st, err := os.Lstat(subDir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			continue
		}
		if skipDir != nil && skipDir(name) {
			continue
		}
		n, cleanErr := cleanTempDir(poolRoot, subDir, minAge, now)
		removed += n
		if cleanErr != nil {
			errs = append(errs, cleanErr)
		}
	}
	return removed, errors.Join(errs...)
}

func cleanTempDir(poolRoot, dir string, minAge time.Duration, now time.Time) (int, error) {
	if err := ensurePoolPathSafe(poolRoot, dir); err != nil {
		return 0, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	removed := 0
	var errs []error
	for _, entry := range entries {
		name := entry.Name()
		if !isOrphanTempName(name) {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		full := filepath.Join(dir, name)
		st, err := os.Lstat(full)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			continue
		}
		if now.Sub(st.ModTime()) < minAge {
			continue
		}
		if err := ensurePoolPathSafe(poolRoot, full); err != nil {
			errs = append(errs, err)
			continue
		}
		if err := os.Remove(full); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
			continue
		}
		removed++
	}
	return removed, errors.Join(errs...)
}

func isOrphanTempName(name string) bool {
	if strings.HasPrefix(name, ".disk.img.creating-") || strings.HasPrefix(name, ".disk.img.copying-") {
		return true
	}
	return strings.HasPrefix(name, ".") && len(name) > 1 && strings.Contains(name[1:], ".tmp-")
}
