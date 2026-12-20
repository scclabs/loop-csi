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
	"slices"
	"strconv"
	"strings"
	"time"
)

// CleanPoolTempFiles removes temporary files older than minAge:
//
//   - every regular file in <pool>/.staging, where image creation and copies
//     stage their output (v1 layout);
//   - temporary files (".disk.img.creating-*", ".disk.img.copying-*",
//     ".*.tmp-*") in the v0.x locations <pool>/<vol>, <pool>/.snapshots/<snap>
//     and <pool>/.ephemeral/<vol>.
//
// Sharded volume directories are not walked: only small metadata files are
// written there (via a same-directory temporary file renamed within
// microseconds), and walking up to 65536 shard directories every pass would
// cost far more than the rare orphan it could find. CleanPoolTempFilesDeep
// (loop-csi inspect --clean-temp) walks them on demand.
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
		filepath.Join(poolRoot, LegacySnapshotsDir),
		filepath.Join(poolRoot, LegacyEphemeralDir),
	}
	removed, stagingErr := cleanStaging(poolRoot, minAge, now)
	var errs []error
	if stagingErr != nil {
		errs = append(errs, stagingErr)
	}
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
		if container == poolRoot && reservedPoolEntries[name] {
			continue // sharded layout roots, not legacy volumes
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
		if held, _, pErr := probeLock(full); (pErr == nil && held) || (pErr != nil && !errors.Is(pErr, os.ErrNotExist)) {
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

// cleanStaging removes regular files in <pool>/.staging older than minAge.
// Every file there is a temporary that is renamed out on success, so age is
// the only criterion: a live copy or mkfs keeps its file's mtime current.
func cleanStaging(poolRoot string, minAge time.Duration, now time.Time) (int, error) {
	dir := filepath.Join(poolRoot, StagingDir)
	st, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !st.IsDir() {
		return 0, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	var errs []error
	for _, e := range entries {
		name := e.Name()
		full := filepath.Join(dir, name)
		if e.IsDir() && strings.HasPrefix(name, deletingDirPrefix) {
			fst, err := os.Lstat(full)
			if err != nil || !fst.IsDir() || fst.Mode()&os.ModeSymlink != 0 {
				continue
			}
			ts := fst.ModTime()
			if parsedTS, ok := parseDeletingDirTime(name); ok {
				ts = parsedTS
			}
			if now.Sub(ts) < minAge {
				continue
			}
			if err := os.RemoveAll(full); err != nil {
				errs = append(errs, err)
				continue
			}
			removed++
			continue
		}
		if !e.Type().IsRegular() {
			continue
		}
		fst, err := os.Lstat(full)
		if err != nil || !fst.Mode().IsRegular() || now.Sub(fst.ModTime()) < minAge {
			continue
		}
		if held, _, pErr := probeLock(full); (pErr == nil && held) || (pErr != nil && !errors.Is(pErr, os.ErrNotExist)) {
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

// CleanPoolTempFilesDeep is CleanPoolTempFiles plus a walk of every sharded
// volume, snapshot and ephemeral directory for orphaned metadata temporaries.
func CleanPoolTempFilesDeep(pool Pool, minAge time.Duration, now time.Time, skipDir func(name string) bool) (int, error) {
	removed, err := CleanPoolTempFiles(pool, minAge, now, skipDir)
	errs := []error{err}
	root := filepath.Clean(pool.Path)
	for _, kind := range []string{VolumesDir, ShardSnapshotsDir, ShardEphemeralDir} {
		entries, lErr := enumerateLayout(root, kind)
		if lErr != nil {
			errs = append(errs, lErr)
			continue
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.Dir, filepath.Join(root, kind)+string(filepath.Separator)) {
				continue // legacy entries were handled above
			}
			if skipDir != nil && skipDir(e.Name) {
				continue
			}
			n, cErr := cleanTempDir(root, e.Dir, minAge, now)
			removed += n
			if cErr != nil {
				errs = append(errs, cErr)
			}
		}
	}
	return removed, errors.Join(errs...)
}

// tryGCLeader takes <pool>/.gc.lock with a non-blocking exclusive OFD lock.
// Only the holder runs a GC pass over the pool, so HA controller replicas do
// not scan and delete the same files concurrently. ok is false when another
// replica holds the lock.
func tryGCLeader(poolRoot string) (release func(), ok bool, err error) {
	f, err := openPoolLockFile(filepath.Join(poolRoot, GCLockName))
	if err != nil {
		return nil, false, err
	}
	if err := lockFile(f, true); err != nil {
		_ = f.Close()
		if errors.Is(err, ErrLocked) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return func() { _ = f.Close() }, true, nil
}

// orphanEphemeralGrace is how long an ephemeral volume must look abandoned
// (no lock holder, no fresh lease, owner node lease stale) before GC deletes
// it.
const orphanEphemeralGrace = time.Hour

// CleanOrphanEphemeral deletes CSI ephemeral volume directories whose node
// disappeared without unpublishing them (B-7). A directory is deleted only
// when all of the following hold:
//
//   - nobody holds a lock on its disk.img (the cluster lock manager drops the
//     locks of a dead node);
//   - its per-volume lease, if any, was last renewed more than grace ago;
//   - the owner node's lease (<pool>/.nodes/<node>.lease), if any, is older
//     than grace;
//   - the directory itself is older than grace (not being created now).
const deletingDirPrefix = ".deleting-"

func parseDeletingDirTime(name string) (time.Time, bool) {
	rest, ok := strings.CutPrefix(name, deletingDirPrefix)
	if !ok {
		return time.Time{}, false
	}
	tsStr, _, found := strings.Cut(rest, "-")
	if !found {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}, false
	}
	return time.Unix(sec, 0).UTC(), true
}

// renameDirToTombstone moves dir out of its canonical path into a unique
// timestamped tombstone inside <poolRoot>/.staging (or dir's parent on EXDEV)
// while the caller still holds an exclusive lock on disk.img, so no node can
// open the canonical path during teardown. Embedding the Unix timestamp avoids
// bypassing cleanStaging's minAge guard due to preserved directory mtime.
func renameDirToTombstone(poolRoot, dir, label string) (string, error) {
	suffix := newFreezeID()
	name := fmt.Sprintf("%s%d-%s-%s", deletingDirPrefix, time.Now().UTC().Unix(), label, suffix)
	if sd := stagingDir(poolRoot); sd != "" {
		tomb := filepath.Join(sd, name)
		err := os.Rename(dir, tomb)
		if err == nil {
			return tomb, nil
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrExist) {
			// Fall back to sibling directory on EXDEV or staging permission error.
			sib := filepath.Join(filepath.Dir(dir), name)
			if sErr := os.Rename(dir, sib); sErr == nil {
				return sib, nil
			}
		}
		return "", err
	}
	sib := filepath.Join(filepath.Dir(dir), name)
	if err := os.Rename(dir, sib); err != nil {
		return "", err
	}
	return sib, nil
}

// removeStaleVolRuntimeFiles strips lease and freeze coordination files from a
// stopped volume directory (under lock) before moving to or restoring from
// .trash so a recovered volume never revives a zombie lease or stale freeze.
func removeStaleVolRuntimeFiles(dir string) {
	for _, name := range []string{LeaseName, freezeReqName, freezeAckName} {
		_ = os.Remove(filepath.Join(dir, name))
	}
}

// removeLockedVolumeDir atomically deletes dir while holding an exclusive OFD
// lock on its disk.img (when present) across check and rename to a tombstone,
// then closes the fd before os.RemoveAll so NFS never leaves .nfs* files.
func removeLockedVolumeDir(poolRoot, dir, label string, checkUnderLock func() error) error {
	img := filepath.Join(dir, ImageName)
	f, err := openNoFollowRegular(img, os.O_RDWR)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if f != nil {
		if lErr := lockFile(f, true); lErr != nil {
			_ = f.Close()
			return lErr
		}
	}
	if checkUnderLock != nil {
		if cErr := checkUnderLock(); cErr != nil {
			if f != nil {
				_ = f.Close()
			}
			return cErr
		}
	}
	tomb, rErr := renameDirToTombstone(poolRoot, dir, label)
	if f != nil {
		_ = f.Close()
	}
	if rErr != nil {
		if errors.Is(rErr, os.ErrNotExist) {
			return nil
		}
		return rErr
	}
	return os.RemoveAll(tomb)
}

// moveLockedVolumeDirToTrash atomically moves dir out of its canonical path
// into <poolRoot>/.trash/<unixSec>-<volName>-<suffix> while holding an
// exclusive OFD lock on its disk.img across check and rename, enabling
// delayed purge and operator recovery of accidentally deleted volumes.
func moveLockedVolumeDirToTrash(poolRoot, dir, volName string, now time.Time, checkUnderLock func() error) (string, error) {
	if now.IsZero() {
		now = time.Now()
	}
	img := filepath.Join(dir, ImageName)
	f, err := openNoFollowRegular(img, os.O_RDWR)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if f != nil {
		if lErr := lockFile(f, true); lErr != nil {
			_ = f.Close()
			return "", lErr
		}
	}
	if checkUnderLock != nil {
		if cErr := checkUnderLock(); cErr != nil {
			if f != nil {
				_ = f.Close()
			}
			return "", cErr
		}
	}
	td := trashDir(poolRoot)
	if td == "" {
		if f != nil {
			_ = f.Close()
		}
		return "", fmt.Errorf("cannot prepare trash directory under %s", poolRoot)
	}
	removeStaleVolRuntimeFiles(dir)
	entryName := fmt.Sprintf("%d-%s-%s", now.UTC().Unix(), volName, newFreezeID())
	dst := filepath.Join(td, entryName)
	rErr := os.Rename(dir, dst)
	if f != nil {
		_ = f.Close()
	}
	if rErr != nil {
		if errors.Is(rErr, os.ErrNotExist) {
			return "", nil
		}
		return "", rErr
	}
	_ = syncDir(td)
	_ = syncDir(filepath.Dir(dir))
	return entryName, nil
}

// TrashEntry describes one soft-deleted volume waiting in <pool>/.trash.
type TrashEntry struct {
	EntryName  string    `json:"entryName"`
	VolumeName string    `json:"volumeName"`
	DeletedAt  time.Time `json:"deletedAt"`
}

func parseTrashEntryName(name string) (deletedAt time.Time, volName string, ok bool) {
	tsStr, rest, found := strings.Cut(name, "-")
	if !found {
		return time.Time{}, "", false
	}
	lastDash := strings.LastIndexByte(rest, '-')
	if lastDash <= 0 || lastDash >= len(rest)-1 {
		return time.Time{}, "", false
	}
	sec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}, "", false
	}
	vol := rest[:lastDash]
	if ValidateName(vol) != nil {
		return time.Time{}, "", false
	}
	return time.Unix(sec, 0).UTC(), vol, true
}

// ListPoolTrash returns soft-deleted volumes currently retained in <pool>/.trash.
func ListPoolTrash(pool Pool) ([]TrashEntry, error) {
	root := filepath.Clean(pool.Path)
	td := filepath.Join(root, TrashDir)
	st, err := os.Lstat(td)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return nil, nil
	}
	entries, err := os.ReadDir(td)
	if err != nil {
		return nil, err
	}
	var out []TrashEntry
	for _, e := range entries {
		if !e.IsDir() || e.Type()&os.ModeSymlink != 0 {
			continue
		}
		deletedAt, volName, ok := parseTrashEntryName(e.Name())
		if !ok {
			continue
		}
		out = append(out, TrashEntry{
			EntryName:  e.Name(),
			VolumeName: volName,
			DeletedAt:  deletedAt,
		})
	}
	slices.SortFunc(out, func(a, b TrashEntry) int { return strings.Compare(a.EntryName, b.EntryName) })
	return out, nil
}

// CleanPoolTrash permanently removes entries in <pool>/.trash older than
// retention.
func CleanPoolTrash(pool Pool, retention time.Duration, now time.Time) (int, error) {
	if retention <= 0 {
		return 0, nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	root := filepath.Clean(pool.Path)
	td := filepath.Join(root, TrashDir)
	st, err := os.Lstat(td)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return 0, nil
	}
	entries, err := os.ReadDir(td)
	if err != nil {
		return 0, err
	}
	removed := 0
	var errs []error
	for _, e := range entries {
		name := e.Name()
		full := filepath.Join(td, name)
		if err := ensurePoolPathSafe(root, full); err != nil {
			errs = append(errs, err)
			continue
		}
		fst, sErr := os.Lstat(full)
		if sErr != nil || !fst.IsDir() || fst.Mode()&os.ModeSymlink != 0 {
			continue
		}
		deletedAt, _, ok := parseTrashEntryName(name)
		if !ok {
			deletedAt = fst.ModTime()
		}
		if now.Sub(deletedAt) < retention {
			continue
		}
		if rmErr := removeLockedVolumeDir(root, full, "trash-"+name, nil); rmErr != nil {
			if !errors.Is(rmErr, ErrLocked) {
				errs = append(errs, rmErr)
			}
			continue
		}
		removed++
	}
	return removed, errors.Join(errs...)
}

// RestoreTrashEntry moves a soft-deleted volume entry from <pool>/.trash back
// to its canonical sharded volume directory.
func RestoreTrashEntry(pool Pool, entryName string) (VolumeID, error) {
	if entryName == "" || strings.ContainsAny(entryName, "/\\\x00") || strings.Contains(entryName, "..") {
		return VolumeID{}, fmt.Errorf("invalid trash entry name %q", entryName)
	}
	_, volName, ok := parseTrashEntryName(entryName)
	if !ok {
		return VolumeID{}, fmt.Errorf("unrecognized trash entry name %q", entryName)
	}
	root := filepath.Clean(pool.Path)
	src := filepath.Join(root, TrashDir, entryName)
	if err := ensurePoolPathSafe(root, src); err != nil {
		return VolumeID{}, err
	}
	st, err := os.Lstat(src)
	if err != nil {
		return VolumeID{}, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return VolumeID{}, fmt.Errorf("trash entry %q is not a directory", entryName)
	}
	// Hold an exclusive OFD lock on src/disk.img across destination checks and
	// rename so CleanPoolTrash cannot purge the entry concurrently mid-restore.
	img := filepath.Join(src, ImageName)
	lockF, lErr := openNoFollowRegular(img, os.O_RDWR)
	if lErr != nil && !errors.Is(lErr, os.ErrNotExist) {
		return VolumeID{}, lErr
	}
	if lockF != nil {
		if err := lockFile(lockF, true); err != nil {
			_ = lockF.Close()
			return VolumeID{}, err
		}
		defer func() { _ = lockF.Close() }()
	}
	dst := shardedPath(root, VolumesDir, volName)
	if err := ensurePoolPathSafe(root, dst); err != nil {
		return VolumeID{}, err
	}
	if _, err := os.Lstat(dst); err == nil {
		return VolumeID{}, fmt.Errorf("volume %s/%s already exists", pool.Name, volName)
	} else if !errors.Is(err, os.ErrNotExist) {
		return VolumeID{}, err
	}
	if !reservedPoolEntries[volName] {
		legacy := filepath.Join(root, volName)
		if err := ensurePoolPathSafe(root, legacy); err != nil {
			return VolumeID{}, err
		}
		if _, err := os.Lstat(legacy); err == nil {
			return VolumeID{}, fmt.Errorf("volume %s/%s already exists (legacy layout)", pool.Name, volName)
		} else if !errors.Is(err, os.ErrNotExist) {
			return VolumeID{}, err
		}
	}
	if err := mkdirShardParents(dst); err != nil {
		return VolumeID{}, err
	}
	removeStaleVolRuntimeFiles(src)
	if err := os.Rename(src, dst); err != nil {
		return VolumeID{}, err
	}
	_ = syncDir(filepath.Dir(dst))
	_ = syncDir(filepath.Dir(src))
	return VolumeID{Pool: pool.Name, Name: volName}, nil
}

func CleanOrphanEphemeral(pool Pool, grace time.Duration, now time.Time) (int, error) {
	return cleanOrphanEphemeralWithClock(pool, grace, now, false)
}

func cleanOrphanEphemeralWithClock(pool Pool, grace time.Duration, now time.Time, useServerClock bool) (int, error) {
	if grace <= 0 {
		grace = orphanEphemeralGrace
	}
	if now.IsZero() {
		now = time.Now()
	}
	root := filepath.Clean(pool.Path)
	entries, err := enumerateLayout(root, ShardEphemeralDir)
	if err != nil {
		return 0, err
	}
	removed := 0
	var errs []error
	for _, e := range entries {
		if ensurePoolPathSafe(root, e.Dir) != nil {
			continue
		}
		dst, err := os.Lstat(e.Dir)
		if err != nil || !dst.IsDir() || now.Sub(dst.ModTime()) < grace {
			continue
		}
		err = removeLockedVolumeDir(root, e.Dir, "eph-"+e.Name, func() error {
			l, lErr := readLease(filepath.Join(e.Dir, LeaseName))
			if lErr != nil {
				return lErr
			}
			if l != nil && leaseAliveWithClock(root, l, now, grace, nil, useServerClock) {
				return ErrLocked
			}
			return nil
		})
		if err != nil {
			if !errors.Is(err, ErrLocked) {
				errs = append(errs, err)
			}
			continue
		}
		removed++
	}
	return removed, errors.Join(errs...)
}
