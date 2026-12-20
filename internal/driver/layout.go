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
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// Pool layout (v1):
//
//	<pool>/volumes/<h0>/<h1>/<name>/{disk.img,volume.json,attrs.json,...}
//	<pool>/snapshots/<h0>/<h1>/<name>/{disk.img,meta.json}
//	<pool>/ephemeral/<h0>/<h1>/<name>/disk.img
//	<pool>/.staging/              temporary images (create/copy), 0700
//	<pool>/.templates/<key>       pre-formatted image templates
//	<pool>/.nodes/<node>.lease    node liveness lease
//	<pool>/.nodes/<node>/inbox/   controller -> node requests
//	<pool>/.gc.lock               OFD lock electing the GC leader
//
// h0/h1 are the first two bytes of sha256(name) in hex, so no directory ever
// holds more than ~N/65536 entries and metadata operations stay O(1) on
// GPFS/NFS/CephFS regardless of pool size.
//
// Pools written by v0.x keep working: their volumes live directly in the pool
// root (<pool>/<name>), file snapshots in <pool>/.snapshots/<name> and
// ephemeral volumes in <pool>/.ephemeral/<name>. Lookups prefer the sharded
// path and fall back to the legacy one when only that exists; new objects are
// always created sharded. Nothing is migrated in place.
const (
	VolumesDir         = "volumes"
	ShardSnapshotsDir  = "snapshots"
	ShardEphemeralDir  = "ephemeral"
	StagingDir         = ".staging"
	TrashDir           = ".trash"
	TemplatesDir       = ".templates"
	NodesDir           = ".nodes"
	GCLockName         = ".gc.lock"
	LegacySnapshotsDir = SnapshotsDir
	LegacyEphemeralDir = EphemeralDir
)

// reservedPoolEntries are the sharded layout roots. A legacy volume can never
// be resolved from these names, because they are directories of the layout
// itself.
var reservedPoolEntries = map[string]bool{
	VolumesDir:        true,
	ShardSnapshotsDir: true,
	ShardEphemeralDir: true,
}

const hexDigits = "0123456789abcdef"

// shardOf returns the two shard directory names for name.
func shardOf(name string) (string, string) {
	h := sha256.Sum256([]byte(name))
	return string([]byte{hexDigits[h[0]>>4], hexDigits[h[0]&0xf]}),
		string([]byte{hexDigits[h[1]>>4], hexDigits[h[1]&0xf]})
}

func shardedPath(root, kind, name string) string {
	h0, h1 := shardOf(name)
	return filepath.Join(root, kind, h0, h1, name)
}

// isRealDir reports whether p exists as a directory (not a symlink).
func isRealDir(p string) bool {
	st, err := os.Lstat(p)
	return err == nil && st.IsDir()
}

// resolveLayoutDir returns the sharded path unless only the legacy path
// exists.
func resolveLayoutDir(sharded, legacy string) string {
	if isRealDir(sharded) {
		return sharded
	}
	if legacy != "" && isRealDir(legacy) {
		return legacy
	}
	return sharded
}

// Paths of a volume inside its pool.
func volumeDir(p Pool, name string) string {
	legacy := ""
	if !reservedPoolEntries[name] {
		legacy = filepath.Join(p.Path, name)
	}
	return resolveLayoutDir(shardedPath(p.Path, VolumesDir, name), legacy)
}

func imagePath(p Pool, name string) string { return filepath.Join(volumeDir(p, name), ImageName) }
func leasePath(p Pool, name string) string { return filepath.Join(volumeDir(p, name), LeaseName) }
func volumeMetaPath(p Pool, name string) string {
	return filepath.Join(volumeDir(p, name), VolumeMetaName)
}

// volumePaths resolves the directory once and derives the files from it, for
// callers that need several of them.
type volumePaths struct {
	Dir, Image, Lease, Meta, Attrs string
}

func pathsOf(p Pool, name string) volumePaths {
	d := volumeDir(p, name)
	return volumePaths{
		Dir:   d,
		Image: filepath.Join(d, ImageName),
		Lease: filepath.Join(d, LeaseName),
		Meta:  filepath.Join(d, VolumeMetaName),
		Attrs: filepath.Join(d, AttrsFileName),
	}
}

// fileSnapshotDir is where a file snapshot lives.
func fileSnapshotDir(p Pool, name string) string {
	return resolveLayoutDir(shardedPath(p.Path, ShardSnapshotsDir, name), filepath.Join(p.Path, LegacySnapshotsDir, name))
}

// ephemeralVolumeDir is where a CSI ephemeral volume lives.
func ephemeralVolumeDir(p Pool, name string) string {
	return resolveLayoutDir(shardedPath(p.Path, ShardEphemeralDir, name), filepath.Join(p.Path, LegacyEphemeralDir, name))
}

// snapshotImagePath is where a snapshot's image can be read.
func snapshotImagePath(p Pool, id SnapshotID) string {
	if id.Kind == SnapshotCephDir {
		return filepath.Join(volumeDir(p, id.Volume), CephSnapDir, id.Name, ImageName)
	}
	return filepath.Join(fileSnapshotDir(p, id.Name), ImageName)
}

// stagingDir returns <pool>/.staging, creating it (0700) on first use. It
// returns "" when the directory cannot be created, and callers then stage
// next to the destination instead.
func stagingDir(root string) string {
	if root == "" {
		return ""
	}
	d := filepath.Join(root, StagingDir)
	if st, err := os.Lstat(d); err == nil {
		if st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
			return d
		}
		return ""
	}
	if err := os.Mkdir(d, 0o700); err != nil && !os.IsExist(err) {
		return ""
	}
	if !isRealDir(d) {
		return ""
	}
	return d
}

// trashDir returns <pool>/.trash, creating it (0700) on first use.
func trashDir(root string) string {
	if root == "" {
		return ""
	}
	d := filepath.Join(root, TrashDir)
	if st, err := os.Lstat(d); err == nil {
		if st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
			return d
		}
		return ""
	}
	if err := os.Mkdir(d, 0o700); err != nil && !os.IsExist(err) {
		return ""
	}
	if !isRealDir(d) {
		return ""
	}
	return d
}

// mkdirShardParents creates the shard directories above dir (0755, so raw
// readers can traverse to their bind-mounted volume directory).
func mkdirShardParents(dir string) error {
	return os.MkdirAll(filepath.Dir(dir), 0o755)
}

// layoutEntry is one object found by enumerateLayout.
type layoutEntry struct {
	Name string
	Dir  string
}

// enumerateShardWorkers bounds parallel ReadDir concurrency across the 256
// top-level shard buckets so enumerating a large sharded pool on GPFS/NFS
// pipelines remote metadata RPCs instead of serializing up to 65,536 ReadDirs.
const enumerateShardWorkers = 16

func scanL0Shard(shardRoot, d0Name string) ([]layoutEntry, error) {
	p0 := filepath.Join(shardRoot, d0Name)
	l1, err := os.ReadDir(p0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []layoutEntry
	for _, d1 := range l1 {
		if !d1.IsDir() || len(d1.Name()) != 2 {
			continue
		}
		d1Name := d1.Name()
		p1 := filepath.Join(p0, d1Name)
		l2, err := os.ReadDir(p1)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		for _, d2 := range l2 {
			name := d2.Name()
			if !d2.IsDir() || ValidateName(name) != nil {
				continue
			}
			if h0, h1 := shardOf(name); h0 != d0Name || h1 != d1Name {
				continue // misplaced entry; never resolvable by name
			}
			out = append(out, layoutEntry{Name: name, Dir: filepath.Join(p1, name)})
		}
	}
	return out, nil
}

func enumerateSharded(shardRoot string) ([]layoutEntry, error) {
	l0, err := os.ReadDir(shardRoot)
	if err != nil {
		return nil, err
	}
	var l0Names []string
	for _, d0 := range l0 {
		if d0.IsDir() && len(d0.Name()) == 2 {
			l0Names = append(l0Names, d0.Name())
		}
	}
	if len(l0Names) == 0 {
		return nil, nil
	}
	workers := min(enumerateShardWorkers, len(l0Names))
	ch := make(chan string, len(l0Names))
	for _, name := range l0Names {
		ch <- name
	}
	close(ch)
	var (
		mu       sync.Mutex
		firstErr error
		sharded  []layoutEntry
		wg       sync.WaitGroup
	)
	for range workers {
		wg.Go(func() {
			var local []layoutEntry
			for d0Name := range ch {
				mu.Lock()
				failed := firstErr != nil
				mu.Unlock()
				if failed {
					return
				}
				found, sErr := scanL0Shard(shardRoot, d0Name)
				if sErr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = sErr
					}
					mu.Unlock()
					return
				}
				local = append(local, found...)
			}
			if len(local) > 0 {
				mu.Lock()
				sharded = append(sharded, local...)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return sharded, nil
}

// enumerateLayout lists the objects of one kind (VolumesDir, ShardSnapshotsDir
// or ShardEphemeralDir) in both the sharded tree and the legacy location,
// sorted by name. A name present in both is reported once, sharded first,
// matching volumeDir's resolution. Symlinks and invalid names are skipped.
func enumerateLayout(root, kind string) ([]layoutEntry, error) {
	seen := make(map[string]struct{})
	var out []layoutEntry
	add := func(name, dir string) {
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		out = append(out, layoutEntry{Name: name, Dir: dir})
	}
	shardRoot := filepath.Join(root, kind)
	if isRealDir(shardRoot) {
		sharded, err := enumerateSharded(shardRoot)
		if err != nil {
			return nil, err
		}
		for _, e := range sharded {
			add(e.Name, e.Dir)
		}
	}
	var legacyRoot string
	switch kind {
	case VolumesDir:
		legacyRoot = root
	case ShardSnapshotsDir:
		legacyRoot = filepath.Join(root, LegacySnapshotsDir)
	case ShardEphemeralDir:
		legacyRoot = filepath.Join(root, LegacyEphemeralDir)
	}
	if legacyRoot != "" && isRealDir(legacyRoot) {
		entries, err := os.ReadDir(legacyRoot)
		if err != nil {
			return nil, err
		}
		for _, de := range entries {
			name := de.Name()
			if !de.IsDir() || ValidateName(name) != nil || (kind == VolumesDir && reservedPoolEntries[name]) {
				continue
			}
			add(name, filepath.Join(legacyRoot, name))
		}
	}
	slices.SortFunc(out, func(a, b layoutEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}
