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
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// DefaultCgroupRoot is the standard cgroup v2 mount point on Linux nodes.
const DefaultCgroupRoot = "/sys/fs/cgroup"

const (
	ioMaxUnlimited        = "max"
	cgroupIOController    = "io"
	cgroupControllersFile = "cgroup.controllers"
	cgroupIOMaxFile       = "io.max"
	cgroupKubepodsDir     = "kubepods"
	cgroupKubepodsSlice   = "kubepods.slice"
	cgroupPodPrefix       = "pod"
	cgroupSliceSuffix     = ".slice"
)

// ErrQoSUnsupported indicates cgroup v2 block I/O QoS is unavailable on this host
// or for the target pod cgroup.
var ErrQoSUnsupported = errors.New("cgroup v2 io QoS is not supported")

// QoSLimits configures per-volume IOPS and byte-rate limits, applied to the
// pod's cgroup v2 io.max for the volume's block device. Zero values leave the
// corresponding limit unrestricted ("max").
type QoSLimits struct {
	ReadIOPS  int64
	WriteIOPS int64
	ReadBPS   int64
	WriteBPS  int64
}

// IsZero reports whether all QoS limits are unset (<= 0).
func (l QoSLimits) IsZero() bool {
	return l.ReadIOPS <= 0 && l.WriteIOPS <= 0 && l.ReadBPS <= 0 && l.WriteBPS <= 0
}

// Equal reports whether l and other specify the exact same limits.
func (l QoSLimits) Equal(other QoSLimits) bool {
	return l == other
}

// VolumeAttrs stores mutable per-volume attributes persisted in attrs.json.
type VolumeAttrs struct {
	TrimOnUnmount  *bool     `json:"trimOnUnmount,omitempty"`
	TrimMinLength  *uint64   `json:"trimMinLength,omitempty"`
	TrimInterval   *string   `json:"trimInterval,omitempty"`
	ReadIOPSLimit  *int64    `json:"readIopsLimit,omitempty"`
	WriteIOPSLimit *int64    `json:"writeIopsLimit,omitempty"`
	ReadBPSLimit   *int64    `json:"readBpsLimit,omitempty"`
	WriteBPSLimit  *int64    `json:"writeBpsLimit,omitempty"`
	Updated        time.Time `json:"updated"`
}

// QoSManager configures per-pod block I/O limits on attached loop devices.
type QoSManager interface {
	Apply(podUID, devPath string, limits QoSLimits) error
	Clear(podUID, devPath string) error
}

func attrsFilePath(p Pool, name string) string {
	return filepath.Join(volumeDir(p, name), AttrsFileName)
}

// readVolumeAttrs reads mutable volume attributes without following symlinks.
// It returns (nil, nil) when the file does not exist.
func readVolumeAttrs(path string) (*VolumeAttrs, error) {
	a, _, err := readVolumeAttrsRaw(path)
	return a, err
}

// readVolumeAttrsRaw is readVolumeAttrs that also returns the file content,
// so callers can tell whether it changed.
func readVolumeAttrsRaw(path string) (*VolumeAttrs, []byte, error) {
	a, raw, err := readJSONRaw[VolumeAttrs](path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return &a, raw, nil
}

// writeVolumeAttrs writes mutable volume attributes atomically.
func writeVolumeAttrs(path string, a *VolumeAttrs) error {
	if a == nil {
		return errors.New("volume attrs must not be nil")
	}
	return writeJSON(path, a)
}

type qosIOMaxWriter struct {
	root    string
	statDev func(devPath string) (major, minor uint32, err error)
	cache   *podCgroupCache
}

// maxCachedPodCgroups bounds podCgroupCache; past it the cache starts over.
const maxCachedPodCgroups = 4096

// podCgroupCache remembers where each pod's cgroup was found, so dynamic QoS
// updates do not search /sys/fs/cgroup again (B-9). An entry is used only
// while the directory still exists.
type podCgroupCache struct {
	mu   sync.Mutex
	dirs map[string]string
}

func (c *podCgroupCache) find(root, podUID string, allowWalk bool) (string, error) {
	if c == nil {
		return findPodCgroupDir(root, podUID, allowWalk)
	}
	c.mu.Lock()
	dir, ok := c.dirs[podUID]
	c.mu.Unlock()
	if ok {
		if isRealDir(dir) {
			return dir, nil
		}
		// Pod cgroup was cached and has disappeared (e.g. pod terminated);
		// check fast standard paths without walking the whole cgroup tree
		// unless allowWalk is requested.
		dir, err := findPodCgroupDir(root, podUID, allowWalk)
		c.mu.Lock()
		defer c.mu.Unlock()
		if err != nil {
			delete(c.dirs, podUID)
			return "", err
		}
		c.dirs[podUID] = dir
		return dir, nil
	}
	dir, err := findPodCgroupDir(root, podUID, allowWalk)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		delete(c.dirs, podUID)
		return "", err
	}
	if c.dirs == nil || len(c.dirs) >= maxCachedPodCgroups {
		c.dirs = make(map[string]string)
	}
	c.dirs[podUID] = dir
	return dir, nil
}

func (w qosIOMaxWriter) applyWithWalk(podUID, devPath string, limits QoSLimits, allowWalk bool) error {
	if err := validatePodUID(podUID); err != nil {
		return err
	}
	if !loopdev.IsLoopDevicePath(devPath) && !nbddev.IsNBDDevicePath(devPath) && !isValidMapperDevicePath(devPath) {
		return fmt.Errorf("invalid QoS block device %q", devPath)
	}
	if limits.ReadIOPS < 0 || limits.WriteIOPS < 0 || limits.ReadBPS < 0 || limits.WriteBPS < 0 {
		return fmt.Errorf("qos limits must not be negative: %+v", limits)
	}
	if w.statDev == nil {
		return ErrQoSUnsupported
	}
	root := w.root
	if root == "" {
		root = DefaultCgroupRoot
	}
	root = filepath.Clean(root)
	// Verify root cgroup v2 io controller support BEFORE searching pod cgroups
	// so hosts without the io controller fail gracefully with ErrQoSUnsupported
	// rather than walking /sys/fs/cgroup and returning os.ErrNotExist.
	if err := checkCgroupRootIOSupport(root); err != nil {
		return err
	}
	podDir, err := w.cache.find(root, podUID, allowWalk)
	if err != nil {
		return err
	}
	ioMaxPath, err := checkCgroupV2IOMax(root, podDir)
	if err != nil {
		return err
	}
	major, minor, err := w.statDev(devPath)
	if err != nil {
		return err
	}
	line := formatIOMaxLine(major, minor, limits)
	return writeIOMaxFile(ioMaxPath, line)
}

func (w qosIOMaxWriter) apply(podUID, devPath string, limits QoSLimits) error {
	return w.applyWithWalk(podUID, devPath, limits, true)
}

func (w qosIOMaxWriter) clear(podUID, devPath string) error {
	// On teardown when cache is active, avoid full-tree /sys/fs/cgroup walks
	// for pods whose cgroup was already torn down by the container runtime.
	allowWalk := w.cache == nil
	return w.applyWithWalk(podUID, devPath, QoSLimits{}, allowWalk)
}

func validatePodUID(podUID string) error {
	if podUID == "" {
		return errors.New("pod UID must not be empty")
	}
	if strings.ContainsAny(podUID, "/\\\x00") || strings.Contains(podUID, "..") {
		return fmt.Errorf("invalid pod UID %q", podUID)
	}
	for i := range len(podUID) {
		c := podUID[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlnum && c != '-' && c != '_' {
			return fmt.Errorf("invalid pod UID %q", podUID)
		}
	}
	return nil
}

func formatIOMaxValue(v int64) string {
	if v <= 0 {
		return ioMaxUnlimited
	}
	return strconv.FormatInt(v, 10)
}

func formatIOMaxLine(major, minor uint32, limits QoSLimits) string {
	return fmt.Sprintf("%d:%d rbps=%s wbps=%s riops=%s wiops=%s",
		major, minor,
		formatIOMaxValue(limits.ReadBPS),
		formatIOMaxValue(limits.WriteBPS),
		formatIOMaxValue(limits.ReadIOPS),
		formatIOMaxValue(limits.WriteIOPS),
	)
}

func candidatePodDirNames(uidDash, uidUnder string) []string {
	forms := []string{uidDash}
	if uidUnder != uidDash {
		forms = append(forms, uidUnder)
	}
	names := make([]string, 0, len(forms)*5)
	for _, u := range forms {
		names = append(names,
			cgroupPodPrefix+u,
			cgroupPodPrefix+u+cgroupSliceSuffix,
			"kubepods-"+cgroupPodPrefix+u+cgroupSliceSuffix,
			"kubepods-burstable-"+cgroupPodPrefix+u+cgroupSliceSuffix,
			"kubepods-besteffort-"+cgroupPodPrefix+u+cgroupSliceSuffix,
		)
	}
	return names
}

func matchesPodUIDForm(dirName, uid string) bool {
	if dirName == cgroupPodPrefix+uid || dirName == cgroupPodPrefix+uid+cgroupSliceSuffix {
		return true
	}
	return strings.HasSuffix(dirName, "-"+cgroupPodPrefix+uid+cgroupSliceSuffix)
}

func matchesPodCgroupName(dirName, uidDash, uidUnder string) bool {
	if matchesPodUIDForm(dirName, uidDash) {
		return true
	}
	return uidUnder != uidDash && matchesPodUIDForm(dirName, uidUnder)
}

// maxCgroupWalkDepth bounds the fallback search for a pod cgroup in
// non-standard layouts.
const maxCgroupWalkDepth = 5

func findPodCgroupDir(root, podUID string, allowWalk bool) (string, error) {
	if err := validatePodUID(podUID); err != nil {
		return "", err
	}
	cleanRoot := filepath.Clean(root)
	st, err := os.Lstat(cleanRoot)
	if errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%w: cgroup root %s does not exist", ErrQoSUnsupported, cleanRoot)
	}
	if err != nil {
		return "", err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("cgroup root %s: %w", cleanRoot, ErrSymlink)
	}
	if !st.IsDir() {
		return "", fmt.Errorf("cgroup root %s is not a directory", cleanRoot)
	}

	uidDash := podUID
	uidUnder := strings.ReplaceAll(podUID, "-", "_")
	candidates := candidatePodDirNames(uidDash, uidUnder)
	parentDirs := []string{
		filepath.Join(cleanRoot, cgroupKubepodsSlice),
		filepath.Join(cleanRoot, cgroupKubepodsSlice, "kubepods-burstable.slice"),
		filepath.Join(cleanRoot, cgroupKubepodsSlice, "kubepods-besteffort.slice"),
		filepath.Join(cleanRoot, cgroupKubepodsDir),
		filepath.Join(cleanRoot, cgroupKubepodsDir, "burstable"),
		filepath.Join(cleanRoot, cgroupKubepodsDir, "besteffort"),
		cleanRoot,
	}
	for _, parent := range parentDirs {
		if parent != cleanRoot {
			if err := ensurePoolPathSafe(cleanRoot, parent); err != nil {
				return "", err
			}
		}
		for _, candName := range candidates {
			cand := filepath.Join(parent, candName)
			cst, cerr := os.Lstat(cand)
			if cerr != nil {
				continue
			}
			if cst.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("pod cgroup %s: %w", cand, ErrSymlink)
			}
			if cst.IsDir() {
				return cand, nil
			}
		}
	}

	if !allowWalk {
		return "", fmt.Errorf("pod cgroup directory for %q not found under %s: %w", podUID, cleanRoot, os.ErrNotExist)
	}

	searchRoots := []string{
		filepath.Join(cleanRoot, cgroupKubepodsSlice),
		filepath.Join(cleanRoot, cgroupKubepodsDir),
	}
	for _, sr := range searchRoots {
		if found, err := walkPodCgroupSubtree(cleanRoot, sr, uidDash, uidUnder, maxCgroupWalkDepth); err != nil {
			return "", err
		} else if found != "" {
			return found, nil
		}
	}
	if found, err := walkPodCgroupSubtree(cleanRoot, cleanRoot, uidDash, uidUnder, maxCgroupWalkDepth); err != nil {
		return "", err
	} else if found != "" {
		return found, nil
	}

	return "", fmt.Errorf("pod cgroup directory for %q not found under %s: %w", podUID, cleanRoot, os.ErrNotExist)
}

func walkPodCgroupSubtree(cleanRoot, startDir, uidDash, uidUnder string, maxDepth int) (string, error) {
	st, err := os.Lstat(startDir)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("cgroup %s: %w", startDir, ErrSymlink)
	}
	if !st.IsDir() {
		return "", nil
	}

	var matched string
	err = filepath.WalkDir(startDir, func(cur string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) || errors.Is(walkErr, os.ErrPermission) {
				return nil
			}
			return walkErr
		}
		if cur == startDir {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 || !d.IsDir() {
			return nil
		}
		rel, relErr := filepath.Rel(startDir, cur)
		if relErr != nil {
			return nil
		}
		depth := strings.Count(rel, string(filepath.Separator)) + 1
		if depth > maxDepth {
			return filepath.SkipDir
		}
		name := d.Name()
		if strings.HasSuffix(name, ".scope") || strings.HasSuffix(name, ".service") {
			return filepath.SkipDir
		}
		if matchesPodCgroupName(name, uidDash, uidUnder) {
			if safeErr := ensurePoolPathSafe(cleanRoot, cur); safeErr != nil {
				return safeErr
			}
			matched = cur
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return matched, nil
}

func hasCgroupIOController(controllersPath string) (bool, error) {
	b, err := readFileNoFollow(controllersPath)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return slices.Contains(strings.Fields(string(b)), cgroupIOController), nil
}

func checkCgroupRootIOSupport(root string) error {
	st, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: cgroup root %s does not exist", ErrQoSUnsupported, root)
	}
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("cgroup root %s: %w", root, ErrSymlink)
	}
	if !st.IsDir() {
		return fmt.Errorf("cgroup root %s is not a directory", root)
	}
	ctrlPath := filepath.Join(root, cgroupControllersFile)
	ok, err := hasCgroupIOController(ctrlPath)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: %s does not enable %q", ErrQoSUnsupported, ctrlPath, cgroupIOController)
	}
	return nil
}

func checkCgroupV2IOMax(root, podDir string) (string, error) {
	for _, ctrlPath := range []string{
		filepath.Join(root, cgroupControllersFile),
		filepath.Join(podDir, cgroupControllersFile),
	} {
		ok, err := hasCgroupIOController(ctrlPath)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", fmt.Errorf("%w: %s does not enable %q", ErrQoSUnsupported, ctrlPath, cgroupIOController)
		}
	}
	ioMaxPath := filepath.Join(podDir, cgroupIOMaxFile)
	st, err := os.Lstat(ioMaxPath)
	if errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%w: %s does not exist", ErrQoSUnsupported, ioMaxPath)
	}
	if err != nil {
		return "", err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("io.max %s: %w", ioMaxPath, ErrSymlink)
	}
	if !st.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", ioMaxPath)
	}
	return ioMaxPath, nil
}

func writeIOMaxFile(ioMaxPath, line string) error {
	f, err := os.OpenFile(ioMaxPath, os.O_WRONLY|os.O_TRUNC|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return fmt.Errorf("open io.max %s: %w", ioMaxPath, ErrSymlink)
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENODEV) {
			return fmt.Errorf("%w: open %s: %w", ErrQoSUnsupported, ioMaxPath, err)
		}
		return fmt.Errorf("open %s: %w", ioMaxPath, err)
	}
	_, writeErr := f.WriteString(line)
	closeErr := f.Close()
	if writeErr != nil {
		if errors.Is(writeErr, unix.ENOTSUP) || errors.Is(writeErr, unix.EOPNOTSUPP) || errors.Is(writeErr, unix.ENODEV) {
			return fmt.Errorf("%w: write %s: %w", ErrQoSUnsupported, ioMaxPath, writeErr)
		}
		return fmt.Errorf("write %s: %w", ioMaxPath, writeErr)
	}
	return closeErr
}
