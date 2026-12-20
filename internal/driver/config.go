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

// Package driver implements the loop.csi.scclabs.dev CSI driver: RWO volumes
// stored as sparse ext4 or XFS images (disk.img) on a shared filesystem
// (IBM Storage Scale, VAST NFS, CephFS) and attached on the node through a
// loop device, as a mounted filesystem or a raw block device, optionally
// behind LUKS2.
//
// On-disk layout of one pool (a directory of the shared filesystem mounted
// at the same path on every node and on the controller); <h0>/<h1> are two
// hash shard levels (see layout.go):
//
//	<pool>/volumes/<h0>/<h1>/<volume>/disk.img        the image
//	<pool>/volumes/<h0>/<h1>/<volume>/disk.img.lease  read-write claim
//	<pool>/volumes/<h0>/<h1>/<volume>/volume.json     creation metadata
//	<pool>/snapshots/<h0>/<h1>/<snap>/disk.img        file snapshots
//	<pool>/ephemeral/<h0>/<h1>/<volume>/              CSI ephemeral volumes
//	<pool>/.nodes/<node>.lease                        node lease
//	<pool>/.nodes/<node>/inbox/                       freeze / attrs requests
//	<pool>/.staging/  <pool>/.templates/  <pool>/.gc.lock
//
// Pools written by v0.x (<pool>/<volume>, <pool>/.snapshots/<snap>,
// <pool>/.ephemeral/<volume>) are read in place.
//
// Single writer is enforced three times: an OFD write lock on disk.img held
// by the loop device's own file reference, the lease claim kept alive by the
// holder's node lease, and ext4 multi-mount protection inside the image.
package driver

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

const (
	// DefaultDriverName is the default CSI driver name and StorageClass provisioner.
	DefaultDriverName = "loop.csi.scclabs.dev"

	// ImageName is the ext4/xfs image inside a volume directory.
	ImageName = "disk.img"
	// LeaseName is the read-write lease next to the image.
	LeaseName = "disk.img.lease"
	// VolumeMetaName records how a volume was created.
	VolumeMetaName = "volume.json"
	// SnapshotsDir holds file snapshots of v0.x pools (see layout.go).
	SnapshotsDir = ".snapshots"
	// SnapshotMetaName records the source of a file snapshot.
	SnapshotMetaName = "meta.json"
	// CephSnapDir is the CephFS virtual snapshot directory.
	CephSnapDir = ".snap"
	// EphemeralDir holds CSI ephemeral volumes of v0.x pools (see layout.go).
	EphemeralDir = ".ephemeral"
	// AttrsFileName records mutable volume attributes inside a volume directory.
	AttrsFileName = "attrs.json"
	// FSInitMarkerName records that an encrypted volume's inner filesystem has
	// been formatted or successfully mounted at least once, preventing
	// destructive automatic reformatting if its primary superblock is later damaged.
	FSInitMarkerName = ".fs.initialized"

	// MinVolumeSize is the smallest image CreateVolume makes.
	MinVolumeSize int64 = 1 << 30
	// DefaultMaxEphemeralVolumeSize caps inline CSI ephemeral volumes by default.
	DefaultMaxEphemeralVolumeSize int64 = 10 << 30
	// MinTrimInterval is the minimum allowed non-zero periodic FITRIM interval.
	MinTrimInterval       = time.Minute
	sizeAlign       int64 = 1 << 20

	maxIDLength    = 128
	maxNameLength  = 90
	maxPoolNameLen = 32
)

// StorageClass and VolumeSnapshotClass parameters.
const (
	ParamPool                  = "pool"
	ParamDirectIO              = "directIO"
	ParamTrimOnUnmount         = "trimOnUnmount"
	ParamTrimMinLength         = "trimMinLength"
	ParamMMP                   = "mmp"
	ParamReadOnlyMode          = "readOnlyMode"
	ParamSnapshotStrategy      = "snapshotStrategy"
	ParamAllowLiveCopy         = "allowLiveCopy"
	ParamFsType                = "fsType"
	ParamBytesPerInode         = "bytesPerInode"
	ParamReservedBlocksPct     = "reservedBlocksPercentage"
	ParamTrimInterval          = "trimInterval"
	ParamAllowLiveClone        = "allowLiveClone"
	ParamAllowUnfrozenLiveCopy = "allowUnfrozenLiveCopy"
	ParamCloneStrategy         = "cloneStrategy"
	ParamEncrypted             = "encrypted"
	ParamVolumeMode            = "volumeMode"
	ParamAllowBlockMode        = "allowBlockMode"
	ParamIOBackend             = "ioBackend"
	ParamWriteCoalesce         = "writeCoalesce"
	ParamPreallocate           = "preallocate"
	ParamIOPSLimit             = "iopsLimit"
	ParamReadIOPSLimit         = "readIopsLimit"
	ParamWriteIOPSLimit        = "writeIopsLimit"
	ParamBPSLimit              = "bpsLimit"
	ParamReadBPSLimit          = "readBpsLimit"
	ParamWriteBPSLimit         = "writeBpsLimit"
	ParamEphemeralSize         = "size"
)

const csiParamFsType = "csi.storage.k8s.io/fstype"

func isLowerAlnum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isValidPoolName(name string) bool {
	n := len(name)
	if n == 0 || n > maxPoolNameLen {
		return false
	}
	if !isLowerAlnum(name[0]) || !isLowerAlnum(name[n-1]) {
		return false
	}
	for i := 1; i < n-1; i++ {
		c := name[i]
		if !isLowerAlnum(c) && c != '-' {
			return false
		}
	}
	return true
}

// Pool is one shared-filesystem directory volumes are created in.
type Pool struct {
	Name string
	Path string
}

// ParsePool parses a --pool flag value of the form name=/absolute/path.
func ParsePool(raw string) (Pool, error) {
	name, path, ok := strings.Cut(raw, "=")
	if !ok {
		return Pool{}, fmt.Errorf("pool %q must be name=/absolute/path", raw)
	}
	if !isValidPoolName(name) {
		return Pool{}, fmt.Errorf("pool name %q must be 1-32 lowercase alphanumerics or '-'", name)
	}
	if path == "" || strings.ContainsRune(path, 0) || !filepath.IsAbs(path) {
		return Pool{}, fmt.Errorf("pool %q path %q must be absolute", name, path)
	}
	clean := filepath.Clean(path)
	if clean == "/" {
		return Pool{}, fmt.Errorf("pool %q path must not be '/'", name)
	}
	return Pool{Name: name, Path: clean}, nil
}

// Pools indexes configured pools by name.
type Pools map[string]Pool

// NewPools validates a list of pools.
func NewPools(list []Pool) (Pools, error) {
	out := make(Pools, len(list))
	for _, p := range list {
		if _, dup := out[p.Name]; dup {
			return nil, fmt.Errorf("pool %q configured twice", p.Name)
		}
		p.Path = filepath.Clean(p.Path)
		if p.Path == "/" {
			return nil, fmt.Errorf("pool %q path must not be '/'", p.Name)
		}
		for _, prev := range out {
			if p.Path == prev.Path || underDir(p.Path, prev.Path) || underDir(prev.Path, p.Path) {
				return nil, fmt.Errorf("pool %q path %q overlaps with pool %q path %q", p.Name, p.Path, prev.Name, prev.Path)
			}
		}
		out[p.Name] = p
		registerAnchorRoot(p.Path)
	}
	return out, nil
}

// Resolve returns the pool a StorageClass names; with exactly one pool
// configured the parameter may be omitted.
func (p Pools) Resolve(name string) (Pool, error) {
	if name == "" {
		if len(p) == 1 {
			for _, only := range p {
				return only, nil
			}
		}
		return Pool{}, fmt.Errorf("parameter %q is required when %d pools are configured", ParamPool, len(p))
	}
	pool, ok := p[name]
	if !ok {
		return Pool{}, fmt.Errorf("pool %q is not configured on this driver", name)
	}
	return pool, nil
}

// Filesystem magics (statfs f_type) of the shared filesystems a pool may live
// on. A pool on anything else is almost always a missing mount: the hostPath
// mount point exists on the node's local disk, and volumes created there would
// be invisible to every other node.
const (
	nfsSuperMagic    = 0x6969
	gpfsSuperMagic   = 0x47504653
	cephSuperMagic   = 0x00C36400
	lustreSuperMagic = 0x0BD00BD0
)

var sharedFSNames = map[int64]string{
	nfsSuperMagic:    "nfs",
	gpfsSuperMagic:   "gpfs",
	cephSuperMagic:   "ceph",
	lustreSuperMagic: "lustre",
}

// CheckPool verifies that a pool directory exists and sits on a shared
// filesystem. allowUnshared skips the filesystem check (tests, single-node
// clusters).
func CheckPool(p Pool, allowUnshared bool) error {
	st, err := os.Stat(p.Path)
	if err != nil {
		return fmt.Errorf("pool %s: %w", p.Name, err)
	}
	if !st.IsDir() {
		return fmt.Errorf("pool %s path %s is not a directory", p.Name, p.Path)
	}
	magic, err := fsMagic(p.Path)
	if err != nil {
		return fmt.Errorf("pool %s: %w", p.Name, err)
	}
	if allowUnshared {
		return nil
	}
	if _, ok := sharedFSNames[magic]; !ok {
		return fmt.Errorf("pool %s path %s is on filesystem type %#x, not a shared filesystem (nfs, gpfs, ceph, lustre); "+
			"is the shared filesystem mounted there? (--allow-unshared-pools overrides this check)", p.Name, p.Path, magic)
	}
	return nil
}

// ValidateName checks a volume or snapshot name chosen by the CO. Names are
// used as directory names on the shared filesystem.
func ValidateName(name string) error {
	n := len(name)
	if n == 0 || n > maxNameLength {
		return fmt.Errorf("name %q must be 1-%d characters", name, maxNameLength)
	}
	if !isLowerAlnum(name[0]) || !isLowerAlnum(name[n-1]) {
		return fmt.Errorf("name %q must be lowercase alphanumerics, '-' or '.'", name)
	}
	var prev byte
	for i := 1; i < n-1; i++ {
		c := name[i]
		if !isLowerAlnum(c) && c != '-' && c != '.' {
			return fmt.Errorf("name %q must be lowercase alphanumerics, '-' or '.'", name)
		}
		if c == '.' && prev == '.' {
			return fmt.Errorf("name %q must not contain '..'", name)
		}
		prev = c
	}
	return nil
}

// VolumeID identifies a volume as <pool>/<name>.
type VolumeID struct {
	Pool string
	Name string
}

func (v VolumeID) String() string { return v.Pool + "/" + v.Name }

// Key is a filesystem-safe form of the ID for node-local state.
func (v VolumeID) Key() string { return v.Pool + "_" + v.Name }

// ParseVolumeID parses <pool>/<name>.
func ParseVolumeID(raw string) (VolumeID, error) {
	pool, name, ok := strings.Cut(raw, "/")
	if !ok || !isValidPoolName(pool) || ValidateName(name) != nil {
		return VolumeID{}, fmt.Errorf("volume id %q is not <pool>/<name>", raw)
	}
	return VolumeID{Pool: pool, Name: name}, nil
}

// SnapshotKind says where a snapshot lives.
type SnapshotKind string

const (
	// SnapshotFile is a copy or reflink under <pool>/.snapshots.
	SnapshotFile SnapshotKind = "snap"
	// SnapshotCephDir is a CephFS snapshot of the volume directory.
	SnapshotCephDir SnapshotKind = "snapdir"
)

// SnapshotID identifies a snapshot: <pool>/snap/<name> or
// <pool>/snapdir/<volume>/<name>.
type SnapshotID struct {
	Pool   string
	Kind   SnapshotKind
	Volume string // SnapshotCephDir only
	Name   string
}

func (s SnapshotID) String() string {
	if s.Kind == SnapshotCephDir {
		return s.Pool + "/" + string(SnapshotCephDir) + "/" + s.Volume + "/" + s.Name
	}
	return s.Pool + "/" + string(SnapshotFile) + "/" + s.Name
}

// ParseSnapshotID parses a snapshot handle without slice allocations.
func ParseSnapshotID(raw string) (SnapshotID, error) {
	pool, rest, ok := strings.Cut(raw, "/")
	if !ok || !isValidPoolName(pool) {
		return SnapshotID{}, fmt.Errorf("snapshot id %q is not <pool>/snap/<name> or <pool>/snapdir/<volume>/<name>", raw)
	}
	kind, rest2, ok := strings.Cut(rest, "/")
	if ok {
		switch SnapshotKind(kind) {
		case SnapshotFile:
			if ValidateName(rest2) == nil {
				return SnapshotID{Pool: pool, Kind: SnapshotFile, Name: rest2}, nil
			}
		case SnapshotCephDir:
			vol, name, hasVol := strings.Cut(rest2, "/")
			if hasVol && ValidateName(vol) == nil && ValidateName(name) == nil {
				return SnapshotID{Pool: pool, Kind: SnapshotCephDir, Volume: vol, Name: name}, nil
			}
		}
	}
	return SnapshotID{}, fmt.Errorf("snapshot id %q is not <pool>/snap/<name> or <pool>/snapdir/<volume>/<name>", raw)
}

// RoundSize turns a CSI capacity range into an image size: at least
// MinVolumeSize, rounded up to 1 MiB, and within limit when one is set.
func RoundSize(required, limit int64) (int64, error) {
	if required < 0 || limit < 0 {
		return 0, fmt.Errorf("capacity must not be negative")
	}
	if required > math.MaxInt64-(sizeAlign-1) {
		return 0, fmt.Errorf("capacity %d overflows size alignment", required)
	}
	size := max(required, MinVolumeSize)
	size = (size + sizeAlign - 1) / sizeAlign * sizeAlign
	if limit > 0 && size > limit {
		if floor := limit / sizeAlign * sizeAlign; floor >= required && floor >= MinVolumeSize {
			return floor, nil
		}
		return 0, fmt.Errorf("no size between %d and %d is a multiple of 1MiB of at least %d bytes", required, limit, MinVolumeSize)
	}
	return size, nil
}

// FSType selects the filesystem formatted inside a volume image.
type FSType string

const (
	// FSTypeExt4 is the ext4 filesystem (default).
	FSTypeExt4 FSType = "ext4"
	// FSTypeXFS is the XFS filesystem.
	FSTypeXFS FSType = "xfs"
)

// ParseFSType validates an fsType parameter value. Empty defaults to ext4.
func ParseFSType(raw string) (FSType, error) {
	switch FSType(strings.ToLower(raw)) {
	case "", FSTypeExt4:
		return FSTypeExt4, nil
	case FSTypeXFS:
		return FSTypeXFS, nil
	}
	return "", fmt.Errorf("fsType %q must be %q or %q", raw, FSTypeExt4, FSTypeXFS)
}

// VolMode selects whether a volume is exposed as a mounted filesystem or a raw
// block device.
type VolMode string

const (
	// VolModeFilesystem formats and mounts a filesystem (default).
	VolModeFilesystem VolMode = "filesystem"
	// VolModeBlock exposes the backing loop/LUKS device as a CSI block volume.
	VolModeBlock VolMode = "block"
)

// ParseVolMode validates a volumeMode parameter value. Empty defaults to
// filesystem.
func ParseVolMode(raw string) (VolMode, error) {
	switch VolMode(raw) {
	case "", VolModeFilesystem:
		return VolModeFilesystem, nil
	case VolModeBlock:
		return VolModeBlock, nil
	}
	return "", fmt.Errorf("volumeMode %q must be %q or %q", raw, VolModeFilesystem, VolModeBlock)
}

// IOBackend selects the Linux block device driver used to attach disk.img on
// nodes.
type IOBackend string

const (
	// IOBackendLoop uses Linux kernel loop devices (default).
	IOBackendLoop IOBackend = "loop"
	// IOBackendNBD serves disk.img via multi-connection in-process Linux NBD
	// with userspace O_DIRECT and GPFS-aligned write coalescing.
	IOBackendNBD IOBackend = "nbd"
	// IOBackendAuto selects NBD on GPFS pools (when the nbd kernel backend is
	// available) and loop on all other backends.
	IOBackendAuto IOBackend = "auto"
)

// ParseIOBackend validates an ioBackend StorageClass parameter value. Empty
// defaults to loop.
func ParseIOBackend(raw string) (IOBackend, error) {
	switch IOBackend(strings.ToLower(raw)) {
	case "", IOBackendLoop:
		return IOBackendLoop, nil
	case IOBackendNBD:
		return IOBackendNBD, nil
	case IOBackendAuto:
		return IOBackendAuto, nil
	}
	return "", fmt.Errorf("ioBackend %q must be %q, %q or %q", raw, IOBackendLoop, IOBackendNBD, IOBackendAuto)
}

// ParseWriteCoalesce validates a writeCoalesce StorageClass parameter value.
// Empty defaults to CoalesceAuto.
func ParseWriteCoalesce(raw string) (nbddev.CoalesceMode, error) {
	switch nbddev.CoalesceMode(strings.ToLower(raw)) {
	case "", nbddev.CoalesceAuto:
		return nbddev.CoalesceAuto, nil
	case nbddev.CoalesceSync:
		return nbddev.CoalesceSync, nil
	case nbddev.CoalesceOff:
		return nbddev.CoalesceOff, nil
	}
	return "", fmt.Errorf("writeCoalesce %q must be %q, %q or %q",
		raw, nbddev.CoalesceAuto, nbddev.CoalesceSync, nbddev.CoalesceOff)
}

var byteRateSuffixes = []struct {
	suffix string
	mult   int64
}{
	{"Ti", 1 << 40},
	{"Gi", 1 << 30},
	{"Mi", 1 << 20},
	{"Ki", 1 << 10},
	{"T", 1000 * 1000 * 1000 * 1000},
	{"G", 1000 * 1000 * 1000},
	{"M", 1000 * 1000},
	{"K", 1000},
	{"k", 1000},
}

// ParseByteRate parses a non-negative byte count or rate supporting integer
// bytes and Ki/Mi/Gi/K/M/G (and Ti/T) suffixes.
func ParseByteRate(raw string) (int64, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty byte rate")
	}
	if strings.HasPrefix(raw, "-") {
		return 0, fmt.Errorf("byte rate %q must not be negative", raw)
	}
	var mult int64 = 1
	numStr := raw
	for _, s := range byteRateSuffixes {
		if prefix, ok := strings.CutSuffix(raw, s.suffix); ok {
			mult = s.mult
			numStr = prefix
			break
		}
	}
	if numStr == "" {
		return 0, fmt.Errorf("invalid byte rate %q", raw)
	}
	v, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte rate %q: %w", raw, err)
	}
	if v > uint64(math.MaxInt64/mult) {
		return 0, fmt.Errorf("byte rate %q overflows int64", raw)
	}
	return int64(v) * mult, nil
}

// ParseEphemeralSize parses a CSI ephemeral volume size string and aligns it
// using RoundSize.
func ParseEphemeralSize(raw string) (int64, error) {
	n, err := ParseByteRate(raw)
	if err != nil {
		return 0, err
	}
	return RoundSize(n, 0)
}

// TopologyKey returns the CSI topology key for a storage pool.
func TopologyKey(driverName, poolName string) string {
	if driverName == "" {
		driverName = DefaultDriverName
	}
	return driverName + "/pool-" + poolName
}

const (
	mountOptRelatime    = "relatime"
	mountOptStrictatime = "strictatime"
	mountOptNodiratime  = "nodiratime"
	mountOptDiscard     = "discard"
	mountOptNodiscard   = "nodiscard"
	mountOptNodev       = "nodev"
	mountOptNosuid      = "nosuid"
	mountOptNoexec      = "noexec"
	mountOptSync        = "sync"
	mountOptDirsync     = "dirsync"
)

var ext4AllowedFlags = map[string]struct{}{
	optNoatime:          {},
	mountOptRelatime:    {},
	mountOptStrictatime: {},
	mountOptNodiratime:  {},
	mountOptDiscard:     {},
	mountOptNodiscard:   {},
	"delalloc":          {},
	"nodelalloc":        {},
	"data=ordered":      {},
	"data=journal":      {},
	"barrier=1":         {},
	mountOptNodev:       {},
	mountOptNosuid:      {},
	mountOptNoexec:      {},
	"ro":                {},
	"rw":                {},
	mountOptSync:        {},
	mountOptDirsync:     {},
}

var xfsAllowedFlags = map[string]struct{}{
	optNoatime:         {},
	mountOptRelatime:   {},
	mountOptNodiratime: {},
	mountOptDiscard:    {},
	mountOptNodiscard:  {},
	"inode32":          {},
	"inode64":          {},
	mountOptNodev:      {},
	mountOptNosuid:     {},
	mountOptNoexec:     {},
	"ro":               {},
	"rw":               {},
	mountOptSync:       {},
	mountOptDirsync:    {},
}

// ValidateMountFlags validates mount options against a strict per-filesystem
// allowlist, rejecting empty flags, commas, whitespace, NUL bytes, and unknown
// options.
func ValidateMountFlags(fsType string, flags []string) ([]string, error) {
	ft, err := ParseFSType(fsType)
	if err != nil {
		return nil, err
	}
	if len(flags) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(flags))
	for _, f := range flags {
		if err := validateSingleMountFlag(ft, f); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

func validateSingleMountFlag(ft FSType, flag string) error {
	if flag == "" {
		return fmt.Errorf("mount flag must not be empty")
	}
	if strings.ContainsRune(flag, 0) || strings.ContainsRune(flag, ',') || strings.ContainsFunc(flag, unicode.IsSpace) {
		return fmt.Errorf("mount flag %q contains forbidden characters", flag)
	}
	switch ft {
	case FSTypeExt4:
		if _, ok := ext4AllowedFlags[flag]; ok {
			return nil
		}
		if val, ok := strings.CutPrefix(flag, "commit="); ok && isPositiveUint(val) {
			return nil
		}
	case FSTypeXFS:
		if _, ok := xfsAllowedFlags[flag]; ok {
			return nil
		}
		if val, ok := strings.CutPrefix(flag, "allocsize="); ok && isPositiveMountSize(val) {
			return nil
		}
		if val, ok := strings.CutPrefix(flag, "logbsize="); ok && isPositiveMountSize(val) {
			return nil
		}
	}
	return fmt.Errorf("mount flag %q is not allowed for %s", flag, ft)
}

func isPositiveUint(raw string) bool {
	if raw == "" {
		return false
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	return err == nil && v > 0
}

// validateAnyFSMountFlags accepts flags that are valid for at least one
// supported filesystem (ext4 or xfs), used on controller paths where fsType
// is omitted and later inherited or defaulted.
func validateAnyFSMountFlags(flags []string) ([]string, error) {
	if len(flags) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(flags))
	for _, f := range flags {
		if validateSingleMountFlag(FSTypeExt4, f) != nil && validateSingleMountFlag(FSTypeXFS, f) != nil {
			return nil, fmt.Errorf("mount flag %q is not allowed for %s or %s", f, FSTypeExt4, FSTypeXFS)
		}
		out = append(out, f)
	}
	return out, nil
}

func isPositiveMountSize(raw string) bool {
	if raw == "" {
		return false
	}
	numStr := raw
	// Linux kernel fs/xfs/xfs_super.c:suffix_kstrtoint() only accepts single-char
	// suffixes (k/K/m/M/g/G); Ki/Mi/Gi are rejected with -EINVAL at mount time.
	for _, s := range []string{"k", "K", "m", "M", "g", "G"} {
		if prefix, ok := strings.CutSuffix(raw, s); ok {
			numStr = prefix
			break
		}
	}
	return isPositiveUint(numStr)
}

// SnapshotStrategy selects how CreateSnapshot copies an image.
type SnapshotStrategy string

const (
	// StrategyAuto tries a reflink and falls back to a sparse copy.
	StrategyAuto SnapshotStrategy = "auto"
	// StrategyReflink requires FICLONE (XFS, Btrfs, NFS 4.2 servers with CLONE).
	StrategyReflink SnapshotStrategy = "reflink"
	// StrategyCopy always copies (server-side via copy_file_range when the
	// filesystem offers it).
	StrategyCopy SnapshotStrategy = "copy"
	// StrategyCephSnapDir creates a CephFS snapshot of the volume directory.
	StrategyCephSnapDir SnapshotStrategy = "cephfs-snapdir"
)

func parseCloneStrategy(raw string) (SnapshotStrategy, error) {
	switch SnapshotStrategy(raw) {
	case StrategyAuto, StrategyReflink, StrategyCopy:
		return SnapshotStrategy(raw), nil
	}
	return "", fmt.Errorf("must be %s, %s or %s", StrategyAuto, StrategyReflink, StrategyCopy)
}

// ReadOnlyMode selects how read-only publishes expose a volume.
type ReadOnlyMode string

const (
	// ReadOnlyMount attaches the image to a read-only loop device and mounts
	// its filesystem read-only (with noload/norecovery). This is the default
	// for general-purpose workloads.
	ReadOnlyMount ReadOnlyMode = "mount"
	// ReadOnlyRaw exposes disk.img as a read-only file bind-mounted inside a
	// private isolated directory (hiding sibling volume metadata) so the
	// workload never mounts the filesystem. Used by unprivileged userspace
	// readers that parse the image directly (backup, export, image-layer
	// tooling). The node still binds a read-only loop device without autoclear,
	// only so that the kernel holds the shared lock across plugin restarts.
	ReadOnlyRaw ReadOnlyMode = "raw"
)

// ParseReadOnlyMode validates the readOnlyMode StorageClass parameter.
func ParseReadOnlyMode(raw string) (ReadOnlyMode, error) {
	switch ReadOnlyMode(raw) {
	case "", ReadOnlyMount:
		return ReadOnlyMount, nil
	case ReadOnlyRaw:
		return ReadOnlyRaw, nil
	}
	return "", fmt.Errorf("readOnlyMode %q must be %q or %q", raw, ReadOnlyMount, ReadOnlyRaw)
}

// VolumeParams are the StorageClass parameters the node needs; they travel
// in the volume context.
type VolumeParams struct {
	Pool                  string
	DirectIO              loopdev.DirectIOMode
	TrimOnUnmount         bool
	TrimMinLength         uint64
	MMP                   bool
	ReadOnlyMode          ReadOnlyMode
	FSType                FSType
	BytesPerInode         uint64
	ReservedBlocksPct     int
	TrimInterval          time.Duration
	AllowLiveClone        bool
	AllowUnfrozenLiveCopy bool
	CloneStrategy         SnapshotStrategy
	Encrypted             bool
	VolumeMode            VolMode
	AllowBlockMode        bool
	IOBackend             IOBackend
	WriteCoalesce         nbddev.CoalesceMode
	Preallocate           bool
	QoS                   QoSLimits
}

// injectedParamPrefixes are key prefixes the CSI sidecars add to the volume
// and snapshot attributes they pass back. They are not StorageClass
// parameters and must be ignored rather than rejected:
//   - csi.storage.k8s.io/* are provisioner substitutions (pv/name, pvc/name,
//     ...) that appear in the volume context.
//   - storage.kubernetes.io/* is the provisioner identity external-provisioner
//     writes into the PV's volumeAttributes, which kubelet hands back to
//     NodePublishVolume in the volume context.
var injectedParamPrefixes = []string{"csi.storage.k8s.io/", "storage.kubernetes.io/"}

func isInjectedParam(key string) bool {
	for _, prefix := range injectedParamPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// ParseVolumeParams validates StorageClass parameters. Unknown keys are
// rejected so typos do not silently fall back to defaults; keys added by the
// CSI sidecars (see injectedParamPrefixes) are ignored.
func ParseVolumeParams(in map[string]string) (VolumeParams, error) {
	return parseVolumeParams(in, true)
}

// parseVolumeContext reads the parameters back from a volume context at
// publish time. Unknown keys are ignored there: the controller already
// validated the StorageClass, and a newer controller may add keys an older
// node plugin does not know during a rolling upgrade.
func parseVolumeContext(in map[string]string) (VolumeParams, error) {
	return parseVolumeParams(in, false)
}

var minTrimInterval = MinTrimInterval

func parseTrimInterval(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, fmt.Errorf("must not be negative")
	}
	if d > 0 && d < minTrimInterval {
		return 0, fmt.Errorf("must be 0 or at least %s", minTrimInterval)
	}
	return d, nil
}

const (
	minBytesPerInode uint64 = 4096
	maxBytesPerInode uint64 = 67108864
	maxReservedPct   int    = 50
)

func parseVolumeParams(in map[string]string, strict bool) (VolumeParams, error) {
	out := VolumeParams{
		DirectIO:      loopdev.DirectIORequired,
		TrimOnUnmount: true,
		TrimMinLength: 1 << 20,
		MMP:           true,
		ReadOnlyMode:  ReadOnlyMount,
		FSType:        FSTypeExt4,
		CloneStrategy: StrategyAuto,
		VolumeMode:    VolModeFilesystem,
		IOBackend:     IOBackendLoop,
		WriteCoalesce: nbddev.CoalesceAuto,
	}
	for k, v := range in {
		if isQoSParam(k) || k == ParamFsType || k == csiParamFsType {
			continue
		}
		if err := applyVolumeParam(&out, k, v, strict); err != nil {
			return VolumeParams{}, fmt.Errorf("parameter %s=%q: %w", k, v, err)
		}
	}
	fsType, err := resolveFSTypeParams(in)
	if err != nil {
		return VolumeParams{}, err
	}
	out.FSType = fsType
	if _, err := applyQoSLimits(in, &out.QoS); err != nil {
		return VolumeParams{}, err
	}
	return out, nil
}

func isQoSParam(key string) bool {
	switch key {
	case ParamIOPSLimit, ParamReadIOPSLimit, ParamWriteIOPSLimit,
		ParamBPSLimit, ParamReadBPSLimit, ParamWriteBPSLimit:
		return true
	}
	return false
}

func applyVolumeParam(out *VolumeParams, k, v string, strict bool) error {
	var err error
	switch k {
	case ParamPool:
		out.Pool = v
	case ParamDirectIO:
		out.DirectIO, err = loopdev.ParseDirectIOMode(v)
	case ParamTrimOnUnmount:
		out.TrimOnUnmount, err = strconv.ParseBool(v)
	case ParamTrimMinLength:
		out.TrimMinLength, err = strconv.ParseUint(v, 10, 64)
	case ParamMMP:
		out.MMP, err = strconv.ParseBool(v)
	case ParamReadOnlyMode:
		out.ReadOnlyMode, err = ParseReadOnlyMode(v)
	case ParamBytesPerInode:
		var bpi uint64
		bpi, err = strconv.ParseUint(v, 10, 64)
		if err == nil && bpi != 0 && (bpi < minBytesPerInode || bpi > maxBytesPerInode) {
			err = fmt.Errorf("must be 0 or between %d and %d", minBytesPerInode, maxBytesPerInode)
		}
		out.BytesPerInode = bpi
	case ParamReservedBlocksPct:
		var pct int
		pct, err = strconv.Atoi(v)
		if err == nil && (pct < 0 || pct > maxReservedPct) {
			err = fmt.Errorf("must be between 0 and %d", maxReservedPct)
		}
		out.ReservedBlocksPct = pct
	case ParamTrimInterval:
		out.TrimInterval, err = parseTrimInterval(v)
	case ParamAllowLiveClone:
		out.AllowLiveClone, err = strconv.ParseBool(v)
	case ParamAllowUnfrozenLiveCopy:
		out.AllowUnfrozenLiveCopy, err = strconv.ParseBool(v)
	case ParamCloneStrategy:
		out.CloneStrategy, err = parseCloneStrategy(v)
	case ParamEncrypted:
		out.Encrypted, err = strconv.ParseBool(v)
	case ParamVolumeMode:
		out.VolumeMode, err = ParseVolMode(v)
	case ParamAllowBlockMode:
		out.AllowBlockMode, err = strconv.ParseBool(v)
	case ParamIOBackend:
		out.IOBackend, err = ParseIOBackend(v)
	case ParamWriteCoalesce:
		out.WriteCoalesce, err = ParseWriteCoalesce(v)
	case ParamPreallocate:
		out.Preallocate, err = strconv.ParseBool(v)
	default:
		if strict && !isInjectedParam(k) {
			err = fmt.Errorf("unknown parameter")
		}
	}
	return err
}

func resolveFSTypeParams(in map[string]string) (FSType, error) {
	fsRaw, hasFS := in[ParamFsType]
	csiRaw, hasCSI := in[csiParamFsType]

	if hasFS && fsRaw != "" {
		ft, err := ParseFSType(fsRaw)
		if err != nil {
			return "", fmt.Errorf("parameter %s=%q: %w", ParamFsType, fsRaw, err)
		}
		if hasCSI && csiRaw != "" {
			csiFT, err := ParseFSType(csiRaw)
			if err != nil {
				return "", fmt.Errorf("parameter %s=%q: %w", csiParamFsType, csiRaw, err)
			}
			if csiFT != ft {
				return "", fmt.Errorf("parameter %s=%q conflicts with %s=%q", ParamFsType, fsRaw, csiParamFsType, csiRaw)
			}
		}
		return ft, nil
	}
	if hasCSI {
		ft, err := ParseFSType(csiRaw)
		if err != nil {
			return "", fmt.Errorf("parameter %s=%q: %w", csiParamFsType, csiRaw, err)
		}
		return ft, nil
	}
	return FSTypeExt4, nil
}

func applyQoSLimits(in map[string]string, dst *QoSLimits) (bool, error) {
	var present bool
	if v, ok := in[ParamIOPSLimit]; ok {
		present = true
		n, err := parseNonNegativeInt64(v)
		if err != nil {
			return false, fmt.Errorf("parameter %s=%q: %w", ParamIOPSLimit, v, err)
		}
		dst.ReadIOPS = n
		dst.WriteIOPS = n
	}
	for _, spec := range []struct {
		key string
		dst *int64
	}{
		{ParamReadIOPSLimit, &dst.ReadIOPS},
		{ParamWriteIOPSLimit, &dst.WriteIOPS},
	} {
		if v, ok := in[spec.key]; ok {
			present = true
			n, err := parseNonNegativeInt64(v)
			if err != nil {
				return false, fmt.Errorf("parameter %s=%q: %w", spec.key, v, err)
			}
			*spec.dst = n
		}
	}
	if v, ok := in[ParamBPSLimit]; ok {
		present = true
		n, err := ParseByteRate(v)
		if err != nil {
			return false, fmt.Errorf("parameter %s=%q: %w", ParamBPSLimit, v, err)
		}
		dst.ReadBPS = n
		dst.WriteBPS = n
	}
	for _, spec := range []struct {
		key string
		dst *int64
	}{
		{ParamReadBPSLimit, &dst.ReadBPS},
		{ParamWriteBPSLimit, &dst.WriteBPS},
	} {
		if v, ok := in[spec.key]; ok {
			present = true
			n, err := ParseByteRate(v)
			if err != nil {
				return false, fmt.Errorf("parameter %s=%q: %w", spec.key, v, err)
			}
			*spec.dst = n
		}
	}
	return present, nil
}

func parseNonNegativeInt64(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("must be >= 0")
	}
	return n, nil
}

// Context renders the parameters the node plugin reads at publish time.
func (p VolumeParams) Context() map[string]string {
	roMode := p.ReadOnlyMode
	if roMode == "" {
		roMode = ReadOnlyMount
	}
	ctx := map[string]string{
		ParamPool:          p.Pool,
		ParamDirectIO:      string(p.DirectIO),
		ParamTrimOnUnmount: strconv.FormatBool(p.TrimOnUnmount),
		ParamTrimMinLength: strconv.FormatUint(p.TrimMinLength, 10),
		ParamReadOnlyMode:  string(roMode),
	}
	if !p.MMP {
		ctx[ParamMMP] = strconv.FormatBool(false)
	}
	if p.FSType != "" && p.FSType != FSTypeExt4 {
		ctx[ParamFsType] = string(p.FSType)
	}
	if p.BytesPerInode > 0 {
		ctx[ParamBytesPerInode] = strconv.FormatUint(p.BytesPerInode, 10)
	}
	if p.ReservedBlocksPct > 0 {
		ctx[ParamReservedBlocksPct] = strconv.Itoa(p.ReservedBlocksPct)
	}
	if p.TrimInterval > 0 {
		ctx[ParamTrimInterval] = p.TrimInterval.String()
	}
	if p.AllowLiveClone {
		ctx[ParamAllowLiveClone] = strconv.FormatBool(true)
	}
	if p.AllowUnfrozenLiveCopy {
		ctx[ParamAllowUnfrozenLiveCopy] = strconv.FormatBool(true)
	}
	if p.CloneStrategy != "" && p.CloneStrategy != StrategyAuto {
		ctx[ParamCloneStrategy] = string(p.CloneStrategy)
	}
	if p.Encrypted {
		ctx[ParamEncrypted] = strconv.FormatBool(true)
	}
	if p.VolumeMode != "" && p.VolumeMode != VolModeFilesystem {
		ctx[ParamVolumeMode] = string(p.VolumeMode)
	}
	if p.AllowBlockMode {
		ctx[ParamAllowBlockMode] = strconv.FormatBool(true)
	}
	if p.IOBackend != "" && p.IOBackend != IOBackendLoop {
		ctx[ParamIOBackend] = string(p.IOBackend)
	}
	if p.WriteCoalesce != "" && p.WriteCoalesce != nbddev.CoalesceAuto {
		ctx[ParamWriteCoalesce] = string(p.WriteCoalesce)
	}
	if p.Preallocate {
		ctx[ParamPreallocate] = strconv.FormatBool(true)
	}
	if p.QoS.ReadIOPS > 0 {
		ctx[ParamReadIOPSLimit] = strconv.FormatInt(p.QoS.ReadIOPS, 10)
	}
	if p.QoS.WriteIOPS > 0 {
		ctx[ParamWriteIOPSLimit] = strconv.FormatInt(p.QoS.WriteIOPS, 10)
	}
	if p.QoS.ReadBPS > 0 {
		ctx[ParamReadBPSLimit] = strconv.FormatInt(p.QoS.ReadBPS, 10)
	}
	if p.QoS.WriteBPS > 0 {
		ctx[ParamWriteBPSLimit] = strconv.FormatInt(p.QoS.WriteBPS, 10)
	}
	return ctx
}

// MutableVolumeParams holds StorageClass/VolumeAttributesClass parameters
// that may be modified after volume creation.
type MutableVolumeParams struct {
	TrimOnUnmount *bool
	TrimMinLength *uint64
	TrimInterval  *time.Duration
	QoS           *QoSLimits
}

// ParseMutableParams validates VolumeAttributesClass mutable parameters,
// allowing only trimOnUnmount, trimMinLength, trimInterval, iopsLimit,
// readIopsLimit, writeIopsLimit, bpsLimit, readBpsLimit, and writeBpsLimit.
func ParseMutableParams(in map[string]string) (MutableVolumeParams, error) {
	var out MutableVolumeParams
	for k, v := range in {
		if isQoSParam(k) {
			continue
		}
		var err error
		switch k {
		case ParamTrimOnUnmount:
			var b bool
			b, err = strconv.ParseBool(v)
			if err == nil {
				out.TrimOnUnmount = &b
			}
		case ParamTrimMinLength:
			var n uint64
			n, err = strconv.ParseUint(v, 10, 64)
			if err == nil {
				out.TrimMinLength = &n
			}
		case ParamTrimInterval:
			var d time.Duration
			d, err = parseTrimInterval(v)
			if err == nil {
				out.TrimInterval = &d
			}
		default:
			err = fmt.Errorf("parameter is immutable or unknown")
		}
		if err != nil {
			return MutableVolumeParams{}, fmt.Errorf("parameter %s=%q: %w", k, v, err)
		}
	}
	var qos QoSLimits
	hasQoS, err := applyQoSLimits(in, &qos)
	if err != nil {
		return MutableVolumeParams{}, err
	}
	if hasQoS {
		out.QoS = &qos
	}
	return out, nil
}

// SnapshotParams are VolumeSnapshotClass parameters.
type SnapshotParams struct {
	Strategy SnapshotStrategy
	// AllowLiveCopy permits a non-atomic copy of an image that is mounted
	// read-write. The controller coordinates host-side FIFREEZE/FITHAW with
	// the lease-holding node plugin around the copy.
	AllowLiveCopy bool
	// AllowUnfrozenLiveCopy permits falling back to an unfrozen live copy when
	// host-side FIFREEZE cannot be acknowledged (e.g. raw block volumes with
	// external application quiescing or legacy nodes). Default false (fail-closed)
	// so live snapshots never silently produce torn images.
	AllowUnfrozenLiveCopy bool
}

// ParseSnapshotParams validates VolumeSnapshotClass parameters.
func ParseSnapshotParams(in map[string]string) (SnapshotParams, error) {
	out := SnapshotParams{Strategy: StrategyAuto}
	for k, v := range in {
		var err error
		switch k {
		case ParamSnapshotStrategy:
			switch SnapshotStrategy(v) {
			case StrategyAuto, StrategyReflink, StrategyCopy, StrategyCephSnapDir:
				out.Strategy = SnapshotStrategy(v)
			default:
				err = fmt.Errorf("must be %s, %s, %s or %s", StrategyAuto, StrategyReflink, StrategyCopy, StrategyCephSnapDir)
			}
		case ParamAllowLiveCopy:
			out.AllowLiveCopy, err = strconv.ParseBool(v)
		case ParamAllowUnfrozenLiveCopy:
			out.AllowUnfrozenLiveCopy, err = strconv.ParseBool(v)
		default:
			if !isInjectedParam(k) {
				err = fmt.Errorf("unknown parameter")
			}
		}
		if err != nil {
			return SnapshotParams{}, fmt.Errorf("parameter %s=%q: %w", k, v, err)
		}
	}
	return out, nil
}
