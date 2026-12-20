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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/scclabs/loop-csi/pkg/loopdev"
	"github.com/scclabs/loop-csi/pkg/nbddev"
)

// DefaultExecTimeout bounds external e2fsprogs invocations when the caller
// context has no deadline.
const DefaultExecTimeout = 5 * time.Minute

const (
	cmdMkfsExt4  = "mkfs.ext4"
	cmdE2fsck    = "e2fsck"
	cmdResize2fs = "resize2fs"
	cmdMkfsXFS   = "mkfs.xfs"
	cmdXFSGrowfs = "xfs_growfs"
	cmdXFSAdmin  = "xfs_admin"
	cmdTune2fs   = "tune2fs"
	cmdCryptset  = "cryptsetup"
)

var allowedCommands = map[string]struct{}{
	cmdMkfsExt4:  {},
	cmdE2fsck:    {},
	cmdResize2fs: {},
	cmdMkfsXFS:   {},
	cmdXFSGrowfs: {},
	cmdXFSAdmin:  {},
	cmdTune2fs:   {},
	cmdCryptset:  {},
}

// Runner executes e2fsprogs. Tests replace it.
type Runner interface {
	Run(ctx context.Context, name string, args ...string) ([]byte, error)
}

// ExecRunner runs allowlisted filesystem helpers resolved from a fixed set of
// root-owned system directories, with a minimal environment and bounded
// timeouts.
type ExecRunner struct{}

// Run executes name and returns its combined output.
func (ExecRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if _, ok := allowedCommands[name]; !ok {
		return nil, fmt.Errorf("command %q is not allowlisted", name)
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultExecTimeout)
		defer cancel()
	}
	bin, err := resolveTrustedBinary(name)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = cleanExecEnv
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("%s %v: %w: %s", name, args, err, bytes.TrimSpace(out))
	}
	return out, nil
}

// ext4 superblock fields used by the driver (fs/ext4/ext4.h).
const (
	sbOffset         = 1024
	sbSize           = 1024
	sbMagic          = 0xEF53
	sbStateErrors    = 0x0002
	incompatRecover  = 0x0004
	incompat64Bit    = 0x0080
	incompatMMP      = 0x0100
	offBlocksCountLo = 0x04
	offLogBlockSize  = 0x18
	offMagic         = 0x38
	offState         = 0x3A
	offIncompat      = 0x60
	offBlocksCountHi = 0x150
)

// XFS superblock fields (fs/xfs/libxfs/xfs_format.h).
const (
	xfsMagic        = 0x58465342 // "XFSB"
	xfsOffMagic     = 0x00
	xfsOffBlockSize = 0x04
	xfsOffDBlocks   = 0x08
	xfsMinSBSize    = 0x10
)

// Superblock is the part of an ext4 or XFS superblock the driver acts on.
type Superblock struct {
	FSType      FSType
	BlockSize   uint64
	BlocksCount uint64
	// Errors is set when the kernel recorded a filesystem error; the image
	// gets e2fsck -p before its next mount.
	Errors bool
	// NeedsRecovery is set while the journal has unreplayed transactions.
	NeedsRecovery bool
	MMP           bool
}

// Size is the filesystem size in bytes, clamped to math.MaxInt64 on overflow.
func (s Superblock) Size() int64 {
	hi, lo := bits.Mul64(s.BlockSize, s.BlocksCount)
	if hi != 0 || lo > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(lo)
}

// errUnrecognizedFS means the file does not start with an ext4 or XFS superblock.
var errUnrecognizedFS = errors.New("no ext4 or xfs superblock")

// readSuperblock parses the primary superblock of an ext4 or XFS image without
// following symlinks.
func readSuperblock(path string) (Superblock, error) {
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if err != nil {
		return Superblock{}, err
	}
	defer func() { _ = f.Close() }()
	return readSuperblockFile(f, path)
}

// readDeviceSuperblock reads the primary ext4 or XFS superblock from a loop
// device (/dev/loopN) or validated dm-crypt mapper device
// (/dev/mapper/loop-csi-<16hex>).
func readDeviceSuperblock(devPath string) (Superblock, error) {
	resolved, err := resolveBlockOrLoopDevice(devPath)
	if err != nil {
		return Superblock{}, err
	}
	f, err := os.OpenFile(resolved, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return Superblock{}, fmt.Errorf("%s: %w", resolved, ErrSymlink)
		}
		return Superblock{}, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return Superblock{}, err
	}
	if !isBlockDevice(st.Mode()) {
		return Superblock{}, fmt.Errorf("%s is not a block device", resolved)
	}
	return readSuperblockFile(f, devPath)
}

func readSuperblockFile(f *os.File, path string) (Superblock, error) {
	var buf [sbOffset + sbSize]byte
	n, err := io.ReadFull(f, buf[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return Superblock{}, fmt.Errorf("read superblock of %s: %w", path, err)
	}
	if n >= xfsMinSBSize && binary.BigEndian.Uint32(buf[xfsOffMagic:]) == xfsMagic {
		return parseXFSSuperblock(buf[:n])
	}
	if n < sbOffset+sbSize {
		return Superblock{}, errUnrecognizedFS
	}
	return parseSuperblock(buf[sbOffset : sbOffset+sbSize])
}

func isBlockDevice(m os.FileMode) bool {
	return m&os.ModeDevice != 0 && m&os.ModeCharDevice == 0
}

func isValidMapperDevicePath(p string) bool {
	const prefix = "/dev/mapper/loop-csi-"
	if len(p) != len(prefix)+16 || !strings.HasPrefix(p, prefix) {
		return false
	}
	for i := len(prefix); i < len(p); i++ {
		c := p[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isDMDevicePath(p string) bool {
	const prefix = "/dev/dm-"
	if len(p) <= len(prefix) || !strings.HasPrefix(p, prefix) {
		return false
	}
	for i := len(prefix); i < len(p); i++ {
		if p[i] < '0' || p[i] > '9' {
			return false
		}
	}
	return true
}

func resolveMapperDevice(dev string) (string, error) {
	if !isValidMapperDevicePath(dev) {
		return "", fmt.Errorf("invalid mapper device %q", dev)
	}
	lstat, err := os.Lstat(dev)
	if err != nil {
		return "", fmt.Errorf("mapper device %s: %w", dev, err)
	}
	var resolved string
	if lstat.Mode()&os.ModeSymlink != 0 {
		resolved, err = filepath.EvalSymlinks(dev)
		if err != nil {
			return "", fmt.Errorf("resolve mapper device %s: %w", dev, err)
		}
		if !isDMDevicePath(resolved) {
			return "", fmt.Errorf("mapper device %s resolves to unexpected target %q", dev, resolved)
		}
	} else {
		resolved = dev
	}
	st, err := os.Lstat(resolved)
	if err != nil {
		return "", fmt.Errorf("mapper device target %s: %w", resolved, err)
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("mapper device target %s: %w", resolved, ErrSymlink)
	}
	if !isBlockDevice(st.Mode()) {
		return "", fmt.Errorf("mapper device target %s is not a block device", resolved)
	}
	return resolved, nil
}

func isManagedBlockDevicePath(dev string) bool {
	return loopdev.IsLoopDevicePath(dev) || nbddev.IsNBDDevicePath(dev)
}

func resolveBlockOrLoopDevice(dev string) (string, error) {
	if isManagedBlockDevicePath(dev) {
		if st, err := os.Lstat(dev); err == nil && st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("device %s: %w", dev, ErrSymlink)
		}
		return dev, nil
	}
	if isValidMapperDevicePath(dev) {
		return resolveMapperDevice(dev)
	}
	return "", fmt.Errorf("invalid loop, nbd, or mapper device %q", dev)
}

func parseXFSSuperblock(buf []byte) (Superblock, error) {
	be := binary.BigEndian
	if be.Uint32(buf[xfsOffMagic:]) != xfsMagic {
		return Superblock{}, errUnrecognizedFS
	}
	bs := uint64(be.Uint32(buf[xfsOffBlockSize:]))
	if bs < 512 || bs > 65536 || bs&(bs-1) != 0 {
		return Superblock{}, fmt.Errorf("xfs block size %d is out of range", bs)
	}
	return Superblock{
		FSType:      FSTypeXFS,
		BlockSize:   bs,
		BlocksCount: be.Uint64(buf[xfsOffDBlocks:]),
	}, nil
}

func parseSuperblock(buf []byte) (Superblock, error) {
	le := binary.LittleEndian
	if le.Uint16(buf[offMagic:]) != sbMagic {
		return Superblock{}, errUnrecognizedFS
	}
	logBS := le.Uint32(buf[offLogBlockSize:])
	if logBS > 6 {
		return Superblock{}, fmt.Errorf("ext4 block size 1024<<%d is out of range", logBS)
	}
	incompat := le.Uint32(buf[offIncompat:])
	count := uint64(le.Uint32(buf[offBlocksCountLo:]))
	if incompat&incompat64Bit != 0 {
		count |= uint64(le.Uint32(buf[offBlocksCountHi:])) << 32
	}
	return Superblock{
		FSType:        FSTypeExt4,
		BlockSize:     1024 << logBS,
		BlocksCount:   count,
		Errors:        le.Uint16(buf[offState:])&sbStateErrors != 0,
		NeedsRecovery: incompat&incompatRecover != 0,
		MMP:           incompat&incompatMMP != 0,
	}, nil
}

// detectFSType reads the superblock of the image at path and returns its
// filesystem type.
func detectFSType(path string) (FSType, error) {
	sb, err := readSuperblock(path)
	if err != nil {
		return "", err
	}
	return sb.FSType, nil
}

// mmpUpdateInterval is how often the kernel rewrites the MMP block. A mount
// waits about twice this long to make sure no other node is updating it.
const mmpUpdateInterval = 5

// CreateImageOptions configures sparse disk image creation.
type CreateImageOptions struct {
	Size              int64
	FSType            FSType
	MMP               bool
	BytesPerInode     uint64
	ReservedBlocksPct int
	SkipFormat        bool
	Preallocate       bool
	// StagingDir, when set, holds the temporary image while it is created
	// (<pool>/.staging); otherwise it is created next to the image.
	StagingDir string
}

// createImageWithOptions creates a sparse (or preallocated when opts.Preallocate
// is set) image of opts.Size bytes at path and formats it unless SkipFormat is
// set. It is idempotent: an existing image is kept (and grown if it is smaller).
// The image is built under a temporary name and renamed into place, so a crash
// never leaves a half-formatted disk.img.
func createImageWithOptions(ctx context.Context, run Runner, path string, opts CreateImageOptions) error {
	if opts.Size < 0 {
		return fmt.Errorf("image size %d must not be negative", opts.Size)
	}
	if opts.SkipFormat {
		f, err := openNoFollowRegular(path, os.O_RDONLY)
		if err == nil {
			_ = f.Close()
			return growImageWithPrealloc(path, opts.Size, opts.Preallocate)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return createSparseTemp(path, opts.StagingDir, opts.Size, opts.Preallocate, nil)
	}
	fsType, err := ParseFSType(string(opts.FSType))
	if err != nil {
		return err
	}
	if opts.ReservedBlocksPct < 0 || opts.ReservedBlocksPct > maxReservedPct {
		return fmt.Errorf("reservedBlocksPercentage %d must be between 0 and %d", opts.ReservedBlocksPct, maxReservedPct)
	}
	if opts.BytesPerInode != 0 && (opts.BytesPerInode < minBytesPerInode || opts.BytesPerInode > maxBytesPerInode) {
		return fmt.Errorf("bytesPerInode %d must be 0 or between %d and %d", opts.BytesPerInode, minBytesPerInode, maxBytesPerInode)
	}
	if sb, err := readSuperblock(path); err == nil {
		if sb.FSType != fsType {
			return fmt.Errorf("existing image %s has filesystem %s, want %s", path, sb.FSType, fsType)
		}
		return growImageWithPrealloc(path, opts.Size, opts.Preallocate)
	} else if !errors.Is(err, errUnrecognizedFS) && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if run == nil {
		run = ExecRunner{}
	}
	return createSparseTemp(path, opts.StagingDir, opts.Size, opts.Preallocate, func(tmp string) error {
		return formatImage(ctx, run, tmp, fsType, opts)
	})
}

func formatImage(ctx context.Context, run Runner, tmp string, fsType FSType, opts CreateImageOptions) error {
	if fsType == FSTypeXFS {
		_, err := run.Run(ctx, cmdMkfsXFS, "-f", "-b", "size=4096", "-s", "size=4096", "--", tmp)
		return err
	}
	// metadata_csum_seed lets tune2fs -U random update a cloned or live-frozen
	// image's UUID immediately without requiring an e2fsck -f pass.
	features := "^orphan_file,metadata_csum_seed"
	ext := "lazy_itable_init=1,lazy_journal_init=1,nodiscard"
	if opts.MMP {
		features += ",mmp"
		ext += ",mmp_update_interval=" + strconv.Itoa(mmpUpdateInterval)
	}
	args := []string{"-F", "-q", "-b", "4096", "-m", strconv.Itoa(opts.ReservedBlocksPct)}
	if opts.BytesPerInode > 0 {
		args = append(args, "-i", strconv.FormatUint(opts.BytesPerInode, 10))
	}
	args = append(args, "-O", features, "-E", ext, "--", tmp)
	_, err := run.Run(ctx, cmdMkfsExt4, args...)
	return err
}

// createSparseTemp builds the image under a temporary name in staging (or
// next to path when staging is empty, or on another filesystem) and renames
// it into place.
func createSparseTemp(path, staging string, size int64, preallocate bool, format func(tmp string) error) error {
	if staging != "" {
		err := createSparseTempIn(path, staging, size, preallocate, format)
		if !errors.Is(err, syscall.EXDEV) {
			return err
		}
	}
	return createSparseTempIn(path, "", size, preallocate, format)
}

func createSparseTempIn(path, staging string, size int64, preallocate bool, format func(tmp string) error) error {
	dir := filepath.Dir(path)
	if st, err := os.Lstat(dir); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s: %w", dir, ErrSymlink)
	}
	tmpDir := dir
	if staging != "" {
		tmpDir = staging
	}
	f, err := os.CreateTemp(tmpDir, "."+filepath.Base(path)+".creating-*")
	if err != nil {
		return err
	}
	_ = lockFile(f, true)
	tmp := f.Name()
	cleanupTmp := true
	defer func() {
		_ = f.Close()
		if cleanupTmp {
			_ = os.Remove(tmp)
		}
	}()
	if preallocate {
		if err := preallocateFile(f, 0, size); err != nil {
			return fmt.Errorf("preallocate %s (%d bytes): %w", tmp, size, err)
		}
	} else if err := f.Truncate(size); err != nil {
		return fmt.Errorf("truncate %s: %w", tmp, err)
	}
	if format != nil {
		if err := format(tmp); err != nil {
			return err
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	cleanupTmp = false
	_ = syncDir(dir)
	return nil
}

// regenerateFSUUID assigns a fresh filesystem UUID to a cloned or restored
// image before it is mounted so cloned volumes do not collide on UUID.
func regenerateFSUUID(ctx context.Context, run Runner, path string, fsType FSType) error {
	f, err := openNoFollowRegular(path, os.O_RDONLY)
	if err != nil {
		return err
	}
	_ = f.Close()
	if run == nil {
		run = ExecRunner{}
	}
	if fsType == "" {
		if detected, dErr := detectFSType(path); dErr == nil {
			fsType = detected
		} else {
			fsType = FSTypeExt4
		}
	}
	switch fsType {
	case FSTypeExt4:
		if handled, err := regenerateExt4UUID(path); handled || err != nil {
			return err
		}
		_, err := run.Run(ctx, cmdTune2fs, "-U", "random", "--", path)
		return err
	case FSTypeXFS:
		before, _, err := readFSUUID(path)
		if err != nil {
			return err
		}
		if _, err := run.Run(ctx, cmdXFSAdmin, "-U", "generate", "--", path); err != nil {
			return err
		}
		// xfs_admin exits 0 without changing anything when the log is dirty
		// (a copy of a frozen, mounted XFS), so check the result.
		after, _, err := readFSUUID(path)
		if err != nil {
			return err
		}
		if after == before {
			return errUUIDUnchanged
		}
		return nil
	default:
		return fmt.Errorf("unsupported fsType %q for UUID regeneration", fsType)
	}
}

// growImage extends an image file to at least size using a single fd to avoid
// symlink/TOCTOU races. The filesystem inside is grown by the node plugin
// (resize2fs) on the next publish or expand.
func growImage(path string, size int64) error {
	return growImageWithPrealloc(path, size, false)
}

func growImageWithPrealloc(path string, size int64, preallocate bool) error {
	f, err := openNoFollowRegular(path, os.O_RDWR)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if preallocate {
		// Ensure both existing sparse holes (e.g. restored from snapshot) and
		// any newly grown range are physically allocated on disk.
		targetSize := max(size, st.Size())
		if err := preallocateFile(f, 0, targetSize); err != nil {
			return fmt.Errorf("preallocate %s to %d: %w", path, targetSize, err)
		}
		return f.Sync()
	}
	if st.Size() >= size {
		return nil
	}
	if err := f.Truncate(size); err != nil {
		return fmt.Errorf("grow %s to %d: %w", path, size, err)
	}
	return f.Sync()
}

// CopyMethod reports how copyImage produced the destination.
type CopyMethod string

const (
	// CopyReflink shared extents with FICLONE.
	CopyReflink CopyMethod = "reflink"
	// CopySparse copied data extents only.
	CopySparse CopyMethod = "copy"
	// CopyTemplate cloned a cached, pre-formatted template image.
	CopyTemplate CopyMethod = "template"
)

// errReflinkUnsupported means the filesystem has no FICLONE between the two
// files.
var errReflinkUnsupported = errors.New("reflink is not supported by this filesystem")

type copyImageOptions struct {
	lockSrc   bool
	verifySrc func() error
	postCopy  func(tmp string) error
}

// copyImageWithContext copies src to dst through a temporary file (in
// staging when set) that is atomically renamed into place, respecting ctx
// cancellation and rateLimitBytesPerSec bandwidth pacing (> 0).
func copyImageWithContext(ctx context.Context, src, dst, staging string, strategy SnapshotStrategy, rateLimitBytesPerSec int64) (CopyMethod, error) {
	return copyImageWithOptions(ctx, src, dst, staging, strategy, rateLimitBytesPerSec, copyImageOptions{})
}

// copyImageLocked copies src to dst like copyImageWithContext while holding a
// shared OFD lock on src for the entire duration of the copy and invoking
// verifySrc under that lock before transferring any bytes.
func copyImageLocked(ctx context.Context, src, dst, staging string, strategy SnapshotStrategy, rateLimitBytesPerSec int64, verifySrc func() error) (CopyMethod, error) {
	return copyImageWithOptions(ctx, src, dst, staging, strategy, rateLimitBytesPerSec, copyImageOptions{
		lockSrc:   true,
		verifySrc: verifySrc,
	})
}

// copyImageWithHook copies src to dst like copyImageWithContext, syncing out
// and invoking postCopy on the OFD-locked temporary file before renaming it
// to dst. If postCopy fails, dst is never created.
func copyImageWithHook(ctx context.Context, src, dst, staging string, strategy SnapshotStrategy, rateLimitBytesPerSec int64, postCopy func(tmp string) error) (CopyMethod, error) {
	return copyImageWithOptions(ctx, src, dst, staging, strategy, rateLimitBytesPerSec, copyImageOptions{postCopy: postCopy})
}

func copyImageWithOptions(ctx context.Context, src, dst, staging string, strategy SnapshotStrategy, rateLimitBytesPerSec int64, opts copyImageOptions) (CopyMethod, error) {
	if staging != "" {
		method, err := copyImageIn(ctx, src, dst, staging, strategy, rateLimitBytesPerSec, opts)
		if !errors.Is(err, syscall.EXDEV) {
			return method, err
		}
	}
	return copyImageIn(ctx, src, dst, "", strategy, rateLimitBytesPerSec, opts)
}

func copyImageIn(ctx context.Context, src, dst, staging string, strategy SnapshotStrategy, rateLimitBytesPerSec int64, opts copyImageOptions) (CopyMethod, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	in, err := openNoFollowRegular(src, os.O_RDONLY)
	if err != nil {
		return "", err
	}
	defer func() { _ = in.Close() }()
	if opts.lockSrc {
		if err := lockFile(in, false); err != nil {
			return "", err
		}
		if opts.verifySrc != nil {
			if err := opts.verifySrc(); err != nil {
				return "", err
			}
		}
	}
	dstDir := filepath.Dir(dst)
	if st, lErr := os.Lstat(dstDir); lErr == nil && st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%s: %w", dstDir, ErrSymlink)
	}
	tmpDir := dstDir
	if staging != "" {
		tmpDir = staging
	}
	out, err := os.CreateTemp(tmpDir, "."+filepath.Base(dst)+".copying-*")
	if err != nil {
		return "", err
	}
	// Hold an OFD lock across writing, postCopy, fsync, and rename so orphan GC
	// never unlinks an active temp image during a slow copy or UUID rewrite.
	_ = lockFile(out, true)
	tmp := out.Name()
	cleanupTmp := true
	defer func() {
		_ = out.Close()
		if cleanupTmp {
			_ = os.Remove(tmp)
		}
	}()
	method := CopySparse
	done := false
	if strategy == StrategyAuto || strategy == StrategyReflink {
		refErr := reflink(out, in)
		switch {
		case refErr == nil:
			method, done = CopyReflink, true
		case errors.Is(refErr, errReflinkUnsupported) && strategy == StrategyAuto:
		default:
			return "", fmt.Errorf("reflink %s: %w", src, refErr)
		}
	}
	if !done {
		if copyErr := sparseCopyCtx(ctx, out, in, rateLimitBytesPerSec); copyErr != nil {
			return "", fmt.Errorf("copy %s: %w", src, copyErr)
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := out.Sync(); err != nil {
		return "", err
	}
	if opts.postCopy != nil {
		if err := opts.postCopy(tmp); err != nil {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := out.Sync(); err != nil {
			return "", err
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return "", err
	}
	cleanupTmp = false
	_ = syncDir(dstDir)
	return method, nil
}

type copyRateLimiter struct {
	rate      int64
	start     time.Time
	bytesSent int64
}

func newCopyRateLimiter(bytesPerSec int64) *copyRateLimiter {
	if bytesPerSec <= 0 {
		return nil
	}
	return &copyRateLimiter{
		rate:  bytesPerSec,
		start: time.Now(),
	}
}

func (l *copyRateLimiter) chunkCap() int64 {
	if l == nil {
		return 0
	}
	return max(l.rate/4, 64<<10)
}

func (l *copyRateLimiter) wait(ctx context.Context, n int64) error {
	if l == nil || n <= 0 {
		return ctx.Err()
	}
	l.bytesSent += n
	targetDur := time.Duration(float64(l.bytesSent) / float64(l.rate) * float64(time.Second))
	delay := targetDur - time.Since(l.start)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

const copyChunk = 4 << 20

// zeroChunk is a read-only 1 MiB zero block in .bss used with SIMD bytes.Equal.
var zeroChunk [copyChunk]byte

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, copyChunk)
		return &b
	},
}

// copyRangeSkippingZerosCtx copies [off, end) from in to out with pread/pwrite,
// leaving all-zero chunks as holes in out, honoring ctx cancellation and rate
// limiting. out must already have its final size so skipped chunks read back
// as zeros.
func copyRangeSkippingZerosCtx(ctx context.Context, out, in *os.File, off, end int64, limiter *copyRateLimiter) error {
	bufPtr := copyBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer copyBufPool.Put(bufPtr)
	for off < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(int64(len(buf)), end-off)
		if capBytes := limiter.chunkCap(); capBytes > 0 {
			n = min(n, capBytes)
		}
		chunk := buf[:n]
		nRead, err := in.ReadAt(chunk, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		chunk = chunk[:nRead]
		if len(chunk) > 0 && !isZero(chunk) {
			if _, wErr := out.WriteAt(chunk, off); wErr != nil {
				return wErr
			}
			if waitErr := limiter.wait(ctx, int64(len(chunk))); waitErr != nil {
				return waitErr
			}
		}
		if nRead == 0 {
			break
		}
		off += int64(nRead)
	}
	return nil
}

func isZero(b []byte) bool {
	return bytes.Equal(b, zeroChunk[:len(b)])
}
