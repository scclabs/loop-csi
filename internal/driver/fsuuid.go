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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ext4 on-disk fields used to rewrite the UUID (fs/ext4/ext4.h).
const (
	ext4OffFirstDataBlock  = 0x14
	ext4OffBlocksPerGroup  = 0x20
	ext4OffFeatureCompat   = 0x5C
	ext4OffFeatureROCompat = 0x64
	ext4OffUUID            = 0x68
	ext4OffMMPBlock        = 0x168
	ext4OffBackupBGs       = 0x24C
	ext4OffChecksumSeed    = 0x270
	ext4OffChecksum        = 0x3FC

	ext4CompatSparseSuper2   = 0x200
	ext4ROCompatSparseSuper  = 0x1
	ext4ROCompatMetadataCsum = 0x400
	ext4IncompatCsumSeed     = 0x2000

	ext4MMPMagic       = 0x004D4D50
	ext4MMPSeqClean    = 0xFF4D4D50
	ext4MMPSeqFsck     = 0xE24D4D50
	ext4MMPOffSeq      = 4
	ext4MMPOffChecksum = 1020
	ext4MMPSize        = 1024

	uuidLen = 16
)

// XFS superblock UUID (sb_uuid).
const xfsOffUUID = 0x20

// UUIDPendingName marks a volume whose XFS UUID could not be changed by the
// controller because the image carries an unreplayed log (a live clone or a
// snapshot of a frozen, mounted XFS). The node replays the log and changes
// the UUID on the first read-write publish.
const UUIDPendingName = "uuid.pending"

// errUUIDUnchanged reports that a UUID tool exited successfully without
// changing the UUID (xfs_admin on an image with a dirty log).
var errUUIDUnchanged = errors.New("filesystem UUID was not changed")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// crc32cRaw is the kernel's crc32c(seed, data): no pre- or post-inversion.
func crc32cRaw(seed uint32, data []byte) uint32 {
	return ^crc32.Update(^seed, castagnoli, data)
}

func ext4SuperblockCsum(sb []byte) uint32 {
	return crc32cRaw(^uint32(0), sb[:ext4OffChecksum])
}

// readFSUUID returns the filesystem UUID of an ext4 or XFS image or device.
func readFSUUID(path string) ([uuidLen]byte, FSType, error) {
	var out [uuidLen]byte
	f, err := openNoFollowRegularOrBlock(path, os.O_RDONLY)
	if err != nil {
		return out, "", err
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, sbOffset+sbSize)
	if _, err := f.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
		return out, "", err
	}
	if sb, err := parseXFSSuperblock(buf[:sbSize]); err == nil {
		copy(out[:], buf[xfsOffUUID:xfsOffUUID+uuidLen])
		return out, sb.FSType, nil
	}
	if _, err := parseSuperblock(buf[sbOffset:]); err != nil {
		return out, "", err
	}
	copy(out[:], buf[sbOffset+ext4OffUUID:sbOffset+ext4OffUUID+uuidLen])
	return out, FSTypeExt4, nil
}

// openNoFollowRegularOrBlock opens a regular file or validated loop/mapper
// block device without unsafe symlink traversal.
func openNoFollowRegularOrBlock(path string, flags int) (*os.File, error) {
	if f, err := openNoFollowRegular(path, flags); err == nil {
		return f, nil
	}
	resolved, err := resolveBlockOrLoopDevice(path)
	if err != nil {
		return nil, fmt.Errorf("%s is neither a regular file nor a block device: %w", path, err)
	}
	f, err := os.OpenFile(resolved, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%s: %w", resolved, ErrSymlink)
		}
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !isBlockDevice(st.Mode()) {
		_ = f.Close()
		return nil, fmt.Errorf("%s is neither a regular file nor a block device", resolved)
	}
	return f, nil
}

const maxExt4Groups = 1 << 20

// regenerateExt4UUID gives an unmounted ext4 image a new random UUID in
// process, without tune2fs. It only handles images with metadata_csum and
// metadata_csum_seed (every image this driver formats): there, metadata
// checksums are seeded by s_checksum_seed, so only the superblocks change.
// It also marks the MMP block clean, so neither the next mount nor any tool
// waits for an MMP update interval: the image is a private copy no node can
// have mounted. handled is false, with nothing written, for other images
// and whenever an existing checksum does not verify; the caller then falls
// back to tune2fs.
func regenerateExt4UUID(path string) (handled bool, err error) {
	f, err := openNoFollowRegular(path, os.O_RDWR)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return false, err
	}
	fileSize := st.Size()
	if fileSize < sbOffset+sbSize {
		return false, nil
	}
	le := binary.LittleEndian

	sb := make([]byte, sbSize)
	if _, err := f.ReadAt(sb, sbOffset); err != nil {
		return false, err
	}
	parsed, err := parseSuperblock(sb)
	if err != nil {
		return false, err
	}
	if parsed.BlocksCount == 0 || parsed.BlocksCount > uint64(fileSize)/parsed.BlockSize {
		return false, nil
	}
	roCompat := le.Uint32(sb[ext4OffFeatureROCompat:])
	incompat := le.Uint32(sb[offIncompat:])
	if roCompat&ext4ROCompatMetadataCsum == 0 || incompat&ext4IncompatCsumSeed == 0 {
		return false, nil
	}
	if le.Uint32(sb[ext4OffChecksum:]) != ext4SuperblockCsum(sb) {
		return false, nil
	}

	mmp, mmpOff, ok, err := prepareExt4MMPReset(f, sb, parsed, fileSize)
	if err != nil || !ok {
		return false, err
	}
	backupOffsets, ok := ext4BackupSuperblockOffsets(sb, parsed, fileSize)
	if !ok {
		return false, nil
	}

	var oldUUID, newUUID [uuidLen]byte
	copy(oldUUID[:], sb[ext4OffUUID:])
	for newUUID == oldUUID || newUUID == ([uuidLen]byte{}) {
		if _, err := rand.Read(newUUID[:]); err != nil {
			return false, err
		}
		newUUID[6] = (newUUID[6] & 0x0f) | 0x40 // version 4
		newUUID[8] = (newUUID[8] & 0x3f) | 0x80 // RFC 4122 variant
	}

	// Backup superblocks first, the primary last: an interrupted rewrite
	// leaves a primary that still verifies.
	for _, off := range backupOffsets {
		bsb := make([]byte, sbSize)
		if _, err := f.ReadAt(bsb, off); err != nil {
			continue
		}
		if le.Uint16(bsb[offMagic:]) != sbMagic || !bytes.Equal(bsb[ext4OffUUID:ext4OffUUID+uuidLen], oldUUID[:]) {
			continue
		}
		copy(bsb[ext4OffUUID:], newUUID[:])
		le.PutUint32(bsb[ext4OffChecksum:], ext4SuperblockCsum(bsb))
		if _, err := f.WriteAt(bsb, off); err != nil {
			return true, err
		}
	}
	if mmp != nil {
		if _, err := f.WriteAt(mmp, mmpOff); err != nil {
			return true, err
		}
	}
	copy(sb[ext4OffUUID:], newUUID[:])
	le.PutUint32(sb[ext4OffChecksum:], ext4SuperblockCsum(sb))
	if _, err := f.WriteAt(sb, sbOffset); err != nil {
		return true, err
	}
	return true, f.Sync()
}

func prepareExt4MMPReset(f *os.File, sb []byte, parsed Superblock, fileSize int64) ([]byte, int64, bool, error) {
	if !parsed.MMP {
		return nil, 0, true, nil
	}
	le := binary.LittleEndian
	blk := le.Uint64(sb[ext4OffMMPBlock:])
	if blk == 0 || blk >= parsed.BlocksCount {
		return nil, 0, false, nil
	}
	mmpOff := int64(blk * parsed.BlockSize)
	if mmpOff < 0 || mmpOff+ext4MMPSize > fileSize {
		return nil, 0, false, nil
	}
	mmp := make([]byte, ext4MMPSize)
	if _, err := f.ReadAt(mmp, mmpOff); err != nil {
		return nil, 0, false, err
	}
	seed := le.Uint32(sb[ext4OffChecksumSeed:])
	if le.Uint32(mmp) != ext4MMPMagic || le.Uint32(mmp[ext4MMPOffChecksum:]) != crc32cRaw(seed, mmp[:ext4MMPOffChecksum]) {
		return nil, 0, false, nil
	}
	if le.Uint32(mmp[ext4MMPOffSeq:]) == ext4MMPSeqFsck {
		return nil, 0, true, nil // being checked: leave it alone
	}
	le.PutUint32(mmp[ext4MMPOffSeq:], ext4MMPSeqClean)
	le.PutUint32(mmp[ext4MMPOffChecksum:], crc32cRaw(seed, mmp[:ext4MMPOffChecksum]))
	return mmp, mmpOff, true, nil
}

// ext4BackupSuperblockOffsets lists the byte offsets of the backup
// superblocks (groups 1, and powers of 3, 5 and 7 with sparse_super; the two
// s_backup_bgs with sparse_super2; every group otherwise). It returns ok=false
// when the group count or computed offsets exceed sane bounds or fileSize.
func ext4BackupSuperblockOffsets(sb []byte, parsed Superblock, fileSize int64) ([]int64, bool) {
	le := binary.LittleEndian
	first := uint64(le.Uint32(sb[ext4OffFirstDataBlock:]))
	bpg := uint64(le.Uint32(sb[ext4OffBlocksPerGroup:]))
	if bpg == 0 || parsed.BlocksCount <= first {
		return nil, true
	}
	groups := (parsed.BlocksCount - first + bpg - 1) / bpg
	var out []int64
	addGroup := func(g uint64) bool {
		blk := first + g*bpg
		if blk >= parsed.BlocksCount {
			return true
		}
		off := int64(blk * parsed.BlockSize)
		if off < 0 || off+sbSize > fileSize {
			return false
		}
		out = append(out, off)
		return true
	}
	switch {
	case le.Uint32(sb[ext4OffFeatureCompat:])&ext4CompatSparseSuper2 != 0:
		for i := range 2 {
			if g := uint64(le.Uint32(sb[ext4OffBackupBGs+4*i:])); g > 0 && g < groups {
				if !addGroup(g) {
					return nil, false
				}
			}
		}
	case le.Uint32(sb[ext4OffFeatureROCompat:])&ext4ROCompatSparseSuper != 0:
		if groups > 1 && !addGroup(1) {
			return nil, false
		}
		for _, base := range []uint64{3, 5, 7} {
			for g := base; g < groups; {
				if !addGroup(g) {
					return nil, false
				}
				if g > (groups-1)/base {
					break
				}
				g *= base
			}
		}
	default:
		if groups > maxExt4Groups {
			return nil, false
		}
		for g := uint64(1); g < groups; g++ {
			if !addGroup(g) {
				return nil, false
			}
		}
	}
	return out, true
}
