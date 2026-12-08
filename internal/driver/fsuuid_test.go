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
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// writeSyntheticExt4 writes a 4 KiB-block ext4 image of 64 MiB with
// metadata_csum, metadata_csum_seed, sparse_super and an MMP block whose
// sequence is "active", plus a backup superblock in group 1.
func writeSyntheticExt4(t *testing.T, path string, mmpSeq uint32) (uuid [uuidLen]byte) {
	t.Helper()
	le := binary.LittleEndian
	const bs = 4096
	const blocks = 16384 // 64 MiB
	const bpg = 8192
	const mmpBlock = 1000
	sb := make([]byte, sbSize)
	le.PutUint32(sb[offBlocksCountLo:], blocks)
	le.PutUint32(sb[offLogBlockSize:], 2)
	le.PutUint32(sb[ext4OffBlocksPerGroup:], bpg)
	le.PutUint16(sb[offMagic:], sbMagic)
	le.PutUint32(sb[offIncompat:], incompatMMP|ext4IncompatCsumSeed)
	le.PutUint32(sb[ext4OffFeatureROCompat:], ext4ROCompatSparseSuper|ext4ROCompatMetadataCsum)
	for i := range uuidLen {
		uuid[i] = byte(i + 1)
	}
	copy(sb[ext4OffUUID:], uuid[:])
	le.PutUint64(sb[ext4OffMMPBlock:], mmpBlock)
	const seed = 0x12345678
	le.PutUint32(sb[ext4OffChecksumSeed:], seed)
	le.PutUint32(sb[ext4OffChecksum:], ext4SuperblockCsum(sb))

	mmp := make([]byte, ext4MMPSize)
	le.PutUint32(mmp, ext4MMPMagic)
	le.PutUint32(mmp[ext4MMPOffSeq:], mmpSeq)
	le.PutUint32(mmp[ext4MMPOffChecksum:], crc32cRaw(seed, mmp[:ext4MMPOffChecksum]))

	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Truncate(blocks * bs); err != nil {
		t.Fatal(err)
	}
	for _, w := range []struct {
		b   []byte
		off int64
	}{{sb, sbOffset}, {sb, bpg * bs}, {mmp, mmpBlock * bs}} {
		if _, err := f.WriteAt(w.b, w.off); err != nil {
			t.Fatal(err)
		}
	}
	return uuid
}

func TestRegenerateExt4UUIDInProcess(t *testing.T) {
	le := binary.LittleEndian
	img := filepath.Join(t.TempDir(), "disk.img")
	old := writeSyntheticExt4(t, img, 0x1234) // active MMP sequence
	handled, err := regenerateExt4UUID(img)
	if err != nil || !handled {
		t.Fatalf("regenerateExt4UUID = %v, %v", handled, err)
	}
	got, fs, err := readFSUUID(img)
	if err != nil || fs != FSTypeExt4 {
		t.Fatalf("readFSUUID = %v, %v", fs, err)
	}
	if got == old {
		t.Fatal("UUID unchanged")
	}
	raw, err := os.ReadFile(img)
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{sbOffset, 8192 * 4096} {
		sb := raw[off : off+sbSize]
		if le.Uint32(sb[ext4OffChecksum:]) != ext4SuperblockCsum(sb) {
			t.Errorf("superblock at %d: bad checksum", off)
		}
		if string(sb[ext4OffUUID:ext4OffUUID+uuidLen]) != string(got[:]) {
			t.Errorf("superblock at %d: UUID not updated", off)
		}
	}
	mmp := raw[1000*4096 : 1000*4096+ext4MMPSize]
	if le.Uint32(mmp[ext4MMPOffSeq:]) != ext4MMPSeqClean {
		t.Errorf("MMP sequence = %#x, want clean", le.Uint32(mmp[ext4MMPOffSeq:]))
	}
	if le.Uint32(mmp[ext4MMPOffChecksum:]) != crc32cRaw(0x12345678, mmp[:ext4MMPOffChecksum]) {
		t.Error("MMP checksum not updated")
	}
}

func TestRegenerateExt4UUIDFallsBack(t *testing.T) {
	le := binary.LittleEndian
	dir := t.TempDir()

	// No metadata_csum_seed: tune2fs must do it.
	legacy := filepath.Join(dir, "legacy.img")
	fakeSuperblock(t, legacy, 4<<20, false, false)
	if handled, err := regenerateExt4UUID(legacy); handled || err != nil {
		t.Fatalf("legacy image: handled=%v err=%v, want fallback", handled, err)
	}

	// A superblock whose checksum does not verify is never touched.
	bad := filepath.Join(dir, "bad.img")
	writeSyntheticExt4(t, bad, 0x1234)
	f, err := os.OpenFile(bad, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b [4]byte
	le.PutUint32(b[:], 0xdeadbeef)
	if _, err := f.WriteAt(b[:], sbOffset+ext4OffChecksum); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	before, _ := os.ReadFile(bad)
	if handled, err := regenerateExt4UUID(bad); handled || err != nil {
		t.Fatalf("bad checksum: handled=%v err=%v, want fallback", handled, err)
	}
	after, _ := os.ReadFile(bad)
	if string(before) != string(after) {
		t.Error("image modified despite failed checksum verification")
	}
}

func FuzzReadFSUUID(f *testing.F) {
	f.Add(make([]byte, 2048))
	f.Fuzz(func(t *testing.T, data []byte) {
		p := filepath.Join(t.TempDir(), "img")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _, _ = readFSUUID(p)
		_, _ = regenerateExt4UUID(p)
	})
}
