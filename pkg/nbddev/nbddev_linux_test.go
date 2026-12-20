//go:build linux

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

package nbddev

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

func TestValidNBDRange(t *testing.T) {
	if !validNBDRange(0, 4096) {
		t.Fatal("expected valid range (0, 4096)")
	}
	if validNBDRange(math.MaxInt64+1, 4096) {
		t.Fatal("expected overflow start to be rejected")
	}
	if validNBDRange(math.MaxInt64-1024, 4096) {
		t.Fatal("expected overflow end to be rejected")
	}
}

func TestWriteZeroesFallbackZeroesFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "backing.img")
	initial := bytes.Repeat([]byte{0xFF}, 256<<10)
	if err := os.WriteFile(p, initial, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	pool := newAlignedBufPool()
	if err := writeZeroesFallback(int(f.Fd()), pool, nil, 64<<10, 128<<10); err != nil {
		t.Fatalf("writeZeroesFallback: %v", err)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:64<<10], bytes.Repeat([]byte{0xFF}, 64<<10)) {
		t.Fatal("prefix modified")
	}
	if !bytes.Equal(got[64<<10:192<<10], make([]byte, 128<<10)) {
		t.Fatal("zeroed region still non-zero")
	}
	if !bytes.Equal(got[192<<10:], bytes.Repeat([]byte{0xFF}, 64<<10)) {
		t.Fatal("suffix modified")
	}
}

// TestSessionDetachFlushesInFlightCoalescedWrites verifies C1: shutting down
// a session with disconnect=false (simulating rolling upgrade) drains active
// NBD socket workers BEFORE flushing and closing the write coalescer so no
// acknowledged write is ever dropped.
func TestSessionDetachFlushesInFlightCoalescedWrites(t *testing.T) {
	p := filepath.Join(t.TempDir(), "disk.img")
	const imgSize = 2 << 20
	if err := os.WriteFile(p, make([]byte, imgSize), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	dupFD, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}

	pool := newAlignedBufPool()
	kFDs, uFDs, err := makeSocketPairs(1)
	if err != nil {
		_ = unix.Close(dupFD)
		t.Fatal(err)
	}
	clientFD := kFDs[0]
	defer func() { _ = unix.Close(clientFD) }()

	s := &session{
		backingPath: p,
		blockSize:   DefaultBlockSize,
		conns:       1,
		workers:     2,
		curFD:       newFDRef(dupFD),
		devFD:       -1,
		pool:        pool,
	}
	s.coalescer = newWriteCoalescer(sessionBlockIO{s: s}, 1<<20, 4, pool)
	s.startServers(uFDs)

	// Send a partial-stripe write (128 KiB < 1 MiB stripe) so it sits buffered
	// inside the write coalescer when the server replies OK.
	payload := bytes.Repeat([]byte{0x5C}, 128<<10)
	var hdr [28]byte
	binary.BigEndian.PutUint32(hdr[0:4], nbdRequestMagic)
	binary.BigEndian.PutUint16(hdr[4:6], 0)
	binary.BigEndian.PutUint16(hdr[6:8], nbdCmdWrite)
	binary.BigEndian.PutUint64(hdr[8:16], 42)
	binary.BigEndian.PutUint64(hdr[16:24], 0)
	binary.BigEndian.PutUint32(hdr[24:28], uint32(len(payload)))
	if err := writevFull(clientFD, hdr[:], payload); err != nil {
		t.Fatalf("send write req: %v", err)
	}
	var rep [16]byte
	if err := readFull(clientFD, rep[:]); err != nil {
		t.Fatalf("read write reply: %v", err)
	}
	if errCode := binary.BigEndian.Uint32(rep[4:8]); errCode != 0 {
		t.Fatalf("unexpected write reply errno=%d", errCode)
	}

	// Immediately detach (pause) without sending NBD_CMD_FLUSH; detach must
	// stop sockets, wait for workers, and flush the coalescer before closing.
	if err := s.detach(false); err != nil {
		t.Fatalf("detach: %v", err)
	}

	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:len(payload)], payload) {
		t.Fatal("acknowledged buffered write was lost during detach")
	}
}

func TestNBDBackendMatchesSysfs(t *testing.T) {
	sysBlock := t.TempDir()
	nbd0 := filepath.Join(sysBlock, "nbd0")
	nbd1 := filepath.Join(sysBlock, "nbd1")
	nbd2 := filepath.Join(sysBlock, "nbd2")
	for _, d := range []string{nbd0, nbd1, nbd2} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(nbd0, "backend"), []byte("pool/vol-a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// nbd1 has an empty backend file (nbd->backend == NULL).
	if err := os.WriteFile(filepath.Join(nbd1, "backend"), []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// nbd2 has no backend file at all (ioctl / unrelated client).

	if !nbdBackendMatches(sysBlock, 0, "pool/vol-a") {
		t.Fatal("expected exact match on nbd0")
	}
	if nbdBackendMatches(sysBlock, 0, "pool/vol-b") {
		t.Fatal("unexpected match for wrong backend ID")
	}
	if nbdBackendMatches(sysBlock, 1, "pool/vol-a") {
		t.Fatal("empty sysfs backend must never match")
	}
	if nbdBackendMatches(sysBlock, 2, "pool/vol-a") {
		t.Fatal("missing sysfs backend must never match")
	}
	if nbdBackendMatches(sysBlock, 0, "") {
		t.Fatal("empty requested backendID must never match")
	}
}

func TestErrnoToNBDWireCodes(t *testing.T) {
	cases := []struct {
		err  error
		want uint32
	}{
		{nil, 0},
		{unix.EROFS, nbdErrPerm},
		{unix.EPERM, nbdErrPerm},
		{unix.ENOMEM, nbdErrNoMem},
		{unix.EINVAL, nbdErrInval},
		{unix.ENOSPC, nbdErrNoSpc},
		{unix.EOVERFLOW, nbdErrOverflow},
		{unix.EOPNOTSUPP, nbdErrNotSup},
		{unix.ESHUTDOWN, nbdErrShutdown},
		{unix.ESTALE, nbdErrIO},
	}
	for _, tc := range cases {
		if got := errnoToNBD(tc.err); got != tc.want {
			t.Errorf("errnoToNBD(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

func TestResolveCoalesceStripeOverflow(t *testing.T) {
	if got := resolveCoalesceStripe(-1, true, false, math.MaxInt64); got != MaxCoalesceStripeSize {
		t.Fatalf("resolveCoalesceStripe(MaxInt64) = %d, want %d", got, MaxCoalesceStripeSize)
	}
}

func TestSessionFenceBlocksWritesAndFlushes(t *testing.T) {
	p := filepath.Join(t.TempDir(), "disk.img")
	if err := os.WriteFile(p, make([]byte, 2<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	dupFD, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}

	pool := newAlignedBufPool()
	mgr := NewManager()
	s := &session{
		devPath:     "/dev/nbd99",
		backingPath: p,
		blockSize:   DefaultBlockSize,
		curFD:       newFDRef(dupFD),
		devFD:       -1,
		pool:        pool,
	}
	mgr.mu.Lock()
	mgr.sessions[s.devPath] = s
	mgr.mu.Unlock()
	defer s.closeFD()

	if err := mgr.Fence(s.devPath); err != nil {
		t.Fatalf("Fence: %v", err)
	}
	rawIO := sessionBlockIO{s: s}
	bp, data := pool.get(4096)
	for i := range data {
		data[i] = 0xAA
	}
	_, _, wErr := s.execReq(rawIO, nbdReq{cmd: nbdCmdWrite, from: 0, length: 4096, bp: bp, data: data})
	if wErr != unix.EROFS {
		t.Fatalf("write after Fence = %v, want EROFS", wErr)
	}
	_, _, fErr := s.execReq(rawIO, nbdReq{cmd: nbdCmdFlush})
	if fErr != unix.EROFS {
		t.Fatalf("flush after Fence = %v, want EROFS", fErr)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:4096], make([]byte, 4096)) {
		t.Fatal("fenced session wrote to backing image")
	}
}

func TestSessionReopenOnStale(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "disk.img")
	want := bytes.Repeat([]byte{0x42}, 4096)
	if err := os.WriteFile(p, want, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	dupFD, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}

	reopened := 0
	s := &session{
		backingPath: p,
		blockSize:   DefaultBlockSize,
		curFD:       newFDRef(dupFD),
		devFD:       -1,
		pool:        newAlignedBufPool(),
		reopenBacking: func() (*os.File, error) {
			reopened++
			return os.OpenFile(p, os.O_RDWR, 0)
		},
	}
	defer s.closeFD()

	oldRef := s.acquireFD()
	if !s.reopenOnStale(oldRef) {
		t.Fatal("reopenOnStale returned false")
	}
	oldRef.release()
	if reopened != 1 {
		t.Fatalf("reopened = %d, want 1", reopened)
	}
	buf := make([]byte, 4096)
	if err := (sessionBlockIO{s: s}).pread(buf, 0); err != nil {
		t.Fatalf("pread after reopen: %v", err)
	}
	if !bytes.Equal(buf, want) {
		t.Fatal("data mismatch after reopen")
	}
}

func TestWriteZeroesFallbackStopsWhenFenced(t *testing.T) {
	p := filepath.Join(t.TempDir(), "disk.img")
	if err := os.WriteFile(p, bytes.Repeat([]byte{0xCC}, 2<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	var fenced atomic.Bool
	fenced.Store(true)
	if err := writeZeroesFallback(int(f.Fd()), newAlignedBufPool(), &fenced, 0, 2<<20); !errors.Is(err, unix.EROFS) {
		t.Fatalf("writeZeroesFallback while fenced = %v, want EROFS", err)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if got[0] != 0xCC {
		t.Fatal("fenced writeZeroesFallback modified backing file")
	}
}

func TestManagerRejectsAttachAfterClose(t *testing.T) {
	p := filepath.Join(t.TempDir(), "disk.img")
	if err := os.WriteFile(p, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	mgr := NewManager()
	mgr.Close()
	if _, err := mgr.AttachFile(f, Options{}); !errors.Is(err, ErrNBDUnavailable) {
		t.Fatalf("AttachFile after Close = %v, want ErrNBDUnavailable", err)
	}
}
