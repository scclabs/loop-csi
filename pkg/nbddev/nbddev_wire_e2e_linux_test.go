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
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

type nbdWireClient struct {
	fd int
	mu sync.Mutex
}

func (c *nbdWireClient) sendReq(flags, cmd uint16, handle, from uint64, length uint32, payload []byte) error {
	var hdr [28]byte
	binary.BigEndian.PutUint32(hdr[0:4], nbdRequestMagic)
	binary.BigEndian.PutUint16(hdr[4:6], flags)
	binary.BigEndian.PutUint16(hdr[6:8], cmd)
	binary.BigEndian.PutUint64(hdr[8:16], handle)
	binary.BigEndian.PutUint64(hdr[16:24], from)
	binary.BigEndian.PutUint32(hdr[24:28], length)
	if len(payload) > 0 {
		return writevFull(c.fd, hdr[:], payload)
	}
	return writeFull(c.fd, hdr[:])
}

func (c *nbdWireClient) recvReply(readLen uint32) (uint32, uint64, []byte, error) {
	var rep [16]byte
	if err := readFull(c.fd, rep[:]); err != nil {
		return 0, 0, nil, err
	}
	if magic := binary.BigEndian.Uint32(rep[0:4]); magic != nbdReplyMagic {
		return 0, 0, nil, errors.New("bad NBD reply magic")
	}
	errCode := binary.BigEndian.Uint32(rep[4:8])
	handle := binary.BigEndian.Uint64(rep[8:16])
	if errCode == 0 && readLen > 0 {
		data := make([]byte, readLen)
		if err := readFull(c.fd, data); err != nil {
			return 0, 0, nil, err
		}
		return errCode, handle, data, nil
	}
	return errCode, handle, nil, nil
}

func (c *nbdWireClient) roundTrip(flags, cmd uint16, handle, from uint64, length uint32, payload []byte) (uint32, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.sendReq(flags, cmd, handle, from, length, payload); err != nil {
		return 0, nil, err
	}
	var readLen uint32
	if cmd == nbdCmdRead {
		readLen = length
	}
	errCode, gotHandle, data, err := c.recvReply(readLen)
	if err != nil {
		return 0, nil, err
	}
	if gotHandle != handle {
		return 0, nil, errors.New("mismatched NBD reply handle")
	}
	return errCode, data, nil
}

func newWireBackingFile(t *testing.T, size int64) (string, *os.File) {
	t.Helper()
	baseDir := os.Getenv("LOOP_CSI_E2E_POOL")
	var dir string
	if baseDir != "" {
		var err error
		dir, err = os.MkdirTemp(baseDir, "nbd-wire-e2e-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
	} else {
		dir = t.TempDir()
	}
	img := filepath.Join(dir, "disk.img")
	f, err := os.OpenFile(img, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	bf := openNBDBacking(t, img)
	t.Cleanup(func() { _ = bf.Close() })
	return img, bf
}

func startWireSession(t *testing.T, bf *os.File, readOnly bool, mode CoalesceMode, stripe int64, conns int) (*session, []*nbdWireClient) {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(int(bf.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	dupFD, err := unix.FcntlInt(bf.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	pool := newAlignedBufPool()
	s := &session{
		backingPath: bf.Name(),
		backingDev:  st.Dev,
		backingIno:  st.Ino,
		backendID:   "wire-e2e",
		directIO:    hasODirect(dupFD),
		readOnly:    readOnly,
		blockSize:   DefaultBlockSize,
		conns:       conns,
		workers:     4,
		curFD:       newFDRef(dupFD),
		devFD:       -1,
		pool:        pool,
	}
	if !readOnly && mode != CoalesceOff && stripe > 0 {
		s.coalescer = newWriteCoalescerWithConfig(
			sessionBlockIO{s: s},
			stripe,
			4,
			pool,
			newCoalesceBudget(16<<20),
			mode == CoalesceSync,
		)
	}
	kernelFDs, userFDs, err := makeSocketPairs(conns)
	if err != nil {
		_ = s.detach(false)
		t.Fatal(err)
	}
	s.startServers(userFDs)
	clients := make([]*nbdWireClient, len(kernelFDs))
	for i, kfd := range kernelFDs {
		clients[i] = &nbdWireClient{fd: kfd}
	}
	t.Cleanup(func() {
		closeFDs(kernelFDs)
		_ = s.detach(false)
	})
	return s, clients
}

// TestLinuxNBDWireProtocolLifecycleE2E exercises the real Linux multi-connection
// NBD wire server (AF_UNIX socketpairs + O_DIRECT backing file) across
// CoalesceAuto, CoalesceSync, CoalesceOff, and ReadOnly modes, covering
// concurrent WRITE/READ/FUA/FLUSH/WRITE_ZEROES/TRIM(hole punch) and clean stop.
func TestLinuxNBDWireProtocolLifecycleE2E(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CoalesceMode
	}{
		{"auto", CoalesceAuto},
		{"sync", CoalesceSync},
		{"off", CoalesceOff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runWireModeLifecycle(t, tc.mode)
		})
	}
	t.Run("read_only_enforcement", verifyWireReadOnlyEnforcement)
}

func runWireModeLifecycle(t *testing.T, mode CoalesceMode) {
	t.Helper()
	const (
		imgSize = 8 << 20
		stripe  = 1 << 20
	)
	img, bf := newWireBackingFile(t, imgSize)
	s, clients := startWireSession(t, bf, false, mode, stripe, 4)

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cl := clients[idx]
			off := uint64(idx) * stripe
			payload := bytes.Repeat([]byte{byte(0x41 + idx)}, 256<<10)
			code, _, err := cl.roundTrip(0, nbdCmdWrite, uint64(100+idx), off, uint32(len(payload)), payload)
			if err != nil || code != 0 {
				t.Errorf("conn[%d] WRITE failed: code=%d err=%v", idx, code, err)
				return
			}
			if mode == CoalesceSync || mode == CoalesceOff {
				disk := make([]byte, len(payload))
				if _, rErr := bf.ReadAt(disk, int64(off)); rErr != nil || !bytes.Equal(disk, payload) {
					t.Errorf("conn[%d] mode=%s data not durable before FLUSH: err=%v", idx, mode, rErr)
				}
			}
			code, got, err := cl.roundTrip(0, nbdCmdRead, uint64(200+idx), off, uint32(len(payload)), nil)
			if err != nil || code != 0 || !bytes.Equal(got, payload) {
				t.Errorf("conn[%d] READ mismatch: code=%d err=%v", idx, code, err)
			}
		}(i)
	}
	wg.Wait()

	verifyWireFUAZeroesAndTrim(t, img, clients, stripe)

	if err := clients[0].sendReq(0, nbdCmdDisc, 399, 0, 0, nil); err != nil {
		t.Fatalf("send NBD_CMD_DISC: %v", err)
	}
	if err := s.detach(false); err != nil {
		t.Fatalf("detach: %v", err)
	}
}

func verifyWireFUAZeroesAndTrim(t *testing.T, img string, clients []*nbdWireClient, stripe uint64) {
	t.Helper()
	fuaData := bytes.Repeat([]byte{0x7E}, 64<<10)
	if code, _, err := clients[0].roundTrip(nbdCmdFlagFUA, nbdCmdWrite, 300, 4*stripe, uint32(len(fuaData)), fuaData); err != nil || code != 0 {
		t.Fatalf("FUA WRITE = (%d, %v)", code, err)
	}
	if code, _, err := clients[1].roundTrip(0, nbdCmdFlush, 301, 0, 0, nil); err != nil || code != 0 {
		t.Fatalf("FLUSH = (%d, %v)", code, err)
	}
	if code, _, err := clients[2].roundTrip(nbdCmdFlagNoHole, nbdCmdWriteZeroes, 302, 4*stripe, 32<<10, nil); err != nil || code != 0 {
		t.Fatalf("WRITE_ZEROES(NO_HOLE) = (%d, %v)", code, err)
	}
	if code, got, err := clients[2].roundTrip(0, nbdCmdRead, 303, 4*stripe, 64<<10, nil); err != nil || code != 0 {
		t.Fatalf("READ after WRITE_ZEROES = (%d, %v)", code, err)
	} else if !bytes.Equal(got[:32<<10], make([]byte, 32<<10)) || !bytes.Equal(got[32<<10:], fuaData[32<<10:]) {
		t.Fatal("WRITE_ZEROES partial range mismatch")
	}

	var stBefore unix.Stat_t
	if err := unix.Stat(img, &stBefore); err != nil {
		t.Fatal(err)
	}
	if code, _, err := clients[3].roundTrip(0, nbdCmdTrim, 304, 0, uint32(2*stripe), nil); err != nil || code != 0 {
		t.Fatalf("TRIM = (%d, %v)", code, err)
	}
	if code, got, err := clients[3].roundTrip(0, nbdCmdRead, 305, 0, 4096, nil); err != nil || code != 0 || !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatalf("READ after TRIM = code=%d err=%v (expected zeroes)", code, err)
	}
	var stAfter unix.Stat_t
	if err := unix.Stat(img, &stAfter); err != nil {
		t.Fatal(err)
	}
	if stAfter.Blocks >= stBefore.Blocks {
		t.Errorf("TRIM did not punch holes on %s: blocks before=%d after=%d", img, stBefore.Blocks, stAfter.Blocks)
	}
}

func verifyWireReadOnlyEnforcement(t *testing.T) {
	_, bf := newWireBackingFile(t, 1<<20)
	seed := bytes.Repeat([]byte{0x5A}, 4096)
	if _, err := bf.WriteAt(seed, 0); err != nil {
		t.Fatal(err)
	}
	_, clients := startWireSession(t, bf, true, CoalesceOff, 0, 2)

	if code, got, err := clients[0].roundTrip(0, nbdCmdRead, 1, 0, 4096, nil); err != nil || code != 0 || !bytes.Equal(got, seed) {
		t.Fatalf("RO READ = code=%d err=%v", code, err)
	}
	if code, _, err := clients[0].roundTrip(0, nbdCmdFlush, 2, 0, 0, nil); err != nil || code != 0 {
		t.Fatalf("RO FLUSH = code=%d err=%v", code, err)
	}
	for _, tc := range []struct {
		name string
		cmd  uint16
		data []byte
	}{
		{"WRITE", nbdCmdWrite, make([]byte, 4096)},
		{"TRIM", nbdCmdTrim, nil},
		{"WRITE_ZEROES", nbdCmdWriteZeroes, nil},
	} {
		if code, _, err := clients[0].roundTrip(0, tc.cmd, 3, 0, 4096, tc.data); err != nil || code == 0 {
			t.Fatalf("RO %s unexpectedly succeeded: code=%d err=%v", tc.name, code, err)
		}
	}
}

// TestLinuxNBDWireFaultsFenceAndGracefulDrainE2E verifies wire-level negative
// inputs, live session self-fencing, malformed-connection isolation, and
// graceful detach flushing of buffered coalesced stripes.
func TestLinuxNBDWireFaultsFenceAndGracefulDrainE2E(t *testing.T) {
	const stripe = 1 << 20
	img, bf := newWireBackingFile(t, 4*stripe)
	s, clients := startWireSession(t, bf, false, CoalesceAuto, stripe, 3)

	// 1. Invalid commands & out-of-range offsets return wire errors without killing connection.
	if code, _, err := clients[0].roundTrip(0, 99, 10, 0, 0, nil); err != nil || code == 0 {
		t.Fatalf("unknown cmd expected wire error, got code=%d err=%v", code, err)
	}
	if code, _, err := clients[0].roundTrip(0, nbdCmdRead, 11, ^uint64(0), 4096, nil); err != nil || code == 0 {
		t.Fatalf("overflow READ offset expected wire error, got code=%d err=%v", code, err)
	}
	if code, _, err := clients[0].roundTrip(0, nbdCmdWrite, 12, ^uint64(0), 4096, make([]byte, 4096)); err != nil || code == 0 {
		t.Fatalf("overflow WRITE offset expected wire error, got code=%d err=%v", code, err)
	}

	// 2. Malformed magic on conn[2] disconnects only conn[2]; conn[0] & conn[1] stay healthy.
	var badMagic [28]byte
	binary.BigEndian.PutUint32(badMagic[0:4], 0xdeadbeef)
	if err := writeFull(clients[2].fd, badMagic[:]); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0xC3}, 128<<10)
	if code, _, err := clients[0].roundTrip(0, nbdCmdWrite, 13, 0, uint32(len(payload)), payload); err != nil || code != 0 {
		t.Fatalf("healthy conn[0] affected by bad magic on conn[2]: code=%d err=%v", code, err)
	}

	// 3. Graceful detach flushes buffered coalesced writes to backing file without explicit FLUSH.
	if err := s.detach(false); err != nil {
		t.Fatalf("detach(false): %v", err)
	}
	onDisk, err := os.ReadFile(img)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(onDisk[:len(payload)], payload) {
		t.Fatal("graceful detach(false) failed to flush coalesced stripe to backing file")
	}

	// 4. Active self-fencing blocks mutating wire commands while reads still succeed.
	_, bf2 := newWireBackingFile(t, 2*stripe)
	seed := bytes.Repeat([]byte{0x33}, 4096)
	if _, err := bf2.WriteAt(seed, 0); err != nil {
		t.Fatal(err)
	}
	s2, clients2 := startWireSession(t, bf2, false, CoalesceAuto, stripe, 2)
	s2.fenced.Store(true)

	if code, got, err := clients2[0].roundTrip(0, nbdCmdRead, 20, 0, 4096, nil); err != nil || code != 0 || !bytes.Equal(got, seed) {
		t.Fatalf("fenced READ expected success, got code=%d err=%v", code, err)
	}
	for _, tc := range []struct {
		name string
		cmd  uint16
		len  uint32
		data []byte
	}{
		{"WRITE", nbdCmdWrite, 4096, make([]byte, 4096)},
		{"FLUSH", nbdCmdFlush, 0, nil},
		{"TRIM", nbdCmdTrim, 4096, nil},
		{"WRITE_ZEROES", nbdCmdWriteZeroes, 4096, nil},
	} {
		if code, _, err := clients2[0].roundTrip(0, tc.cmd, 21, 0, tc.len, tc.data); err != nil || code == 0 {
			t.Fatalf("fenced %s unexpectedly succeeded: code=%d err=%v", tc.name, code, err)
		}
	}
}
