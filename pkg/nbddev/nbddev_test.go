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
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestIsNBDDevicePath(t *testing.T) {
	valid := []struct {
		p   string
		idx int
	}{
		{"/dev/nbd0", 0},
		{"/dev/nbd1", 1},
		{"/dev/nbd25", 25},
		{"/dev/nbd128", 128},
	}
	for _, tc := range valid {
		if !IsNBDDevicePath(tc.p) {
			t.Errorf("IsNBDDevicePath(%q) = false, want true", tc.p)
		}
		if idx, ok := ParseNBDIndex(tc.p); !ok || idx != tc.idx {
			t.Errorf("ParseNBDIndex(%q) = (%d, %v), want (%d, true)", tc.p, idx, ok, tc.idx)
		}
	}
	invalid := []string{"", "/dev/nbd", "/dev/nbd00", "/dev/nbd01", "/dev/nbd4294967296", "/dev/nbd0p1", "/dev/nbd-1", "/dev/loop0", "/tmp/nbd0", "/dev/nbd0/foo"}
	for _, p := range invalid {
		if IsNBDDevicePath(p) {
			t.Errorf("IsNBDDevicePath(%q) = true, want false", p)
		}
	}
}

func TestAllocAligned(t *testing.T) {
	for _, sz := range []int{4096, 65536, 1 << 20, 4 << 20} {
		b := allocAligned(sz)
		if len(b) != sz {
			t.Fatalf("len=%d want %d", len(b), sz)
		}
		addr := uintptr(unsafe.Pointer(&b[0]))
		if addr%pageAlign != 0 {
			t.Fatalf("buffer for size %d not page-aligned: %#x", sz, addr)
		}
	}
}

type memBlockIO struct {
	mu             sync.RWMutex
	data           []byte
	writeCalls     atomic.Int64
	writeSizes     []int
	syncCalls      atomic.Int64
	trimCalls      atomic.Int64
	zeroCalls      atomic.Int64
	zeroFUACalls   atomic.Int64
	zeroNoHole     atomic.Int64
	writeSizeMu    sync.Mutex
	failNextPwrite atomic.Pointer[error]
	blockPwrite    chan struct{}
	pwriteStarted  chan struct{}
}

func newMemBlockIO(size int) *memBlockIO {
	return &memBlockIO{data: make([]byte, size)}
}

func (m *memBlockIO) pread(dst []byte, off int64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	copy(dst, m.data[off:off+int64(len(dst))])
	return nil
}

func (m *memBlockIO) pwrite(src []byte, off int64) error {
	if m.pwriteStarted != nil {
		select {
		case m.pwriteStarted <- struct{}{}:
		default:
		}
	}
	if m.blockPwrite != nil {
		<-m.blockPwrite
	}
	if ep := m.failNextPwrite.Swap(nil); ep != nil {
		return *ep
	}
	m.mu.Lock()
	copy(m.data[off:off+int64(len(src))], src)
	m.mu.Unlock()
	m.writeCalls.Add(1)
	m.writeSizeMu.Lock()
	m.writeSizes = append(m.writeSizes, len(src))
	m.writeSizeMu.Unlock()
	return nil
}

func (m *memBlockIO) fdatasync() error {
	m.syncCalls.Add(1)
	return nil
}

func (m *memBlockIO) punchHole(off, length int64, fua bool) error {
	m.mu.Lock()
	clear(m.data[off : off+length])
	m.mu.Unlock()
	m.trimCalls.Add(1)
	if fua {
		m.syncCalls.Add(1)
	}
	return nil
}

func (m *memBlockIO) writeZeroes(off, length int64, fua, noHole bool) error {
	m.mu.Lock()
	clear(m.data[off : off+length])
	m.mu.Unlock()
	m.zeroCalls.Add(1)
	if noHole {
		m.zeroNoHole.Add(1)
	}
	if fua {
		m.zeroFUACalls.Add(1)
		m.syncCalls.Add(1)
	}
	return nil
}

func TestWriteCoalescerMergesFullStripe(t *testing.T) {
	const stripe = 1 << 20 // 1 MiB stripe for fast test
	mem := newMemBlockIO(4 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	// Write 4 x 256 KiB contiguous chunks covering one full 1 MiB stripe.
	chunk := make([]byte, 256<<10)
	for i := range 4 {
		for j := range chunk {
			chunk[j] = byte(i + 1)
		}
		if err := c.write(chunk, int64(i)*int64(len(chunk)), false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	// All 4 chunks should have coalesced into a SINGLE 1 MiB pwrite!
	if got := mem.writeCalls.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced pwrite, got %d (sizes=%v)", got, mem.writeSizes)
	}
	if mem.writeSizes[0] != stripe {
		t.Fatalf("expected single write of %d bytes, got %d", stripe, mem.writeSizes[0])
	}

	// Verify data integrity via read.
	got := make([]byte, stripe)
	if err := c.read(got, 0); err != nil {
		t.Fatalf("read: %v", err)
	}
	for i := range 4 {
		seg := got[i*len(chunk) : (i+1)*len(chunk)]
		if seg[0] != byte(i+1) || seg[len(seg)-1] != byte(i+1) {
			t.Fatalf("corrupted data in segment %d", i)
		}
	}
}

func TestWriteCoalescerReadAfterWriteFlushAndTrim(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	// Partial write (256 KiB) stays buffered until read/flush/trim/idle.
	payload := bytes.Repeat([]byte{0xAB}, 256<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatal(err)
	}
	if mem.writeCalls.Load() != 0 {
		t.Fatalf("expected partial write buffered, got %d pwrites", mem.writeCalls.Load())
	}

	// Read overlapping dirty stripe must flush and return written bytes.
	out := make([]byte, 4096)
	if err := c.read(out, 4096); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, bytes.Repeat([]byte{0xAB}, 4096)) {
		t.Fatal("read-after-write coherence violated")
	}

	// Partial write followed by trim must evict then zero the trimmed range.
	if err := c.write(payload, stripe, false); err != nil {
		t.Fatal(err)
	}
	if err := c.trim(stripe, 256<<10, false); err != nil {
		t.Fatal(err)
	}
	if err := c.read(out, stripe); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, make([]byte, 4096)) {
		t.Fatal("trim did not zero buffered range")
	}

	// FUA write must bypass buffer and call fdatasync immediately.
	fuaData := bytes.Repeat([]byte{0xCD}, 128<<10)
	syncBefore := mem.syncCalls.Load()
	if err := c.write(fuaData, 0, true); err != nil {
		t.Fatal(err)
	}
	if mem.syncCalls.Load() != syncBefore+1 {
		t.Fatal("FUA write did not call fdatasync")
	}

	// Idle flush drains partial stripes automatically.
	if err := c.write(payload, 0, false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for c.activeCount.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if c.activeCount.Load() != 0 {
		t.Fatal("idle timer did not flush partial stripe")
	}
}

func TestWriteCoalescerSmallRandomBypass(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(4 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	buf := bytes.Repeat([]byte{0x5A}, 4096)
	for i := range 10 {
		off := int64(i) * 128 * 1024
		if err := c.write(buf, off, false); err != nil {
			t.Fatal(err)
		}
	}
	// Small random writes bypass coalescer completely (activeCount == 0).
	if c.activeCount.Load() != 0 {
		t.Fatalf("expected activeCount=0 for small random writes, got %d", c.activeCount.Load())
	}
	if mem.writeCalls.Load() != 10 {
		t.Fatalf("expected 10 direct pwrites, got %d", mem.writeCalls.Load())
	}
}

func TestWriteCoalescerConcurrentStress(t *testing.T) {
	const stripe = 256 << 10
	const total = 4 * stripe
	mem := newMemBlockIO(total)
	c := newWriteCoalescer(mem, stripe, 2, newAlignedBufPool())
	defer func() { _ = c.close() }()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			buf := make([]byte, 128<<10)
			for range 100 {
				off := int64(rng.Intn(total/4096-32)) * 4096
				sz := (rng.Intn(32) + 1) * 4096
				switch rng.Intn(5) {
				case 0, 1:
					if err := c.write(buf[:sz], off, false); err != nil {
						t.Errorf("write: %v", err)
					}
				case 2:
					if err := c.read(buf[:sz], off); err != nil {
						t.Errorf("read: %v", err)
					}
				case 3:
					if err := c.flush(); err != nil {
						t.Errorf("flush: %v", err)
					}
				case 4:
					if err := c.trim(off, int64(sz), false); err != nil {
						t.Errorf("trim: %v", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()
	if err := c.flush(); err != nil {
		t.Fatal(err)
	}
	if c.activeCount.Load() != 0 {
		t.Fatalf("expected activeCount=0 after flush, got %d", c.activeCount.Load())
	}
}

func TestWriteCoalescerLatchesAsyncWritebackError(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	injected := errors.New("simulated ENOSPC")
	mem.failNextPwrite.Store(&injected)

	// Buffer a partial write; write() succeeds immediately, then bgFlushLoop
	// fails when flushing it after coalesceIdleExpire.
	payload := bytes.Repeat([]byte{0xEE}, 128<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for c.activeCount.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if c.activeCount.Load() != 0 {
		t.Fatal("expected idle flush to attempt writeback")
	}

	// flush() MUST report the latched background writeback error instead of
	// falsely succeeding via fdatasync().
	err := c.flush()
	if !errors.Is(err, injected) {
		t.Fatalf("flush() error = %v, want %v", err, injected)
	}
	// Once reported, a subsequent flush with no new failures succeeds.
	if err := c.flush(); err != nil {
		t.Fatalf("second flush() = %v, want nil", err)
	}
}

func TestWriteCoalescerWriteZeroesEvictsAndHonorsFUA(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	payload := bytes.Repeat([]byte{0xAA}, 256<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := c.writeZeroes(0, 128<<10, true, true); err != nil {
		t.Fatalf("writeZeroes: %v", err)
	}
	if mem.zeroCalls.Load() != 1 || mem.zeroFUACalls.Load() != 1 || mem.zeroNoHole.Load() != 1 {
		t.Fatalf("zeroCalls=%d zeroFUACalls=%d zeroNoHole=%d want 1,1,1", mem.zeroCalls.Load(), mem.zeroFUACalls.Load(), mem.zeroNoHole.Load())
	}
	got := make([]byte, 256<<10)
	if err := c.read(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:128<<10], make([]byte, 128<<10)) {
		t.Fatal("zeroed range not zero")
	}
	if !bytes.Equal(got[128<<10:], bytes.Repeat([]byte{0xAA}, 128<<10)) {
		t.Fatal("unzeroed tail corrupted")
	}
}

func TestWriteCoalescerPropagatesInFlightFlushErrorToWaiters(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	mem.blockPwrite = make(chan struct{})
	mem.pwriteStarted = make(chan struct{}, 1)
	injected := errors.New("simulated EIO during in-flight flush")
	mem.failNextPwrite.Store(&injected)

	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	// Buffer a partial stripe; bgFlushLoop starts flushing after coalesceIdleExpire
	// and blocks inside pwrite.
	payload := bytes.Repeat([]byte{0xAB}, 128<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-mem.pwriteStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for background flush to start")
	}

	// Start a read on the flushing stripe so it waits on flushOp.done.
	readErrCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096)
		readErrCh <- c.read(buf, 0)
	}()
	time.Sleep(20 * time.Millisecond)

	// Unblock pwrite so it fails with injected error.
	close(mem.blockPwrite)

	select {
	case err := <-readErrCh:
		if !errors.Is(err, injected) {
			t.Fatalf("read() error = %v, want %v (must not return stale pre-write data)", err, injected)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not unblock after in-flight flush failed")
	}
}

func TestWriteCoalescerFlushAllDrainsPreExistingFlushingOnError(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(4 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	// Put stripe 0 into c.flushing manually to simulate an in-flight bgFlushLoop write.
	preOp := &flushOp{done: make(chan struct{})}
	c.mu.Lock()
	c.flushing[0] = preOp
	c.updateActiveLocked()
	c.mu.Unlock()

	// Buffer stripe 1 and inject a failure for its pwrite.
	injected := errors.New("stripe 1 EIO")
	mem.failNextPwrite.Store(&injected)
	if err := c.write(bytes.Repeat([]byte{0x77}, 128<<10), stripe, false); err != nil {
		t.Fatalf("write: %v", err)
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- c.flushAll()
	}()

	// flushAll must NOT return early while preOp (stripe 0) is still flushing.
	select {
	case err := <-doneCh:
		t.Fatalf("flushAll returned early (%v) while stripe 0 was still flushing", err)
	case <-time.After(40 * time.Millisecond):
	}

	c.mu.Lock()
	delete(c.flushing, 0)
	close(preOp.done)
	c.updateActiveLocked()
	c.mu.Unlock()

	select {
	case err := <-doneCh:
		if !errors.Is(err, injected) {
			t.Fatalf("flushAll error = %v, want %v", err, injected)
		}
	case <-time.After(time.Second):
		t.Fatal("flushAll did not return after stripe 0 completed")
	}
}

func TestWriteCoalescerSyncModeZeroUnpersistedAck(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescerWithConfig(mem, stripe, 4, newAlignedBufPool(), nil, true)
	defer func() { _ = c.close() }()

	// A partial write in sync mode MUST NOT return until pwrite completes.
	payload := bytes.Repeat([]byte{0x33}, 256<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatalf("sync write: %v", err)
	}
	if mem.writeCalls.Load() != 1 {
		t.Fatalf("sync write returned before pwrite completed (writeCalls=%d)", mem.writeCalls.Load())
	}

	// Four concurrent 256 KiB writes covering stripe 1 should coalesce while
	// holding every caller until pwrite succeeds.
	var wg sync.WaitGroup
	errs := make([]error, 4)
	start := make(chan struct{})
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			buf := bytes.Repeat([]byte{byte(idx + 10)}, 256<<10)
			errs[idx] = c.write(buf, stripe+int64(idx)*(256<<10), false)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent sync write %d failed: %v", i, err)
		}
	}
	got := make([]byte, stripe)
	if err := c.read(got, stripe); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if got[i*(256<<10)] != byte(i+10) {
			t.Fatalf("segment %d corrupted", i)
		}
	}
}

func TestWriteCoalescerTransientRetryPreservesData(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	transient := error(syscall.EAGAIN)
	mem.failNextPwrite.Store(&transient)

	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	payload := bytes.Repeat([]byte{0x7E}, 256<<10)
	if err := c.write(payload, 0, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := c.flush(); err != nil {
		t.Fatalf("flush after transient EAGAIN should succeed on retry, got %v", err)
	}
	out := make([]byte, 256<<10)
	if err := c.read(out, 0); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(out, payload) {
		t.Fatal("data lost after transient EAGAIN retry")
	}
}

func TestWriteCoalescerFailedWriteBlocksStaleRead(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	injected := errors.New("simulated EIO")
	mem.failNextPwrite.Store(&injected)
	if err := c.write(bytes.Repeat([]byte{0x99}, 128<<10), 0, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for c.activeCount.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	buf := make([]byte, 4096)
	if err := c.read(buf, 0); !errors.Is(err, injected) {
		t.Fatalf("read after failed writeback = %v, want %v", err, injected)
	}
	// Reading a different unaffected stripe still succeeds.
	if err := c.read(buf, stripe); err != nil {
		t.Fatalf("read on unaffected stripe = %v, want nil", err)
	}
	// Flush consumes the latched error.
	if err := c.flush(); !errors.Is(err, injected) {
		t.Fatalf("flush = %v, want %v", err, injected)
	}
}

func TestWriteCoalescerGlobalBudgetCapsMemory(t *testing.T) {
	const stripe = 1 << 20
	budget := newCoalesceBudget(stripe) // Allow only 1 stripe across ALL volumes
	mem1 := newMemBlockIO(2 * stripe)
	mem2 := newMemBlockIO(2 * stripe)
	c1 := newWriteCoalescerWithConfig(mem1, stripe, 4, newAlignedBufPool(), budget, false)
	c2 := newWriteCoalescerWithConfig(mem2, stripe, 4, newAlignedBufPool(), budget, false)
	defer func() {
		_ = c1.close()
		_ = c2.close()
	}()

	p1 := bytes.Repeat([]byte{0x11}, 128<<10)
	p2 := bytes.Repeat([]byte{0x22}, 128<<10)
	if err := c1.write(p1, 0, false); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != stripe {
		t.Fatalf("budget used = %d, want %d", budget.used.Load(), stripe)
	}
	// Second volume exceeds node-wide budget; must write through directly without OOMing.
	if err := c2.write(p2, 0, false); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() > stripe {
		t.Fatalf("budget exceeded limit: used=%d limit=%d", budget.used.Load(), stripe)
	}
	if mem2.writeCalls.Load() != 1 {
		t.Fatalf("expected direct write-through on budget exhaustion, got %d pwrites", mem2.writeCalls.Load())
	}
	if err := c1.flush(); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != 0 {
		t.Fatalf("budget leaked after flush: used=%d", budget.used.Load())
	}
	// Raising the budget dynamically lets both coalescers buffer simultaneously.
	budget.setLimit(2 * stripe)
	if err := c1.write(p1, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := c2.write(p2, 0, false); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != 2*stripe {
		t.Fatalf("budget used after raising limit = %d, want %d", budget.used.Load(), 2*stripe)
	}
}

// TestWriteCoalescerFlushDoesNotLivelockUnderContinuousWrites verifies C-1:
// flushAll() snapshots currently buffered/flushing stripes and completes
// promptly even while concurrent writers continuously add new stripes.
func TestWriteCoalescerFlushDoesNotLivelockUnderContinuousWrites(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(8 * stripe)
	c := newWriteCoalescer(mem, stripe, 8, newAlignedBufPool())
	defer func() { _ = c.close() }()

	stop := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Go(func() {
		buf := bytes.Repeat([]byte{0x5A}, 128<<10)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			blk := int64(i % 8)
			_ = c.write(buf, blk*stripe, false)
		}
	})

	time.Sleep(15 * time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- c.flush() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("flush under continuous writes failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(stop)
		writerWG.Wait()
		t.Fatal("flush() livelocked under continuous concurrent writes")
	}
	close(stop)
	writerWG.Wait()
}

// TestWriteCoalescerSyncModeFailureDoesNotPoisonReadsOrFlush verifies H-2:
// when a CoalesceSync write fails, callers already received the error
// synchronously, so subsequent reads and flushes are not falsely poisoned.
func TestWriteCoalescerSyncModeFailureDoesNotPoisonReadsOrFlush(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	// Seed stripe 0 with committed data at offset 0.
	seed := bytes.Repeat([]byte{0x44}, 4096)
	if err := mem.pwrite(seed, 0); err != nil {
		t.Fatal(err)
	}

	c := newWriteCoalescerWithConfig(mem, stripe, 4, newAlignedBufPool(), nil, true)
	defer func() { _ = c.close() }()

	enospc := error(syscall.ENOSPC)
	mem.failNextPwrite.Store(&enospc)
	if err := c.write(bytes.Repeat([]byte{0x55}, 128<<10), 64<<10, false); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("sync write = %v, want ENOSPC", err)
	}

	// Reading committed bytes in the same stripe must still succeed.
	got := make([]byte, 4096)
	if err := c.read(got, 0); err != nil {
		t.Fatalf("read after failed sync write = %v, want nil", err)
	}
	if !bytes.Equal(got, seed) {
		t.Fatal("seed data mismatch")
	}
	// Subsequent flush must not fail with a stale latched error.
	if err := c.flush(); err != nil {
		t.Fatalf("flush after failed sync write = %v, want nil", err)
	}
}

// TestCoalesceBudgetUnlimitedToLimitedAccounting verifies L-1: transitioning
// from unlimited (0) to finite limit still accounts for already-buffered slots.
func TestCoalesceBudgetUnlimitedToLimitedAccounting(t *testing.T) {
	const stripe = 1 << 20
	budget := newCoalesceBudget(0) // unlimited initially
	mem1 := newMemBlockIO(2 * stripe)
	mem2 := newMemBlockIO(2 * stripe)
	c1 := newWriteCoalescerWithConfig(mem1, stripe, 4, newAlignedBufPool(), budget, false)
	c2 := newWriteCoalescerWithConfig(mem2, stripe, 4, newAlignedBufPool(), budget, false)
	defer func() {
		_ = c1.close()
		_ = c2.close()
	}()

	p := bytes.Repeat([]byte{0x12}, 128<<10)
	if err := c1.write(p, 0, false); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != stripe {
		t.Fatalf("budget used under unlimited = %d, want %d", budget.used.Load(), stripe)
	}
	budget.setLimit(stripe)
	// c2 should hit the budget cap immediately because c1 already occupies 1 stripe.
	if err := c2.write(p, 0, false); err != nil {
		t.Fatal(err)
	}
	if mem2.writeCalls.Load() != 1 {
		t.Fatalf("expected c2 to write through when budget saturated by c1, got %d pwrites", mem2.writeCalls.Load())
	}
	if err := c1.flush(); err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != 0 {
		t.Fatalf("budget used after flush = %d, want 0", budget.used.Load())
	}
}

// TestWriteCoalescerTrimFUA verifies L-2: trim with FUA triggers fdatasync.
func TestWriteCoalescerTrimFUA(t *testing.T) {
	const stripe = 1 << 20
	mem := newMemBlockIO(2 * stripe)
	c := newWriteCoalescer(mem, stripe, 4, newAlignedBufPool())
	defer func() { _ = c.close() }()

	before := mem.syncCalls.Load()
	if err := c.trim(0, 64<<10, true); err != nil {
		t.Fatal(err)
	}
	if mem.syncCalls.Load() != before+1 {
		t.Fatalf("trim with FUA syncCalls = %d, want %d", mem.syncCalls.Load(), before+1)
	}
}
