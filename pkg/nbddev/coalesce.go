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
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	pageAlign          = 4096
	smallBufSize       = 64 << 10
	medBufSize         = 1 << 20
	largeBufSize       = 4 << 20
	coalesceBypassMax  = 64 << 10
	coalesceIdleTick   = 25 * time.Millisecond
	coalesceIdleExpire = 30 * time.Millisecond
)

// blockIO abstracts low-level file operations so writeCoalescer can be tested
// portably on all platforms without needing a real Linux NBD device.
type blockIO interface {
	pread(dst []byte, off int64) error
	pwrite(src []byte, off int64) error
	fdatasync() error
	punchHole(off, length int64) error
	writeZeroes(off, length int64, fua, noHole bool) error
}

// allocAligned allocates a 4096-byte aligned slice for O_DIRECT I/O.
func allocAligned(size int) []byte {
	if size <= 0 {
		return nil
	}
	raw := make([]byte, size+pageAlign)
	addr := uintptr(unsafe.Pointer(&raw[0]))
	off := int((pageAlign - (addr % pageAlign)) % pageAlign)
	return raw[off : off+size : off+size]
}

// alignedBufPool reuses 4096-byte aligned buffers across NBD requests.
type alignedBufPool struct {
	small sync.Pool // 64 KiB
	med   sync.Pool // 1 MiB
	large sync.Pool // 4 MiB
}

func newAlignedBufPool() *alignedBufPool {
	return &alignedBufPool{
		small: sync.Pool{New: func() any { b := allocAligned(smallBufSize); return &b }},
		med:   sync.Pool{New: func() any { b := allocAligned(medBufSize); return &b }},
		large: sync.Pool{New: func() any { b := allocAligned(largeBufSize); return &b }},
	}
}

func (p *alignedBufPool) get(n int) (*[]byte, []byte) {
	switch {
	case n <= smallBufSize:
		bp := p.small.Get().(*[]byte)
		return bp, (*bp)[:n]
	case n <= medBufSize:
		bp := p.med.Get().(*[]byte)
		return bp, (*bp)[:n]
	case n <= largeBufSize:
		bp := p.large.Get().(*[]byte)
		return bp, (*bp)[:n]
	default:
		return nil, allocAligned(n)
	}
}

func (p *alignedBufPool) put(bp *[]byte) {
	if bp == nil {
		return
	}
	switch cap(*bp) {
	case smallBufSize:
		p.small.Put(bp)
	case medBufSize:
		p.med.Put(bp)
	case largeBufSize:
		p.large.Put(bp)
	}
}

type coalesceSlot struct {
	blkIdx    int64
	bp        *[]byte
	buf       []byte
	start     int64 // relative to blkIdx*stripeSize
	end       int64
	lastTouch time.Time
}

// writeCoalescer merges contiguous sub-stripe writes into full stripeSize
// (e.g. 4 MiB GPFS block) aligned O_DIRECT writes while allowing small random
// reads and writes to bypass with a lock-free atomic check.
//
// Consistency invariants:
//   - Any read, FUA write, full-stripe write, non-contiguous write, or trim
//     overlapping a dirty or in-flight stripe waits for and evicts that stripe
//     first (linearizable read-after-write coherence).
//   - flush() drains every dirty and in-flight stripe in parallel before
//     fdatasync(), preserving NBD_CMD_FLUSH / ext4 journal / FIFREEZE ordering.
//   - An idle timer flushes partial stripes after coalesceIdleExpire so dirty
//     data never lingers in memory.
type flushOp struct {
	done chan struct{}
	err  error
}

type writeCoalescer struct {
	io         blockIO
	stripeSize int64
	maxSlots   int
	pool       *alignedBufPool

	// activeCount == len(slots) + len(flushing). When 0, reads and small
	// random writes bypass mu completely.
	activeCount atomic.Int32
	// hasWriteErr tracks whether an asynchronous writeback failed since the
	// last flush(), so NBD_CMD_FLUSH never falsely reports durability after a
	// background or evicted stripe write fails.
	hasWriteErr atomic.Bool

	mu       sync.Mutex
	slots    map[int64]*coalesceSlot
	flushing map[int64]*flushOp
	writeErr error

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func newWriteCoalescer(io blockIO, stripeSize int64, maxSlots int, pool *alignedBufPool) *writeCoalescer {
	if maxSlots <= 0 {
		maxSlots = DefaultCoalesceMaxSlots
	}
	if pool == nil {
		pool = newAlignedBufPool()
	}
	c := &writeCoalescer{
		io:         io,
		stripeSize: stripeSize,
		maxSlots:   maxSlots,
		pool:       pool,
		slots:      make(map[int64]*coalesceSlot),
		flushing:   make(map[int64]*flushOp),
		stopCh:     make(chan struct{}),
	}
	c.wg.Add(1)
	go c.bgFlushLoop()
	return c
}

func (c *writeCoalescer) close() error {
	c.stopOnce.Do(func() { close(c.stopCh) })
	c.wg.Wait()
	return c.flushAll()
}

func (c *writeCoalescer) updateActiveLocked() {
	c.activeCount.Store(int32(len(c.slots) + len(c.flushing)))
}

type pendingFlush struct {
	sl *coalesceSlot
	op *flushOp
}

func (c *writeCoalescer) bgFlushLoop() {
	defer c.wg.Done()
	t := time.NewTicker(coalesceIdleTick)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case now := <-t.C:
			if c.activeCount.Load() == 0 {
				continue
			}
			var stale []pendingFlush
			c.mu.Lock()
			for blk, sl := range c.slots {
				if now.Sub(sl.lastTouch) >= coalesceIdleExpire {
					delete(c.slots, blk)
					op := &flushOp{done: make(chan struct{})}
					c.flushing[blk] = op
					stale = append(stale, pendingFlush{sl: sl, op: op})
				}
			}
			c.updateActiveLocked()
			c.mu.Unlock()
			for _, pf := range stale {
				_ = c.writeSlot(pf.sl, pf.op)
			}
		}
	}
}

func (c *writeCoalescer) writeSlot(sl *coalesceSlot, op *flushOp) error {
	base := sl.blkIdx * c.stripeSize
	err := c.io.pwrite(sl.buf[sl.start:sl.end], base+sl.start)
	c.pool.put(sl.bp)
	c.mu.Lock()
	if err != nil && c.writeErr == nil {
		c.writeErr = err
		c.hasWriteErr.Store(true)
	}
	op.err = err
	if cur, ok := c.flushing[sl.blkIdx]; ok && cur == op {
		delete(c.flushing, sl.blkIdx)
	}
	close(op.done)
	c.updateActiveLocked()
	c.mu.Unlock()
	return err
}

func (c *writeCoalescer) takeWriteErr() error {
	if !c.hasWriteErr.Load() {
		return nil
	}
	c.mu.Lock()
	err := c.writeErr
	c.writeErr = nil
	c.hasWriteErr.Store(false)
	c.mu.Unlock()
	return err
}

func (c *writeCoalescer) waitAndEvict(firstBlk, lastBlk int64) error {
	if c.activeCount.Load() == 0 {
		return nil
	}
	for {
		var toFlush []pendingFlush
		var waitOp *flushOp
		c.mu.Lock()
		for blk, op := range c.flushing {
			if blk >= firstBlk && blk <= lastBlk {
				waitOp = op
				break
			}
		}
		if waitOp == nil {
			for blk, sl := range c.slots {
				if blk >= firstBlk && blk <= lastBlk {
					delete(c.slots, blk)
					op := &flushOp{done: make(chan struct{})}
					c.flushing[blk] = op
					toFlush = append(toFlush, pendingFlush{sl: sl, op: op})
				}
			}
		}
		c.updateActiveLocked()
		c.mu.Unlock()

		var firstErr error
		for _, pf := range toFlush {
			if err := c.writeSlot(pf.sl, pf.op); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			return firstErr
		}
		if waitOp != nil {
			<-waitOp.done
			if waitOp.err != nil {
				return waitOp.err
			}
			continue
		}
		return nil
	}
}

func (c *writeCoalescer) read(dst []byte, off int64) error {
	if len(dst) == 0 {
		return nil
	}
	if c.activeCount.Load() > 0 {
		firstBlk := off / c.stripeSize
		lastBlk := (off + int64(len(dst)) - 1) / c.stripeSize
		if err := c.waitAndEvict(firstBlk, lastBlk); err != nil {
			return err
		}
	}
	return c.io.pread(dst, off)
}

func (c *writeCoalescer) write(data []byte, off int64, fua bool) error {
	length := int64(len(data))
	if length == 0 {
		return nil
	}
	firstBlk := off / c.stripeSize
	lastBlk := (off + length - 1) / c.stripeSize

	if fua || (off%c.stripeSize == 0 && length%c.stripeSize == 0) {
		if err := c.waitAndEvict(firstBlk, lastBlk); err != nil {
			return err
		}
		if err := c.io.pwrite(data, off); err != nil {
			return err
		}
		if fua {
			return c.io.fdatasync()
		}
		return nil
	}

	// Small random writes (<= 64 KiB) bypass coalescing unless they extend an
	// already-active sequential stripe, avoiding buffer/lock overhead on 4K
	// random write workloads.
	if length <= coalesceBypassMax {
		if c.activeCount.Load() == 0 {
			return c.io.pwrite(data, off)
		}
		c.mu.Lock()
		_, exists := c.slots[firstBlk]
		c.mu.Unlock()
		if !exists {
			if err := c.waitAndEvict(firstBlk, lastBlk); err != nil {
				return err
			}
			return c.io.pwrite(data, off)
		}
	}

	pos := int64(0)
	for pos < length {
		curOff := off + pos
		blk := curOff / c.stripeSize
		rel := curOff - blk*c.stripeSize
		chunk := min(length-pos, c.stripeSize-rel)
		chunkEnd := rel + chunk

		if err := c.writeStripeChunk(blk, rel, chunkEnd, data[pos:pos+chunk]); err != nil {
			return err
		}
		pos += chunk
	}
	return nil
}

func (c *writeCoalescer) writeStripeChunk(blk, rel, chunkEnd int64, src []byte) error {
	for {
		c.mu.Lock()
		if op, ok := c.flushing[blk]; ok {
			c.mu.Unlock()
			<-op.done
			if op.err != nil {
				return op.err
			}
			continue
		}
		if sl, ok := c.slots[blk]; ok {
			if rel <= sl.end && chunkEnd >= sl.start {
				copy(sl.buf[rel:chunkEnd], src)
				if rel < sl.start {
					sl.start = rel
				}
				if chunkEnd > sl.end {
					sl.end = chunkEnd
				}
				sl.lastTouch = time.Now()
				if sl.start == 0 && sl.end == c.stripeSize {
					delete(c.slots, blk)
					op := &flushOp{done: make(chan struct{})}
					c.flushing[blk] = op
					c.updateActiveLocked()
					c.mu.Unlock()
					return c.writeSlot(sl, op)
				}
				c.mu.Unlock()
				return nil
			}
			// Disjoint write in same stripe: flush existing partial stripe first.
			delete(c.slots, blk)
			op := &flushOp{done: make(chan struct{})}
			c.flushing[blk] = op
			c.updateActiveLocked()
			c.mu.Unlock()
			if err := c.writeSlot(sl, op); err != nil {
				return err
			}
			continue
		}

		if len(c.slots) >= c.maxSlots {
			var oldBlk int64 = -1
			var oldSl *coalesceSlot
			for k, v := range c.slots {
				if oldSl == nil || v.lastTouch.Before(oldSl.lastTouch) {
					oldBlk, oldSl = k, v
				}
			}
			if oldSl != nil {
				delete(c.slots, oldBlk)
				op := &flushOp{done: make(chan struct{})}
				c.flushing[oldBlk] = op
				c.updateActiveLocked()
				c.mu.Unlock()
				if err := c.writeSlot(oldSl, op); err != nil {
					return err
				}
				continue
			}
		}

		bp, buf := c.pool.get(int(c.stripeSize))
		copy(buf[rel:chunkEnd], src)
		sl := &coalesceSlot{
			blkIdx:    blk,
			bp:        bp,
			buf:       buf,
			start:     rel,
			end:       chunkEnd,
			lastTouch: time.Now(),
		}
		if sl.start == 0 && sl.end == c.stripeSize {
			op := &flushOp{done: make(chan struct{})}
			c.flushing[blk] = op
			c.updateActiveLocked()
			c.mu.Unlock()
			return c.writeSlot(sl, op)
		}
		c.slots[blk] = sl
		c.updateActiveLocked()
		c.mu.Unlock()
		return nil
	}
}

func (c *writeCoalescer) flushAll() error {
	if c.activeCount.Load() == 0 {
		return c.takeWriteErr()
	}
	var firstErr error
	for {
		var toFlush []pendingFlush
		var waitOp *flushOp
		c.mu.Lock()
		for blk, sl := range c.slots {
			delete(c.slots, blk)
			op := &flushOp{done: make(chan struct{})}
			c.flushing[blk] = op
			toFlush = append(toFlush, pendingFlush{sl: sl, op: op})
		}
		if len(toFlush) == 0 {
			for _, op := range c.flushing {
				waitOp = op
				break
			}
		}
		c.updateActiveLocked()
		c.mu.Unlock()

		if len(toFlush) > 0 {
			var wg sync.WaitGroup
			var batchErr atomic.Pointer[error]
			for _, pf := range toFlush {
				wg.Add(1)
				go func(p pendingFlush) {
					defer wg.Done()
					if err := c.writeSlot(p.sl, p.op); err != nil {
						batchErr.CompareAndSwap(nil, &err)
					}
				}(pf)
			}
			wg.Wait()
			if ep := batchErr.Load(); ep != nil && firstErr == nil {
				firstErr = *ep
			}
			continue
		}
		if waitOp != nil {
			<-waitOp.done
			if waitOp.err != nil && firstErr == nil {
				firstErr = waitOp.err
			}
			continue
		}
		latched := c.takeWriteErr()
		if firstErr != nil {
			return firstErr
		}
		return latched
	}
}

func (c *writeCoalescer) flush() error {
	if err := c.flushAll(); err != nil {
		return err
	}
	return c.io.fdatasync()
}

func (c *writeCoalescer) trim(off, length int64) error {
	if length <= 0 {
		return nil
	}
	firstBlk := off / c.stripeSize
	lastBlk := (off + length - 1) / c.stripeSize
	if err := c.waitAndEvict(firstBlk, lastBlk); err != nil {
		return err
	}
	return c.io.punchHole(off, length)
}

func (c *writeCoalescer) writeZeroes(off, length int64, fua, noHole bool) error {
	if length <= 0 {
		return nil
	}
	firstBlk := off / c.stripeSize
	lastBlk := (off + length - 1) / c.stripeSize
	if err := c.waitAndEvict(firstBlk, lastBlk); err != nil {
		return err
	}
	return c.io.writeZeroes(off, length, fua, noHole)
}
