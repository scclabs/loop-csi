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
	"sync/atomic"
	"testing"
	"time"
)

func TestIOMemLimiterBackpressureAndWake(t *testing.T) {
	lim := newIOMemLimiter(8 << 20) // 8 MiB
	var closed atomic.Bool

	// Acquire 8 MiB cleanly.
	a1, ok := lim.acquire(4<<20, &closed)
	if !ok || a1 != 4<<20 {
		t.Fatalf("first acquire = (%d, %v), want (%d, true)", a1, ok, 4<<20)
	}
	a2, ok := lim.acquire(4<<20, &closed)
	if !ok || a2 != 4<<20 {
		t.Fatalf("second acquire = (%d, %v), want (%d, true)", a2, ok, 4<<20)
	}

	// Third 4 MiB acquire blocks until a1 is released.
	thirdDone := make(chan int64, 1)
	go func() {
		acct, acquired := lim.acquire(4<<20, &closed)
		if acquired {
			thirdDone <- acct
		}
	}()
	select {
	case <-thirdDone:
		t.Fatal("third acquire should have blocked at limit")
	case <-time.After(30 * time.Millisecond):
	}
	lim.release(a1)
	select {
	case got := <-thirdDone:
		if got != 4<<20 {
			t.Fatalf("third acquire = %d, want %d", got, 4<<20)
		}
		lim.release(got)
	case <-time.After(time.Second):
		t.Fatal("third acquire did not unblock after release")
	}

	// A single request larger than limit does not deadlock once space drains.
	bigDone := make(chan int64, 1)
	go func() {
		acct, acquired := lim.acquire(16<<20, &closed)
		if acquired {
			bigDone <- acct
		}
	}()
	lim.release(a2)
	select {
	case got := <-bigDone:
		if got != 8<<20 {
			t.Fatalf("oversized acquire = %d, want clamped limit %d", got, 8<<20)
		}
		lim.release(got)
	case <-time.After(time.Second):
		t.Fatal("oversized acquire deadlocked")
	}

	// Closing session wakes blocked waiters cleanly with ok=false.
	held, _ := lim.acquire(8<<20, &closed)
	waitDone := make(chan bool, 1)
	go func() {
		_, acquired := lim.acquire(4<<20, &closed)
		waitDone <- acquired
	}()
	time.Sleep(20 * time.Millisecond)
	closed.Store(true)
	lim.wakeAll()
	select {
	case acquired := <-waitDone:
		if acquired {
			t.Fatal("expected acquire to return false after closed+wakeAll")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked acquire did not wake on session close")
	}
	lim.release(held)

	// setLimit(0) disables capping immediately; positive limit re-enables it.
	closed.Store(false)
	lim.setLimit(0)
	if acct, ok := lim.acquire(64<<20, &closed); !ok || acct != 0 {
		t.Fatalf("unlimited acquire = (%d, %v), want (0, true)", acct, ok)
	}
	lim.setLimit(4 << 20)
	if acct, ok := lim.acquire(4<<20, &closed); !ok || acct != 4<<20 {
		t.Fatalf("re-enabled acquire = (%d, %v), want (%d, true)", acct, ok, 4<<20)
	} else {
		lim.release(acct)
	}
}

func TestAlignedBufPoolQuarterBucket(t *testing.T) {
	pool := newAlignedBufPool()
	if got := pool.allocSize(128 << 10); got != quarterBufSize {
		t.Fatalf("allocSize(128KiB) = %d, want %d", got, quarterBufSize)
	}
	bp, buf := pool.get(128 << 10)
	if bp == nil || cap(*bp) != quarterBufSize || len(buf) != 128<<10 {
		t.Fatalf("get(128KiB) = (cap=%d, len=%d), want (cap=%d, len=%d)",
			cap(*bp), len(buf), quarterBufSize, 128<<10)
	}
	pool.put(bp)
}
