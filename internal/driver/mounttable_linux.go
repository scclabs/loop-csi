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
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// mountTableMaxAge bounds how long a cached mount table may be reused without
// a mountinfo poll(2) event. Kernel-initiated ext4 errors=remount-ro does not
// bump mnt_namespace->event (so poll(2) never reports POLLPRI|POLLERR); a
// short TTL ensures remount-ro is still surfaced promptly.
const mountTableMaxAge = 5 * time.Second

// mountTableCache keeps /proc/self/mountinfo open and re-reads it only when
// the kernel reports a change of the mount namespace: poll(2) on the file
// returns POLLPRI|POLLERR after any mount, unmount or remount. Lookups in
// between are a zero-timeout poll plus a map lookup, so volume stats and
// metrics no longer parse the whole table for every volume.
//
// The descriptor is a raw fd, not an *os.File: the Go runtime would register
// an *os.File with its epoll instance, and epoll's own readiness checks
// consume the namespace event before this poll could see it.
type mountTableCache struct {
	mu         sync.Mutex
	fd         int
	open       bool
	dirty      bool
	lastReload time.Time
	pollFD     [1]unix.PollFd
	buf        []byte
	table      atomic.Pointer[map[string]MountState]
}

var procMountTable mountTableCache

// lookup returns the state of the topmost mount at path (already resolved).
func (c *mountTableCache) lookup(path string) (MountState, error) {
	if err := c.refresh(); err != nil {
		return MountState{}, err
	}
	return (*c.table.Load())[path], nil
}

func (c *mountTableCache) refresh() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.open {
		fd, err := unix.Open("/proc/self/mountinfo", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		c.fd, c.open, c.dirty = fd, true, true
		// The first poll reports the event state the open recorded; consume
		// it before the initial read so it does not force a second one.
		_, _ = c.poll()
		return c.reload()
	}
	changed, err := c.poll()
	if err != nil {
		return err
	}
	if changed {
		c.dirty = true
	}
	if !c.dirty && c.table.Load() != nil && time.Since(c.lastReload) < mountTableMaxAge {
		return nil
	}
	return c.reload()
}

// poll reports (and acknowledges) a mount namespace change since the last
// call without heap allocations. Callers hold c.mu.
func (c *mountTableCache) poll() (bool, error) {
	c.pollFD[0] = unix.PollFd{Fd: int32(c.fd), Events: unix.POLLPRI | unix.POLLERR}
	for {
		n, err := unix.Poll(c.pollFD[:], 0)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, err
		}
		return n > 0 && c.pollFD[0].Revents&(unix.POLLPRI|unix.POLLERR) != 0, nil
	}
}

// reload reads the whole table from the start. A change after the poll
// that preceded it is either in the data read or reported by the next poll.
func (c *mountTableCache) reload() error {
	if c.buf == nil {
		c.buf = make([]byte, 64<<10)
	}
	data := c.buf[:0]
	off := int64(0)
	for {
		if len(data) == cap(data) {
			data = append(data, 0)[:len(data)]
		}
		n, err := unix.Pread(c.fd, data[len(data):cap(data)], off)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			break
		}
		data = data[:len(data)+n]
		off += int64(n)
	}
	if cap(data) <= 4<<20 {
		c.buf = data[:0]
	}
	table := parseMountTable(data)
	c.table.Store(&table)
	c.dirty = false
	c.lastReload = time.Now()
	return nil
}
