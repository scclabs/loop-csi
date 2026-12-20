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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// Node-level lease and control inbox (v1 layout):
//
//	<pool>/.nodes/<node>.lease          one heartbeat per node and pool
//	<pool>/.nodes/<node>/inbox/<vol>.freeze   live-snapshot freeze request
//	<pool>/.nodes/<node>/inbox/<vol>.attrs    "attrs.json changed" notice
//
// A read-write publish still writes the per-volume disk.img.lease once (it is
// the volume's static claim: holder node, boot ID, acquisition time), but the
// node no longer rewrites it every interval. Instead it renews a single node
// lease per pool, and a claim counts as live while either its own heartbeat
// or its holder's node lease (with the same boot ID) is fresh. With V volumes
// per node this turns V lease writes per interval into one.

const (
	nodeLeaseSuffix  = ".lease"
	inboxDirName     = "inbox"
	inboxFreezeExt   = ".freeze"
	inboxAttrsExt    = ".attrs"
	maxNodeNameBytes = 253
)

// NodeLease is the per-node, per-pool heartbeat.
type NodeLease struct {
	Node          string    `json:"node"`
	BootID        string    `json:"bootID,omitempty"`
	Started       time.Time `json:"started"`
	Heartbeat     time.Time `json:"heartbeat"`
	ActiveVolumes int       `json:"activeVolumes"`
}

// validNodeName accepts Kubernetes node names (DNS-1123 subdomains), which
// are safe as a single path component.
func validNodeName(node string) bool {
	if node == "" || len(node) > maxNodeNameBytes || node[0] == '.' || node[0] == '-' || strings.Contains(node, "..") {
		return false
	}
	for i := range len(node) {
		c := node[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func nodesDir(poolRoot string) string { return filepath.Join(poolRoot, NodesDir) }

func nodeLeasePath(poolRoot, node string) string {
	return filepath.Join(nodesDir(poolRoot), node+nodeLeaseSuffix)
}

func nodeInboxDir(poolRoot, node string) string {
	return filepath.Join(nodesDir(poolRoot), node, inboxDirName)
}

func inboxFreezePath(poolRoot, node, volName string) string {
	return filepath.Join(nodeInboxDir(poolRoot, node), volName+inboxFreezeExt)
}

func inboxAttrsPath(poolRoot, node, volName string) string {
	return filepath.Join(nodeInboxDir(poolRoot, node), volName+inboxAttrsExt)
}

// readNodeLease returns (nil, nil) when the node has no lease in the pool or
// the node name cannot name a lease file.
func readNodeLease(poolRoot, node string) (*NodeLease, error) {
	nl, _, err := readNodeLeaseWithMtime(poolRoot, node)
	return nl, err
}

func readNodeLeaseWithMtime(poolRoot, node string) (*NodeLease, time.Time, error) {
	if !validNodeName(node) {
		return nil, time.Time{}, nil
	}
	path := nodeLeasePath(poolRoot, node)
	b, mtime, err := readFileNoFollowWithMtime(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, time.Time{}, nil
	}
	if err != nil {
		return nil, time.Time{}, err
	}
	var l NodeLease
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, time.Time{}, fmt.Errorf("parse node lease %s: %w", path, err)
	}
	return &l, mtime, nil
}

type poolClockSample struct {
	offset  time.Duration
	sampled time.Time
	valid   bool
}

var (
	poolClockMu    sync.Mutex
	poolClockCache = map[string]poolClockSample{}
)

const poolClockCacheTTL = 5 * time.Second

// poolServerNow estimates the shared filesystem server's current clock by
// probing the mtime of an ephemeral file under <pool>/.nodes (cached for 5s).
// Comparing node-lease file mtime against serverNow eliminates cross-node NTP
// clock skew (both forward and backward).
func poolServerNow(poolRoot string) (time.Time, bool) {
	clean := filepath.Clean(poolRoot)
	now := time.Now()
	poolClockMu.Lock()
	if s, ok := poolClockCache[clean]; ok && now.Sub(s.sampled) < poolClockCacheTTL {
		poolClockMu.Unlock()
		if !s.valid {
			return time.Time{}, false
		}
		return now.Add(s.offset), true
	}
	poolClockMu.Unlock()

	dir := nodesDir(clean)
	if ensurePoolPathSafe(clean, dir) != nil {
		return time.Time{}, false
	}
	tmp, err := os.CreateTemp(dir, ".clock-probe-*")
	if err != nil {
		poolClockMu.Lock()
		poolClockCache[clean] = poolClockSample{sampled: now, valid: false}
		poolClockMu.Unlock()
		return time.Time{}, false
	}
	name := tmp.Name()
	st, statErr := tmp.Stat()
	_ = tmp.Close()
	_ = os.Remove(name)
	if statErr != nil {
		return time.Time{}, false
	}
	serverTime := st.ModTime()
	offset := time.Until(serverTime)
	poolClockMu.Lock()
	poolClockCache[clean] = poolClockSample{offset: offset, sampled: now, valid: true}
	poolClockMu.Unlock()
	return serverTime, true
}

// ensureNodeDirs creates <pool>/.nodes and the node's inbox.
func ensureNodeDirs(poolRoot, node string) error {
	if !validNodeName(node) {
		return fmt.Errorf("invalid node name %q for a node lease", node)
	}
	for _, d := range []struct {
		path string
		mode os.FileMode
	}{
		{nodesDir(poolRoot), 0o755},
		{filepath.Join(nodesDir(poolRoot), node), 0o700},
		{nodeInboxDir(poolRoot, node), 0o700},
	} {
		if err := os.Mkdir(d.path, d.mode); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		if err := ensurePoolPathSafe(poolRoot, d.path); err != nil {
			return err
		}
	}
	return nil
}

// writeNodeLease renews the node lease atomically.
//
// Renewals are the node's only periodic shared-filesystem writes, so the
// directories are created and checked only when the write finds them
// missing, not on every renewal.
func writeNodeLease(poolRoot string, l *NodeLease) error {
	if !validNodeName(l.Node) {
		return fmt.Errorf("invalid node name %q for a node lease", l.Node)
	}
	b, err := json.Marshal(l)
	if err != nil {
		return err
	}
	err = writeFileAtomic(nodeLeasePath(poolRoot, l.Node), b)
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := ensureNodeDirs(poolRoot, l.Node); err != nil {
		return err
	}
	return writeFileAtomic(nodeLeasePath(poolRoot, l.Node), b)
}

// removeNodeLease deletes the node lease if it is still this boot's.
func removeNodeLease(poolRoot, node, bootID string) error {
	l, err := readNodeLease(poolRoot, node)
	if err != nil || l == nil || l.BootID != bootID {
		return err
	}
	if err := os.Remove(nodeLeasePath(poolRoot, node)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// nodeLeaseEntry caches one pool/node lookup during a ListVolumes or Inspect
// pass so shared-filesystem reads scale with the number of nodes rather than
// the number of volumes.
type nodeLeaseEntry struct {
	lease *NodeLease
	mtime time.Time
	err   error
}

type nodeLeaseCache map[string]nodeLeaseEntry

// leaseAliveCached is leaseAlive backed by an optional per-request cache.
func leaseAliveCached(poolRoot string, l *Lease, now time.Time, ttl time.Duration, cache nodeLeaseCache) bool {
	return leaseAliveWithClock(poolRoot, l, now, ttl, cache, false)
}

// leaseAliveWithClock checks whether l's holder is alive. When useServerClock
// is true (production callers without an injected fake clock), node-lease
// freshness is evaluated against the shared filesystem's own server clock
// (file mtime vs probe mtime), neutralizing arbitrary client NTP skew.
func leaseAliveWithClock(poolRoot string, l *Lease, now time.Time, ttl time.Duration, cache nodeLeaseCache, useServerClock bool) bool {
	if l == nil {
		return false
	}
	if l.Node == "" {
		return l.Fresh(now, ttl)
	}
	var nl *NodeLease
	var nlMtime time.Time
	var err error
	if cache != nil {
		key := poolRoot + "\x00" + l.Node
		if entry, ok := cache[key]; ok {
			nl, nlMtime, err = entry.lease, entry.mtime, entry.err
		} else {
			nl, nlMtime, err = readNodeLeaseWithMtime(poolRoot, l.Node)
			cache[key] = nodeLeaseEntry{lease: nl, mtime: nlMtime, err: err}
		}
	} else {
		nl, nlMtime, err = readNodeLeaseWithMtime(poolRoot, l.Node)
	}
	if err != nil {
		// Unreadable is not proof of death: stay on the safe side.
		return true
	}
	if nl != nil {
		if l.BootID != "" && nl.BootID != "" && l.BootID != nl.BootID {
			return false
		}
		if useServerClock && !nlMtime.IsZero() {
			if serverNow, ok := poolServerNow(poolRoot); ok {
				if serverNow.Sub(nlMtime) < ttl {
					return true
				}
				if !l.mtime.IsZero() {
					return serverNow.Sub(l.mtime) < ttl
				}
				return l.Fresh(now, ttl)
			}
		}
		if now.Sub(nl.Heartbeat) < ttl {
			return true
		}
		return l.Fresh(now, ttl)
	}
	if useServerClock && !l.mtime.IsZero() {
		if serverNow, ok := poolServerNow(poolRoot); ok {
			return serverNow.Sub(l.mtime) < ttl
		}
	}
	return l.Fresh(now, ttl)
}

// leaseAlive reports whether the holder of a per-volume lease is alive: the
// lease itself was renewed within ttl (v0.x nodes), or the holder's node
// lease in the same pool was, and the holder has not rebooted since it
// claimed the volume.
//
//nolint:unparam // ttl is parameterized to mirror leaseAliveWithClock
func leaseAlive(poolRoot string, l *Lease, now time.Time, ttl time.Duration) bool {
	return leaseAliveWithClock(poolRoot, l, now, ttl, nil, false)
}

// openPoolLockFile opens (creating if needed) a lock file inside a pool
// without following symlinks.
func openPoolLockFile(path string) (*os.File, error) {
	if err := checkCleanAbsPath(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0o600)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%s: %w", path, ErrSymlink)
		}
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return f, nil
}
