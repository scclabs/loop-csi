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
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DefaultLegacyFreezeWindow is how long after start a node also polls the
// v0.x per-volume freeze.req files, so a controller that has not been
// upgraded yet can still take live snapshots during a rolling upgrade.
const DefaultLegacyFreezeWindow = 10 * time.Minute

// inboxFullScanInterval bounds how long an inbox change can go unnoticed on a
// filesystem whose directory mtime is coarse or cached.
const inboxFullScanInterval = time.Second

// attrsResyncFactor sets the slow attrs.json resync period as a multiple of
// the lease interval (5 minutes by default). Changes made through
// ControllerModifyVolume are delivered at once through the inbox; the resync
// only catches edits made by hand or by an older controller.
const attrsResyncFactor = 30

// agentPool is the node agent's view of one pool with active read-write
// volumes.
type agentPool struct {
	root          string
	vols          map[string]*nodeVolume // by volume name (non-ephemeral only)
	active        int
	leased        bool
	lastRenewMono int64
	lastMtime     time.Time
	lastScan      time.Time
}

// agentSettings is the configuration the agent reads, captured at Start so
// the agent never reads NodeServer fields that callers may still adjust.
type agentSettings struct {
	leaseInterval time.Duration
	pollInterval  time.Duration
	now           func() time.Time
}

func (n *NodeServer) agentConfig() agentSettings {
	s := agentSettings{leaseInterval: n.LeaseInterval, pollInterval: n.FreezePollInterval, now: n.Now}
	if s.leaseInterval <= 0 {
		s.leaseInterval = DefaultLeaseInterval
	}
	if s.pollInterval <= 0 {
		s.pollInterval = DefaultFreezePollInterval
	}
	if s.now == nil {
		s.now = time.Now
	}
	return s
}

// runAgent is the node's single background loop for shared-filesystem I/O
// that does not depend on the number of volumes: it renews one node lease
// per pool and watches one inbox directory per pool, waking the volume a
// request is for. Per-volume goroutines only run timers (trim) and, while a
// freeze is active, poll their own request.
func (n *NodeServer) runAgent(ctx context.Context, cfg agentSettings, done chan<- struct{}) {
	defer close(done)
	leaseT := time.NewTicker(cfg.leaseInterval)
	defer leaseT.Stop()
	pollT := time.NewTicker(cfg.pollInterval)
	defer pollT.Stop()

	pools := map[string]*agentPool{}
	started := cfg.now()
	rebuild := func() {
		n.rebuildAgentPools(pools)
	}
	rebuild()
	n.renewNodeLeases(pools, started, cfg.now())
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.agentKick:
			n.agentLastBeat.Store(n.monoNow())
			rebuild()
			n.renewNodeLeases(pools, started, cfg.now())
		case <-leaseT.C:
			n.agentLastBeat.Store(n.monoNow())
			rebuild()
			n.renewNodeLeases(pools, started, cfg.now())
		case <-pollT.C:
			n.agentLastBeat.Store(n.monoNow())
			if n.agentDirty.Swap(false) {
				rebuild()
			}
			for _, p := range pools {
				if p.active > 0 {
					n.scanInbox(p)
				}
			}
		}
	}
}

// kickAgent asks the agent to refresh its pool view and renew leases now.
func (n *NodeServer) kickAgent() {
	n.agentDirty.Store(true)
	if n.agentKick == nil {
		return
	}
	select {
	case n.agentKick <- struct{}{}:
	default:
	}
}

// poolRootOf returns the configured pool directory containing path.
func (n *NodeServer) poolRootOf(path string) string { return poolRootFor(n.Pools, path) }

// poolRootFor returns the directory of the pool containing path, or "".
func poolRootFor(pools Pools, path string) string {
	best := ""
	for _, p := range pools {
		root := p.Path // cleaned by NewPools
		if len(root) > len(best) && underDir(path, root) {
			best = root
		}
	}
	return best
}

// underDir reports whether path is strictly below dir, without allocating.
func underDir(path, dir string) bool {
	return len(path) > len(dir) && path[len(dir)] == filepath.Separator && strings.HasPrefix(path, dir)
}

func (n *NodeServer) rebuildAgentPools(pools map[string]*agentPool) {
	for _, p := range pools {
		p.active = 0
		clear(p.vols)
	}
	n.mu.RLock()
	for id, v := range n.vols {
		hb := v.heartbeat.Load()
		if hb == nil || hb.stopped() || v.Lease == "" {
			continue
		}
		root := v.poolRoot
		if root == "" {
			root = n.poolRootOf(v.Image)
		}
		if root == "" {
			continue
		}
		p := pools[root]
		if p == nil {
			p = &agentPool{root: root, vols: map[string]*nodeVolume{}, lastRenewMono: n.monoNow()}
			pools[root] = p
		}
		p.active++
		if !v.Ephemeral {
			p.vols[id.Name] = v
		}
	}
	n.mu.RUnlock()
}

func (n *NodeServer) poolByRoot(root string) (Pool, bool) {
	for _, p := range n.Pools {
		if p.Path == root {
			return p, true
		}
	}
	return Pool{}, false
}

// renewNodeLeases writes the node lease of every pool with active volumes
// and drops the lease of pools that no longer have any.
func (n *NodeServer) renewNodeLeases(pools map[string]*agentPool, started, now time.Time) {
	if !validNodeName(n.NodeID) {
		return
	}
	for root, p := range pools {
		if p.active == 0 {
			if p.leased {
				if err := removeNodeLease(root, n.NodeID, n.bootID); err != nil {
					n.Log.V(1).Info("Failed to remove idle node lease", "pool", root, "err", err.Error())
				}
			}
			delete(pools, root)
			continue
		}
		if pool, ok := n.poolByRoot(root); ok {
			if err := CheckPool(pool, n.AllowUnsharedPools); err != nil {
				n.Metrics.IncLeaseRenewalFailure()
				n.Log.Error(err, "Pool is not on a shared filesystem; skipping node lease renewal", "pool", root)
				n.maybeSelfFencePool(root, p)
				continue
			}
		}
		var err error
		if !p.leased {
			// First lease of this pool: create and check the node's
			// directories once; renewals then only rewrite the lease.
			err = ensureNodeDirs(root, n.NodeID)
		}
		if err == nil {
			err = writeNodeLease(root, &NodeLease{
				Node:          n.NodeID,
				BootID:        n.bootID,
				Started:       started,
				Heartbeat:     now,
				ActiveVolumes: p.active,
			})
		}
		if err != nil {
			n.Metrics.IncLeaseRenewalFailure()
			n.Log.Error(err, "Failed to renew node lease", "pool", root)
			n.maybeSelfFencePool(root, p)
			continue
		}
		p.leased = true
		p.lastRenewMono = n.monoNow()
		n.markRenewed(root, now)
	}
}

// maybeSelfFencePool actively blocks local writes on all active RW volumes of
// root once sustained lease renewal failures approach LeaseTTL, guaranteeing
// that delayed local writes cannot corrupt the volume after another node
// legally takes over on lease expiry.
func (n *NodeServer) maybeSelfFencePool(root string, p *agentPool) {
	if !n.SelfFence || n.startedAt.IsZero() {
		return
	}
	age := time.Duration(n.monoNow() - p.lastRenewMono)
	threshold := n.selfFenceThreshold()
	if age < threshold {
		return
	}
	n.fencePoolVolumes(root, age, threshold)
}

func (n *NodeServer) fencePoolVolumes(root string, age, threshold time.Duration) {
	n.mu.RLock()
	var targets []*nodeVolume
	for _, v := range n.vols {
		rw := v.Mode == ModeReadWrite || (v.Mode == ModeBlock && !v.ReadOnly)
		if !rw || v.Lease == "" {
			continue
		}
		if v.poolRoot == root || (v.poolRoot == "" && underDir(v.Image, root)) {
			targets = append(targets, v)
		}
	}
	n.mu.RUnlock()

	nh, hasNBD := n.nbdHost()
	sfh, hasSFH := n.Host.(SelfFenceHost)
	for _, v := range targets {
		if !v.selfFenced.CompareAndSwap(false, true) {
			continue
		}
		n.Log.Error(errors.New("lease renewal failure reached self-fence threshold"),
			"Self-fencing local volume to prevent split-brain writes",
			"volumeID", v.VolumeID, "pool", root,
			"sinceLastRenew", age.Round(time.Second).String(),
			"threshold", threshold.Round(time.Second).String())
		switch {
		case v.Backend == IOBackendNBD && hasNBD && v.Device != "":
			if err := nh.FenceNBD(v.Device); err != nil {
				n.Log.Error(err, "Failed to self-fence NBD device", "volumeID", v.VolumeID, logKeyDevice, v.Device)
			}
		case v.Mode == ModeReadWrite && hasSFH && v.Mount != "":
			if err := sfh.RemountReadOnly(v.Mount); err != nil {
				n.Log.Error(err, "Failed to remount volume read-only during self-fence", "volumeID", v.VolumeID, "mount", v.Mount)
			}
		}
	}
}

// markRenewed records a successful renewal on every active volume of the
// pool; it feeds the lease-age volume condition and metric.
func (n *NodeServer) markRenewed(root string, now time.Time) {
	mono := n.monoNow()
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, v := range n.vols {
		if hb := v.heartbeat.Load(); hb != nil && v.Lease != "" {
			if v.poolRoot == root || (v.poolRoot == "" && underDir(v.Image, root)) {
				hb.renewed.Store(now.UnixNano())
				hb.renewedMono.Store(mono)
			}
		}
	}
}

// scanInbox reads the pool's inbox when its directory changed (or at least
// every inboxFullScanInterval) and wakes the volumes requests are for.
func (n *NodeServer) scanInbox(p *agentPool) {
	if !validNodeName(n.NodeID) {
		return
	}
	dir := nodeInboxDir(p.root, n.NodeID)
	if ensurePoolPathSafe(p.root, dir) != nil {
		return
	}
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() {
		return
	}
	wall := time.Now()
	if st.ModTime().Equal(p.lastMtime) && wall.Sub(p.lastScan) < inboxFullScanInterval {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	p.lastMtime = st.ModTime()
	p.lastScan = wall
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || !e.Type().IsRegular() {
			continue
		}
		switch {
		case strings.HasSuffix(name, inboxFreezeExt):
			volName := strings.TrimSuffix(name, inboxFreezeExt)
			full := filepath.Join(dir, name)
			if v := p.vols[volName]; v != nil && v.Mode == ModeReadWrite {
				v.wake()
			} else if fst, fErr := os.Lstat(full); fErr == nil && wall.Sub(fst.ModTime()) > time.Minute {
				_ = os.Remove(full)
			}
		case strings.HasSuffix(name, inboxAttrsExt):
			volName := strings.TrimSuffix(name, inboxAttrsExt)
			full := filepath.Join(dir, name)
			if v := p.vols[volName]; v != nil {
				if err := os.Remove(full); err != nil && !errors.Is(err, os.ErrNotExist) {
					continue
				}
				v.attrsDirty.Store(true)
				v.wake()
			} else if fst, fErr := os.Lstat(full); fErr == nil && wall.Sub(fst.ModTime()) > time.Minute {
				_ = os.Remove(full)
			}
		}
	}
}

// wake nudges the volume's heartbeat goroutine without blocking.
func (v *nodeVolume) wake() {
	hb := v.heartbeat.Load()
	if hb == nil || hb.kick == nil {
		return
	}
	select {
	case hb.kick <- struct{}{}:
	default:
	}
}
