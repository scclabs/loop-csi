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
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

// fenceSyncWait bounds how long fencePoolVolumes waits for local per-volume
// fencing operations before returning so fast remounts/NBD fences complete
// synchronously while a D-state mount cannot stall other pools.
const (
	fenceSyncWait        = time.Second
	agentWorkerDrainWait = time.Second
)

// agentPool is the node agent's view of one pool with active read-write
// volumes.
type agentPool struct {
	root             string
	vols             map[string]*nodeVolume // by volume name (non-ephemeral only)
	active           int
	mu               sync.Mutex // guards lastRenewMono, lastMtime, lastScan
	leased           atomic.Bool
	renewInFlight    atomic.Bool
	renewStartedMono atomic.Int64
	scanInFlight     atomic.Bool
	lastRenewMono    int64
	lastMtime        time.Time
	lastScan         time.Time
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

// runAgent is the node's single background coordinator for shared-filesystem
// I/O that does not depend on the number of volumes: it renews one node lease
// per pool asynchronously (so one hung pool cannot starve healthy sibling
// pools), runs a local monotonic self-fence watchdog that fires even when
// storage syscalls block in D-state, and watches one inbox directory per pool.
func (n *NodeServer) runAgent(ctx context.Context, cfg agentSettings, done chan<- struct{}) {
	var workerWG sync.WaitGroup
	defer func() {
		drained := make(chan struct{})
		go func() {
			workerWG.Wait()
			close(drained)
		}()
		timer := time.NewTimer(agentWorkerDrainWait)
		select {
		case <-drained:
			timer.Stop()
		case <-timer.C:
		}
		close(done)
	}()
	leaseT := time.NewTicker(cfg.leaseInterval)
	defer leaseT.Stop()
	pollT := time.NewTicker(cfg.pollInterval)
	defer pollT.Stop()
	fenceInterval := min(max(cfg.leaseInterval/2, 25*time.Millisecond), time.Second)
	fenceT := time.NewTicker(fenceInterval)
	defer fenceT.Stop()

	pools := map[string]*agentPool{}
	started := cfg.now()
	rebuild := func() {
		n.rebuildAgentPools(pools)
	}
	rebuild()
	n.renewNodeLeasesAsync(ctx, &workerWG, pools, started, cfg.now(), false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.agentKick:
			n.agentLastBeat.Store(n.monoNow())
			rebuild()
			n.renewNodeLeasesAsync(ctx, &workerWG, pools, started, cfg.now(), true)
		case <-leaseT.C:
			n.agentLastBeat.Store(n.monoNow())
			rebuild()
			n.renewNodeLeasesAsync(ctx, &workerWG, pools, started, cfg.now(), false)
		case <-fenceT.C:
			n.agentLastBeat.Store(n.monoNow())
			if n.SelfFence {
				for root, p := range pools {
					if p.active > 0 {
						n.maybeSelfFencePool(root, p)
					}
				}
			}
		case <-pollT.C:
			n.agentLastBeat.Store(n.monoNow())
			if n.agentDirty.Swap(false) {
				rebuild()
			}
			for _, p := range pools {
				if p.active > 0 && len(p.vols) > 0 {
					n.scheduleScanInbox(ctx, &workerWG, p)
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
	var newlyRecovered []*agentPool
	n.mu.RLock()
	for id, v := range n.vols {
		rw := v.Mode == ModeReadWrite || (v.Mode == ModeBlock && !v.ReadOnly)
		if !rw || v.Lease == "" || v.selfFenced.Load() {
			continue
		}
		v.mu.Lock()
		nbdFailed := v.nbdReconnectFailed
		recovered := v.recovered
		v.mu.Unlock()
		if nbdFailed {
			continue
		}
		hb := v.heartbeat.Load()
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
			if recovered {
				newlyRecovered = append(newlyRecovered, p)
			}
		}
		// Keep the node lease active until the volume is removed by forget()
		// (including during teardown FITRIM/Unmount after hb.stopped()).
		p.active++
		if !v.Ephemeral && hb != nil && !hb.stopped() {
			p.vols[id.Name] = v
		}
	}
	n.mu.RUnlock()

	for _, p := range newlyRecovered {
		n.seedRecoveredPoolRenewTime(p)
	}
}

// seedRecoveredPoolRenewTime initializes lastRenewMono for a pool whose volumes
// were recovered across a plugin restart from the existing on-disk node lease
// age so restarting mid-outage cannot reset the self-fence countdown to zero.
func (n *NodeServer) seedRecoveredPoolRenewTime(p *agentPool) {
	if !validNodeName(n.NodeID) {
		return
	}
	nl, nlMtime, err := readNodeLeaseWithMtime(p.root, n.NodeID)
	if err != nil || nl == nil {
		return
	}
	if n.bootID != "" && nl.BootID != "" && nl.BootID != n.bootID {
		return
	}
	var elapsed time.Duration
	if n.Now == nil && !nlMtime.IsZero() {
		if serverNow, ok := poolServerNow(p.root); ok {
			elapsed = serverNow.Sub(nlMtime)
		} else {
			elapsed = n.now().Sub(nl.Heartbeat)
		}
	} else {
		elapsed = n.now().Sub(nl.Heartbeat)
	}
	if elapsed > 0 {
		p.mu.Lock()
		p.lastRenewMono = n.monoNow() - int64(elapsed)
		p.mu.Unlock()
	}
}

func (n *NodeServer) poolByRoot(root string) (Pool, bool) {
	for _, p := range n.Pools {
		if p.Path == root {
			return p, true
		}
	}
	return Pool{}, false
}

// renewNodeLeases synchronously runs one renewal pass across pools (used by
// tests and callers expecting completion before return).
func (n *NodeServer) renewNodeLeases(pools map[string]*agentPool, started, now time.Time) {
	var wg sync.WaitGroup
	n.renewNodeLeasesAsync(context.Background(), &wg, pools, started, now, false)
	wg.Wait()
}

// recoveryRenewGrace bounds how long an initial post-restart lease renewal
// already in flight on a recovered pool is allowed to complete before the
// self-fence watchdog treats it as stalled (never extending past LeaseTTL).
func (n *NodeServer) recoveryRenewGrace() time.Duration {
	interval := n.LeaseInterval
	if interval <= 0 {
		interval = DefaultLeaseInterval
	}
	return min(max(interval/2, 250*time.Millisecond), 2*time.Second)
}

// renewNodeLeasesAsync schedules asynchronous per-pool node lease renewal for
// every pool with active volumes and drops the lease of pools that no longer
// have any.
func (n *NodeServer) renewNodeLeasesAsync(ctx context.Context, wg *sync.WaitGroup, pools map[string]*agentPool, started, now time.Time, fromKick bool) {
	if !validNodeName(n.NodeID) {
		return
	}
	for root, p := range pools {
		if p.active == 0 {
			if p.leased.Swap(false) {
				r := root
				wg.Go(func() {
					if err := removeNodeLease(r, n.NodeID, n.bootID); err != nil {
						n.Log.V(1).Info("Failed to remove idle node lease", "pool", r, "err", err.Error())
					}
				})
			}
			delete(pools, root)
			continue
		}
		if !p.renewInFlight.CompareAndSwap(false, true) {
			// A volume-recovery kick arriving milliseconds after a sibling
			// volume kicked off the first renewal must not treat that healthy
			// in-flight renewal as stalled storage.
			if fromKick && time.Duration(n.monoNow()-p.renewStartedMono.Load()) < n.recoveryRenewGrace() {
				continue
			}
			// Prior renewal is still in flight (e.g. stalled storage); check
			// self-fence immediately without spawning duplicate workers.
			n.maybeSelfFencePoolWithReason(root, p, false)
			continue
		}
		p.renewStartedMono.Store(n.monoNow())
		active := p.active
		wasLeased := p.leased.Load()
		r, pool := root, p
		wg.Go(func() {
			n.renewOnePool(ctx, r, pool, started, now, active, wasLeased)
		})
	}
}

func (n *NodeServer) renewOnePool(ctx context.Context, root string, p *agentPool, started, now time.Time, active int, wasLeased bool) {
	defer p.renewInFlight.Store(false)
	if ctx.Err() != nil {
		return
	}
	if pool, ok := n.poolByRoot(root); ok {
		if err := CheckPool(pool, n.AllowUnsharedPools); err != nil {
			n.Metrics.IncLeaseRenewalFailure()
			n.Log.Error(err, "Pool is not on a shared filesystem; skipping node lease renewal", "pool", root)
			n.maybeSelfFencePoolWithReason(root, p, true)
			return
		}
	}
	var err error
	if !wasLeased {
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
			ActiveVolumes: active,
		})
	}
	if err != nil {
		n.Metrics.IncLeaseRenewalFailure()
		n.Log.Error(err, "Failed to renew node lease", "pool", root)
		n.maybeSelfFencePoolWithReason(root, p, true)
		return
	}
	p.leased.Store(true)
	p.mu.Lock()
	p.lastRenewMono = n.monoNow()
	p.mu.Unlock()
	n.markRenewed(root, now)
}

// maybeSelfFencePool actively blocks local writes on all active RW volumes of
// root once sustained lease renewal failures approach LeaseTTL, guaranteeing
// that delayed local writes cannot corrupt the volume after another node
// legally takes over on lease expiry.
func (n *NodeServer) maybeSelfFencePool(root string, p *agentPool) {
	n.maybeSelfFencePoolWithReason(root, p, false)
}

func (n *NodeServer) maybeSelfFencePoolWithReason(root string, p *agentPool, renewFailed bool) {
	if !n.SelfFence || n.startedAt.IsZero() {
		return
	}
	p.mu.Lock()
	last := p.lastRenewMono
	p.mu.Unlock()
	nowMono := n.monoNow()
	age := time.Duration(nowMono - last)
	threshold := n.selfFenceThreshold()
	if age < threshold {
		return
	}
	// On recovery, give the first in-flight lease renewal a brief window to
	// complete on healthy storage before fencing, as long as the old lease is
	// still below LeaseTTL and the renewal has not returned an error.
	if !renewFailed && p.renewInFlight.Load() && !p.leased.Load() && age < n.leaseTTL() {
		if time.Duration(nowMono-p.renewStartedMono.Load()) < n.recoveryRenewGrace() {
			return
		}
	}
	n.fencePoolVolumes(root, age, threshold)
}

func (n *NodeServer) fencePoolVolumes(root string, age, threshold time.Duration) {
	n.mu.RLock()
	var targets []*nodeVolume
	for _, v := range n.vols {
		rw := v.Mode == ModeReadWrite || (v.Mode == ModeBlock && !v.ReadOnly)
		if !rw || v.Lease == "" || v.fenceDone.Load() {
			continue
		}
		if v.poolRoot == root || (v.poolRoot == "" && underDir(v.Image, root)) {
			targets = append(targets, v)
		}
	}
	n.mu.RUnlock()
	if len(targets) == 0 {
		return
	}

	nh, hasNBD := n.nbdHost()
	sfh, hasSFH := n.Host.(SelfFenceHost)
	var wg sync.WaitGroup
	for _, v := range targets {
		if !v.fenceInFlight.CompareAndSwap(false, true) {
			continue
		}
		wg.Go(func() {
			defer v.fenceInFlight.Store(false)
			// Apply the kernel/NBD fence BEFORE publishing v.selfFenced and
			// persisting state.json so writes are blocked immediately without
			// waiting for state fsync, and NodeGetVolumeStats never reports
			// "self-fenced" while the mount is still writable.
			fencedOK := n.fenceOneVolume(v, nh, hasNBD, sfh, hasSFH)
			if fencedOK {
				v.fenceDone.Store(true)
			}
			if v.selfFenced.CompareAndSwap(false, true) {
				v.mu.Lock()
				v.SelfFenced = true
				v.mu.Unlock()
				if id, idErr := recoveredVolumeID(v); idErr == nil {
					if sErr := n.saveIfNotTearingDown(id, v); sErr != nil {
						n.Log.Error(sErr, "Failed to persist self-fenced volume state", "volumeID", v.VolumeID)
					}
				}
				n.Log.Error(errors.New("lease renewal failure reached self-fence threshold"),
					"Self-fencing local volume to prevent split-brain writes",
					"volumeID", v.VolumeID, "pool", root,
					"sinceLastRenew", age.Round(time.Second).String(),
					"threshold", threshold.Round(time.Second).String())
			}
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(fenceSyncWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (n *NodeServer) fenceOneVolume(v *nodeVolume, nh NBDHost, hasNBD bool, sfh SelfFenceHost, hasSFH bool) bool {
	if v.Backend == IOBackendNBD {
		if !hasNBD || v.Device == "" {
			return true
		}
		if err := nh.FenceNBD(v.Device); err != nil {
			n.Log.Error(err, "Failed to self-fence NBD device", "volumeID", v.VolumeID, logKeyDevice, v.Device)
			return false
		}
		return true
	}
	if !hasSFH {
		return true
	}
	ok := true
	// Mark backing block devices read-only first (pure in-memory kernel
	// BLKROSET; never blocks on shared storage and covers ModeBlock volumes).
	if v.CryptName != "" {
		if dm := n.crypt().DevicePath(v.CryptName); dm != "" {
			if err := sfh.FenceBlockDevice(dm); err != nil {
				n.Log.Error(err, "Failed to mark encrypted mapper read-only during self-fence", "volumeID", v.VolumeID, logKeyDevice, dm)
				if v.Mode == ModeBlock {
					ok = false
				}
			}
		}
	}
	if v.Device != "" {
		if err := sfh.FenceBlockDevice(v.Device); err != nil {
			n.Log.Error(err, "Failed to mark loop device read-only during self-fence", "volumeID", v.VolumeID, logKeyDevice, v.Device)
			if v.Mode == ModeBlock {
				ok = false
			}
		}
	}
	if v.Mode == ModeReadWrite && v.Mount != "" {
		if err := sfh.RemountReadOnly(v.Mount); err != nil {
			n.Log.Error(err, "Failed to remount volume read-only during self-fence", "volumeID", v.VolumeID, "mount", v.Mount)
			ok = false
		}
	}
	return ok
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

func (n *NodeServer) scheduleScanInbox(ctx context.Context, wg *sync.WaitGroup, p *agentPool) {
	if !p.scanInFlight.CompareAndSwap(false, true) {
		return
	}
	vols := maps.Clone(p.vols)
	wg.Go(func() {
		defer p.scanInFlight.Store(false)
		if ctx.Err() != nil {
			return
		}
		n.scanInboxWithVols(p, vols)
	})
}

// scanInbox reads the pool's inbox when its directory changed (or at least
// every inboxFullScanInterval) and wakes the volumes requests are for.
func (n *NodeServer) scanInbox(p *agentPool) {
	n.scanInboxWithVols(p, p.vols)
}

func (n *NodeServer) scanInboxWithVols(p *agentPool, vols map[string]*nodeVolume) {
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
	p.mu.Lock()
	unchanged := st.ModTime().Equal(p.lastMtime) && wall.Sub(p.lastScan) < inboxFullScanInterval
	p.mu.Unlock()
	if unchanged {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	p.mu.Lock()
	p.lastMtime = st.ModTime()
	p.lastScan = wall
	p.mu.Unlock()
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || !e.Type().IsRegular() {
			continue
		}
		switch {
		case strings.HasSuffix(name, inboxFreezeExt):
			volName := strings.TrimSuffix(name, inboxFreezeExt)
			full := filepath.Join(dir, name)
			if v := vols[volName]; v != nil && v.Mode == ModeReadWrite {
				v.wake()
			} else if fst, fErr := os.Lstat(full); fErr == nil && wall.Sub(fst.ModTime()) > time.Minute {
				_ = os.Remove(full)
			}
		case strings.HasSuffix(name, inboxAttrsExt):
			volName := strings.TrimSuffix(name, inboxAttrsExt)
			full := filepath.Join(dir, name)
			if v := vols[volName]; v != nil {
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
