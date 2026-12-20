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
	"slices"
	"strings"
	"sync"
	"time"
)

// DefaultIndexTTL bounds how stale the controller's in-memory name index may
// get before a List call rescans the pool. Writes made by this replica update
// the index immediately; the TTL only matters for objects created or deleted
// by another controller replica or by hand.
const DefaultIndexTTL = 30 * time.Second

// nameIndex is a per-pool sorted set of object names (volumes or file
// snapshots). It turns ListVolumes/ListSnapshots from a full pool walk with a
// metadata read per object into a binary search plus metadata reads for the
// returned page only.
type nameIndex struct {
	kind string // VolumesDir or ShardSnapshotsDir
	ttl  time.Duration

	mu       sync.Mutex
	pools    map[string]*poolNames
	inflight map[string]*indexRefresh
}

type indexRefresh struct {
	done    chan struct{}
	pn      *poolNames
	err     error
	added   map[string]struct{}
	removed map[string]struct{}
}

type poolNames struct {
	names  []string // sorted, unique
	loaded time.Time
	gen    uint64
	// sources caches the source volume of file snapshots for the current TTL
	// window (cleared on refresh so HA name reuse never poisons the cache).
	sources map[string]string
}

func newNameIndex(kind string, ttl time.Duration) *nameIndex {
	if ttl <= 0 {
		ttl = DefaultIndexTTL
	}
	return &nameIndex{
		kind:     kind,
		ttl:      ttl,
		pools:    make(map[string]*poolNames),
		inflight: make(map[string]*indexRefresh),
	}
}

// ensureFresh ensures the pool's entry is loaded and within TTL without
// holding ix.mu across remote filesystem enumeration (singleflight per pool).
func (ix *nameIndex) ensureFresh(p Pool, now time.Time) error {
	ix.mu.Lock()
	pn := ix.pools[p.Name]
	if pn != nil && now.Sub(pn.loaded) < ix.ttl {
		ix.mu.Unlock()
		return nil
	}
	if call := ix.inflight[p.Name]; call != nil {
		ix.mu.Unlock()
		<-call.done
		return call.err
	}
	call := &indexRefresh{
		done:    make(chan struct{}),
		added:   make(map[string]struct{}),
		removed: make(map[string]struct{}),
	}
	ix.inflight[p.Name] = call
	ix.mu.Unlock()

	entries, err := enumerateLayout(p.Path, ix.kind)

	ix.mu.Lock()
	delete(ix.inflight, p.Name)
	if err != nil {
		call.err = err
		close(call.done)
		ix.mu.Unlock()
		return err
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name
	}
	// Replay any add/remove mutations recorded on this replica while
	// enumerateLayout was scanning the pool unlocked.
	for name := range call.removed {
		if i, found := slices.BinarySearch(names, name); found {
			names = slices.Delete(names, i, i+1)
		}
	}
	for name := range call.added {
		if i, found := slices.BinarySearch(names, name); !found {
			names = slices.Insert(names, i, name)
		}
	}
	var nextGen uint64 = 1
	if prev := ix.pools[p.Name]; prev != nil {
		nextGen = prev.gen + 1
	}
	next := &poolNames{names: names, loaded: now, gen: nextGen, sources: make(map[string]string)}
	ix.pools[p.Name] = next
	call.pn = next
	close(call.done)
	ix.mu.Unlock()
	return nil
}

// add records name after this replica created it.
func (ix *nameIndex) add(pool, name string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if call := ix.inflight[pool]; call != nil {
		call.added[name] = struct{}{}
		delete(call.removed, name)
	}
	pn := ix.pools[pool]
	if pn == nil {
		return // loaded on first List
	}
	if i, found := slices.BinarySearch(pn.names, name); !found {
		pn.names = slices.Insert(pn.names, i, name)
	}
	delete(pn.sources, name)
	pn.gen++
}

// remove forgets name after this replica deleted it.
func (ix *nameIndex) remove(pool, name string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if call := ix.inflight[pool]; call != nil {
		call.removed[name] = struct{}{}
		delete(call.added, name)
	}
	pn := ix.pools[pool]
	if pn == nil {
		return
	}
	if i, found := slices.BinarySearch(pn.names, name); found {
		pn.names = slices.Delete(pn.names, i, i+1)
	}
	delete(pn.sources, name)
	pn.gen++
}

// removeIfGen removes name only if the pool's generation still matches gen,
// preventing a concurrent List* scan from evicting an object that Create* just
// committed and added.
func (ix *nameIndex) removeIfGen(pool, name string, gen uint64) {
	ix.removeBatchIfGen(pool, []string{name}, gen)
}

// removeBatchIfGen evicts all vanished names observed at generation gen in a
// single generation bump so one page can self-heal multiple stale entries.
func (ix *nameIndex) removeBatchIfGen(pool string, names []string, gen uint64) {
	if len(names) == 0 {
		return
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	pn := ix.pools[pool]
	if pn == nil || pn.gen != gen {
		return
	}
	removedAny := false
	for _, name := range names {
		if i, found := slices.BinarySearch(pn.names, name); found {
			pn.names = slices.Delete(pn.names, i, i+1)
			delete(pn.sources, name)
			removedAny = true
		}
	}
	if removedAny {
		pn.gen++
	}
}

// pageRef is one object selected for a page.
type pageRef struct {
	Pool Pool
	Name string
	Gen  uint64
}

// idPrefix is the common prefix of all IDs of objects of a pool; snapshot
// IDs carry the "snap/" kind segment.
type idPrefixFunc func(pool string) string

// page returns up to limit objects (0 = all) whose ID sorts after token, in
// ID order, plus whether more objects follow. pools must be ordered by
// prefix(pool) so that concatenating the per-pool slices is globally sorted:
// pool names contain no '/', so no pool prefix is a prefix of another.
// When keep is non-nil, candidates are snapshotted under ix.mu and keep runs
// unlocked so remote filesystem metadata reads never block concurrent writes.
func (ix *nameIndex) page(pools []Pool, prefix idPrefixFunc, token string, limit int, now time.Time, keep func(Pool, string) bool) ([]pageRef, bool, error) {
	var out []pageRef
	for _, p := range pools {
		pfx := prefix(p.Name)
		if token != "" && !strings.HasPrefix(token, pfx) && token > pfx {
			continue // every ID of this pool sorts before token
		}
		if err := ix.ensureFresh(p, now); err != nil {
			return nil, false, err
		}
		ix.mu.Lock()
		pn := ix.pools[p.Name]
		if pn == nil {
			ix.mu.Unlock()
			continue
		}
		start := 0
		if token != "" && strings.HasPrefix(token, pfx) {
			rest := token[len(pfx):]
			var found bool
			if start, found = slices.BinarySearch(pn.names, rest); found {
				start++
			}
		}
		gen := pn.gen
		if keep == nil {
			for _, name := range pn.names[start:] {
				if limit > 0 && len(out) == limit {
					ix.mu.Unlock()
					return out, true, nil
				}
				out = append(out, pageRef{Pool: p, Name: name, Gen: gen})
			}
			ix.mu.Unlock()
			continue
		}
		candidates := slices.Clone(pn.names[start:])
		ix.mu.Unlock()

		for _, name := range candidates {
			if !keep(p, name) {
				continue
			}
			if limit > 0 && len(out) == limit {
				return out, true, nil
			}
			out = append(out, pageRef{Pool: p, Name: name, Gen: gen})
		}
	}
	return out, false, nil
}

// source returns the cached source volume of a file snapshot, invoking load
// outside ix.mu on a miss so remote filesystem reads never stall other callers.
func (ix *nameIndex) source(pool, name string, load func() (string, bool)) (string, bool) {
	ix.mu.Lock()
	pn := ix.pools[pool]
	var gen uint64
	if pn != nil {
		gen = pn.gen
		if s, ok := pn.sources[name]; ok {
			ix.mu.Unlock()
			return s, true
		}
	}
	ix.mu.Unlock()

	s, ok := load()
	if ok && pn != nil {
		ix.mu.Lock()
		if cur := ix.pools[pool]; cur == pn && cur.gen == gen {
			cur.sources[name] = s
		}
		ix.mu.Unlock()
	}
	return s, ok
}
