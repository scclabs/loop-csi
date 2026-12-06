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
	"sync"
	"unsafe"
)

const (
	// lockStripes is a power-of-two stripe count so 100+ concurrent volume
	// operations do not contend on a single global map mutex.
	lockStripes = 256
	cacheLine   = 128
)

type paddedMutex struct {
	mu sync.Mutex
	_  [cacheLine - unsafe.Sizeof(sync.Mutex{})%cacheLine]byte
}

// stripedMutex serializes operations per volume/snapshot key with zero heap
// allocations and cache-line-padded stripes.
type stripedMutex struct {
	stripes [lockStripes]paddedMutex
}

func stripeIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := range len(key) {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (lockStripes - 1)
}

func stripeIndexVol(id VolumeID) uint32 {
	var h uint32 = 2166136261
	for i := range len(id.Pool) {
		h ^= uint32(id.Pool[i])
		h *= 16777619
	}
	h ^= '/'
	h *= 16777619
	for i := range len(id.Name) {
		h ^= uint32(id.Name[i])
		h *= 16777619
	}
	return h & (lockStripes - 1)
}

func (m *stripedMutex) lock(key string) uint32 {
	idx := stripeIndex(key)
	m.stripes[idx].mu.Lock()
	return idx
}

func (m *stripedMutex) lockVol(id VolumeID) uint32 {
	idx := stripeIndexVol(id)
	m.stripes[idx].mu.Lock()
	return idx
}

func (m *stripedMutex) unlock(idx uint32) {
	m.stripes[idx].mu.Unlock()
}

// lock2 acquires two stripe locks in canonical index order to prevent AB-BA
// deadlocks and self-deadlocks on stripe collisions.
func (m *stripedMutex) lock2(k1, k2 string) (uint32, uint32, bool) {
	i1, i2 := stripeIndex(k1), stripeIndex(k2)
	if i1 == i2 {
		m.stripes[i1].mu.Lock()
		return i1, 0, false
	}
	if i1 > i2 {
		i1, i2 = i2, i1
	}
	m.stripes[i1].mu.Lock()
	m.stripes[i2].mu.Lock()
	return i1, i2, true
}

func (m *stripedMutex) unlock2(i1, i2 uint32, two bool) {
	if two {
		m.stripes[i2].mu.Unlock()
	}
	m.stripes[i1].mu.Unlock()
}
