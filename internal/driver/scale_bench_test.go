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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

const scalePoolName = "scale"

// Scale benchmarks for the v1 engine (docs/implementation-plan.md §8,
// Phase 4): a 10^6-volume index, the node agent with 10^4 active volumes and
// a 10^4-line mount table.

func scaleIndex(b *testing.B, n int) (*nameIndex, Pool) {
	b.Helper()
	pool := Pool{Name: scalePoolName, Path: b.TempDir()}
	ix := newNameIndex(VolumesDir, time.Hour)
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("pvc-%08d", i)
	}
	ix.pools[pool.Name] = &poolNames{names: names, loaded: time.Now(), sources: map[string]string{}}
	return ix, pool
}

// BenchmarkScaleListVolumesPage_1M is one ListVolumes(max_entries=50) page
// in the middle of a 10^6-volume pool: a binary search, no disk reads.
func BenchmarkScaleListVolumesPage_1M(b *testing.B) {
	ix, pool := scaleIndex(b, 1_000_000)
	prefix := func(p string) string { return p + "/" }
	token := pool.Name + "/pvc-00500000"
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		refs, more, err := ix.page([]Pool{pool}, prefix, token, 50, now, nil)
		if err != nil || len(refs) != 50 || !more {
			b.Fatalf("page = %d, %v, %v", len(refs), more, err)
		}
	}
}

// BenchmarkScaleIndexInsert_1M adds and removes one name in a 10^6-name pool.
func BenchmarkScaleIndexInsert_1M(b *testing.B) {
	ix, pool := scaleIndex(b, 1_000_000)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ix.add(pool.Name, "pvc-00500000x")
		ix.remove(pool.Name, "pvc-00500000x")
	}
}

// agentScaleNode is a node with n active read-write volumes in one pool and
// no goroutines: the benchmark drives the agent steps itself.
func agentScaleNode(tb testing.TB, n int) (*NodeServer, map[string]*agentPool, string) {
	tb.Helper()
	root := tb.TempDir()
	pools, _ := NewPools([]Pool{{Name: scalePoolName, Path: root}})
	ns := &NodeServer{NodeID: "node-scale", bootID: "boot", Pools: pools, AllowUnsharedPools: true, Log: logr.Discard(), vols: map[VolumeID]*nodeVolume{}}
	for i := range n {
		name := fmt.Sprintf("pvc-%06d", i)
		img := filepath.Join(volumeDir(Pool{Name: scalePoolName, Path: root}, name), ImageName)
		hb := &heartbeat{done: make(chan struct{}), kick: make(chan struct{}, 1)}
		v := &nodeVolume{Image: img, Lease: img + ".lease", Mode: ModeReadWrite}
		v.heartbeat.Store(hb)
		ns.vols[VolumeID{Pool: scalePoolName, Name: name}] = v
	}
	if err := ensureNodeDirs(root, ns.NodeID); err != nil {
		tb.Fatal(err)
	}
	ap := map[string]*agentPool{}
	ns.rebuildAgentPools(ap)
	return ns, ap, root
}

// BenchmarkScaleNodeAgentTick_10k is one lease-interval tick of the node
// agent (pool view rebuild, one node lease write, one inbox check) with 10^4
// active volumes. Shared-filesystem I/O per tick is one write and one stat
// regardless of the volume count; only the in-memory rebuild scales.
func BenchmarkScaleNodeAgentTick_10k(b *testing.B) {
	ns, ap, _ := agentScaleNode(b, 10_000)
	started := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ns.rebuildAgentPools(ap)
		ns.renewNodeLeases(ap, started, time.Now())
		for _, p := range ap {
			ns.scanInbox(p)
		}
	}
}

// TestScaleNodeAgentWritesOneLeasePerPool checks the idle I/O claim: with
// 1,000 active volumes a renewal writes the node lease and nothing else.
func TestScaleNodeAgentWritesOneLeasePerPool(t *testing.T) {
	ns, ap, root := agentScaleNode(t, 1000)
	ns.renewNodeLeases(ap, time.Now(), time.Now())
	var files []string
	if err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			files = append(files, p)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0] != nodeLeasePath(root, ns.NodeID) {
		t.Fatalf("files written = %v; want only the node lease", files)
	}
	nl, err := readNodeLease(root, ns.NodeID)
	if err != nil || nl == nil || nl.ActiveVolumes != 1000 {
		t.Fatalf("node lease = %+v, %v; want 1000 active volumes", nl, err)
	}
}

// BenchmarkScaleParseMountTable_10kLines is a full mount table reload with
// 10^4 mounts; the cache only pays it after a mount namespace change.
func BenchmarkScaleParseMountTable_10kLines(b *testing.B) {
	var buf bytes.Buffer
	for i := range 10_000 {
		fmt.Fprintf(&buf, "%d 22 7:%d / /var/lib/kubelet/pods/pod-%05d/volumes/kubernetes.io~csi/pvc-%05d/mount rw,noatime shared:5 - ext4 /dev/loop%d rw\n",
			100+i, i%256, i, i, i)
	}
	data := buf.Bytes()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if len(parseMountTable(data)) != 10_000 {
			b.Fatal("short table")
		}
	}
}
