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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testOpsPoolName   = "shared"
	testOpsBrokenPool = "broken"
	testOpsVolName    = "pvc-1"
	testOpsVol2Name   = "pvc-2"
)

func writeFileWithAge(t *testing.T, path string, data []byte, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func TestCleanPoolTempFiles(t *testing.T) {
	poolDir := t.TempDir()
	pool := Pool{Name: testOpsPoolName, Path: poolDir}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	minAge := time.Hour
	oldTime := now.Add(-2 * time.Hour)
	exactCutoff := now.Add(-minAge)
	freshTime := now.Add(-30 * time.Minute)

	volDir := filepath.Join(poolDir, testOpsVolName)
	skipVolDir := filepath.Join(poolDir, "pvc-skip")
	snapDir := filepath.Join(poolDir, SnapshotsDir, "snap-1")
	ephemDir := filepath.Join(poolDir, ephemeralDirName, "ephem-1")

	staleCreating := filepath.Join(volDir, ".disk.img.creating-old")
	staleCopying := filepath.Join(snapDir, ".disk.img.copying-old")
	staleTmp := filepath.Join(ephemDir, ".attrs.json.tmp-old")
	cutoffTmp := filepath.Join(volDir, ".disk.img.lease.tmp-cutoff")
	freshCreating := filepath.Join(volDir, ".disk.img.creating-fresh")
	skippedCreating := filepath.Join(skipVolDir, ".disk.img.creating-skip")
	realImage := filepath.Join(volDir, ImageName)
	realMeta := filepath.Join(volDir, VolumeMetaName)
	dotNoPrefixTmp := filepath.Join(volDir, ".tmp-keep")

	for _, p := range []string{staleCreating, staleCopying, staleTmp, cutoffTmp, skippedCreating} {
		writeFileWithAge(t, p, []byte("tmp"), oldTime)
	}
	// Exact minAge boundary should be removed (now.Sub(modTime) >= minAge).
	if err := os.Chtimes(cutoffTmp, exactCutoff, exactCutoff); err != nil {
		t.Fatal(err)
	}
	writeFileWithAge(t, freshCreating, []byte("fresh"), freshTime)
	writeFileWithAge(t, realImage, []byte("img"), oldTime)
	writeFileWithAge(t, realMeta, []byte("{}"), oldTime)
	writeFileWithAge(t, dotNoPrefixTmp, []byte("keep"), oldTime)

	// Symlink temp file and symlink volume dir pointing outside the pool must never be removed or traversed.
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, ".disk.img.creating-outside")
	writeFileWithAge(t, outsideFile, []byte("outside"), oldTime)
	symTemp := filepath.Join(volDir, ".disk.img.creating-sym")
	if err := os.Symlink(outsideFile, symTemp); err != nil {
		t.Fatal(err)
	}
	symVol := filepath.Join(poolDir, "pvc-symlink")
	if err := os.Symlink(outsideDir, symVol); err != nil {
		t.Fatal(err)
	}

	removed, err := CleanPoolTempFiles(pool, minAge, now, func(name string) bool {
		return name == "pvc-skip"
	})
	if err != nil {
		t.Fatalf("CleanPoolTempFiles: %v", err)
	}
	if removed != 4 {
		t.Fatalf("removed = %d, want 4", removed)
	}

	for _, gone := range []string{staleCreating, staleCopying, staleTmp, cutoffTmp} {
		if _, statErr := os.Stat(gone); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("expected %s to be removed, stat err = %v", gone, statErr)
		}
	}
	for _, kept := range []string{freshCreating, skippedCreating, realImage, realMeta, dotNoPrefixTmp, symTemp, outsideFile} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Errorf("expected %s to be kept, lstat err = %v", kept, statErr)
		}
	}

	// Second pass with nil skipDir and zero minAge cleans remaining skipped/fresh temp files.
	removed2, err := CleanPoolTempFiles(pool, 0, now, nil)
	if err != nil {
		t.Fatalf("CleanPoolTempFiles(second): %v", err)
	}
	if removed2 != 2 {
		t.Fatalf("removed2 = %d, want 2", removed2)
	}
}

func setupInspectTestPools(t *testing.T, now time.Time) Pools {
	t.Helper()
	poolDir := t.TempDir()
	missingDir := filepath.Join(t.TempDir(), "missing")
	pools, err := NewPools([]Pool{
		{Name: testOpsPoolName, Path: poolDir},
		{Name: testOpsBrokenPool, Path: missingDir},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Volume 1: sparse image with exclusive lock, fresh lease, freeze req+ack, and temp file.
	v1Dir := filepath.Join(poolDir, testOpsVolName)
	if err := os.MkdirAll(v1Dir, 0o750); err != nil {
		t.Fatal(err)
	}
	v1Img := filepath.Join(v1Dir, ImageName)
	f1, err := os.OpenFile(v1Img, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f1.Close() })
	if err := f1.Truncate(10 << 20); err != nil {
		t.Fatal(err)
	}
	if _, err := f1.WriteAt([]byte("hello"), 0); err != nil {
		t.Fatal(err)
	}
	if err := lockFile(f1, true); err != nil {
		t.Fatal(err)
	}

	if err := writeLease(filepath.Join(v1Dir, LeaseName), &Lease{
		Node:      testNodeA,
		VolumeID:  testOpsPoolName + "/" + testOpsVolName,
		Acquired:  now.Add(-time.Minute),
		Heartbeat: now.Add(-10 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(freezeReqPath(v1Dir), []byte(`{"id":"1"}`)); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(freezeAckPath(v1Dir), []byte(`{"id":"1","node":"node-a"}`)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(v1Dir, ".disk.img.copying-123"), []byte("tmp"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Volume 2: unlocked image with stale lease.
	v2Dir := filepath.Join(poolDir, testOpsVol2Name)
	if err := os.MkdirAll(v2Dir, 0o750); err != nil {
		t.Fatal(err)
	}
	v2Img := filepath.Join(v2Dir, ImageName)
	if err := os.WriteFile(v2Img, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeLease(filepath.Join(v2Dir, LeaseName), &Lease{
		Node:      "node-b",
		VolumeID:  testOpsPoolName + "/" + testOpsVol2Name,
		Acquired:  now.Add(-time.Hour),
		Heartbeat: now.Add(-2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	// Hidden dir (.snapshots) and empty lost+found must be ignored as volumes.
	if err := os.MkdirAll(filepath.Join(poolDir, SnapshotsDir, "s1"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(poolDir, "lost+found"), 0o750); err != nil {
		t.Fatal(err)
	}
	return pools
}

func TestInspectPools(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	pools := setupInspectTestPools(t, now)

	reports, err := InspectPools(pools, 45*time.Second, true, now)
	if err != nil {
		t.Fatalf("InspectPools: %v", err)
	}
	if len(reports) != 2 {
		t.Fatalf("len(reports) = %d, want 2", len(reports))
	}

	// Sorted alphabetically: "broken", then "shared".
	broken := reports[0]
	if broken.Pool != testOpsBrokenPool || broken.Usable || broken.Error == "" {
		t.Fatalf("broken report = %+v", broken)
	}
	shared := reports[1]
	if shared.Pool != testOpsPoolName || !shared.Usable || shared.Error != "" || shared.TotalBytes <= 0 {
		t.Fatalf("shared report = %+v", shared)
	}
	if len(shared.Volumes) != 2 {
		t.Fatalf("len(shared.Volumes) = %d, want 2 (%+v)", len(shared.Volumes), shared.Volumes)
	}

	v1 := shared.Volumes[0]
	if v1.Name != testOpsVolName || v1.LogicalBytes != 10<<20 || v1.LockState != lockStateExcl ||
		v1.Lease == nil || v1.Lease.Node != testNodeA || !v1.LeaseFresh ||
		!v1.HasFreezeReq || !v1.HasFreezeAck || !slices.Equal(v1.TempFiles, []string{".disk.img.copying-123"}) {
		t.Fatalf("v1 report = %+v", v1)
	}
	if v1.SparsityPct <= 0 || v1.SparsityPct > 100 {
		t.Errorf("unexpected v1 SparsityPct = %v", v1.SparsityPct)
	}

	v2 := shared.Volumes[1]
	if v2.Name != testOpsVol2Name || v2.LockState != inspectNone || v2.Lease == nil || v2.LeaseFresh || v2.HasFreezeReq || v2.HasFreezeAck {
		t.Fatalf("v2 report = %+v", v2)
	}
}

func TestInspectFormatters(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	pools := setupInspectTestPools(t, now)
	reports, err := InspectPools(pools, 45*time.Second, true, now)
	if err != nil {
		t.Fatalf("InspectPools: %v", err)
	}

	var tableBuf bytes.Buffer
	if err := FormatInspectTable(&tableBuf, reports); err != nil {
		t.Fatalf("FormatInspectTable: %v", err)
	}
	tableOut := tableBuf.String()
	for _, wantSubstr := range []string{"POOL", "VOLUME", "shared/pvc-1", "shared/pvc-2", lockStateExcl, "req+ack", testOpsBrokenPool} {
		if !strings.Contains(tableOut, wantSubstr) {
			t.Errorf("table output missing %q:\n%s", wantSubstr, tableOut)
		}
	}

	var jsonBuf bytes.Buffer
	if err := FormatInspectJSON(&jsonBuf, reports); err != nil {
		t.Fatalf("FormatInspectJSON: %v", err)
	}
	var decoded []PoolReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal JSON output: %v\n%s", err, jsonBuf.String())
	}
	if len(decoded) != 2 || len(decoded[1].Volumes) != 2 || decoded[1].Volumes[0].VolumeID != "shared/pvc-1" {
		t.Fatalf("decoded JSON = %+v", decoded)
	}

	// Nil reports serialize to [] rather than null.
	var emptyJSON bytes.Buffer
	if err := FormatInspectJSON(&emptyJSON, nil); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(emptyJSON.String()) != "[]" {
		t.Errorf("FormatInspectJSON(nil) = %q, want []", emptyJSON.String())
	}
}
