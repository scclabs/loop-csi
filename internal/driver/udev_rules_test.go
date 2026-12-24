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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"
)

func TestRenderAndSyncUdevRules(t *testing.T) {
	pools, err := NewPools([]Pool{
		{Name: "vast", Path: "/mnt/vast/loop-csi/"},
		{Name: "alpha", Path: "/fs1/dev1/loop-csi"},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	changed, target, err := syncUdevRules(dir, DefaultDriverName, pools)
	if err != nil {
		t.Fatalf("syncUdevRules first call failed: %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true on initial write")
	}
	wantPath := filepath.Join(dir, "99-loop-csi.rules")
	if target != wantPath {
		t.Fatalf("target = %q, want %q", target, wantPath)
	}

	raw, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read rules file: %v", err)
	}
	text := string(raw)
	alphaNBD := `ACTION!="remove", SUBSYSTEM=="block", KERNEL=="nbd*", ATTR{backend}=="alpha/*", ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"`
	alphaLoop := `ACTION!="remove", SUBSYSTEM=="block", KERNEL=="loop*", ATTR{loop/backing_file}=="/fs1/dev1/loop-csi/*", ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"`
	vastNBD := `ACTION!="remove", SUBSYSTEM=="block", KERNEL=="nbd*", ATTR{backend}=="vast/*", ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"`
	vastLoop := `ACTION!="remove", SUBSYSTEM=="block", KERNEL=="loop*", ATTR{loop/backing_file}=="/mnt/vast/loop-csi/*", ENV{UDISKS_IGNORE}="1", OPTIONS:="nowatch"`
	for _, want := range []string{alphaNBD, alphaLoop, vastNBD, vastLoop} {
		if !strings.Contains(text, want) {
			t.Errorf("rules missing line %q\ngot:\n%s", want, text)
		}
	}
	if strings.Index(text, alphaNBD) > strings.Index(text, vastNBD) {
		t.Errorf("expected rules sorted deterministically by pool name:\n%s", text)
	}

	// Second call with identical pools must be a no-op (changed=false).
	changed, _, err = syncUdevRules(dir, DefaultDriverName, pools)
	if err != nil {
		t.Fatalf("syncUdevRules second call failed: %v", err)
	}
	if changed {
		t.Fatal("expected changed=false when rules are already up to date")
	}

	// Adding a pool updates the file atomically (changed=true).
	pools["ceph"] = Pool{Name: "ceph", Path: "/mnt/ceph/loop"}
	changed, _, err = syncUdevRules(dir, DefaultDriverName, pools)
	if err != nil {
		t.Fatalf("syncUdevRules third call failed: %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true after adding a pool")
	}

	// Custom driver names get distinct rule filenames.
	if got := udevRulesFilename("custom.csi.example.com"); got != "99-loop-csi-custom.csi.example.com.rules" {
		t.Fatalf("udevRulesFilename custom = %q", got)
	}

	// Unsafe characters in pool path are skipped rather than injecting udev syntax.
	unsafePools := Pools{"ok": {Name: "ok", Path: "/mnt/bad\"path*\ninjected"}}
	rendered := renderUdevRules(DefaultDriverName, unsafePools)
	if strings.Contains(rendered, "injected") || strings.Contains(rendered, "loop/backing_file") {
		t.Fatalf("unsafe pool path was not skipped:\n%s", rendered)
	}
}

func TestNodeStartSyncsUdevRules(t *testing.T) {
	poolDir := t.TempDir()
	pools, err := NewPools([]Pool{{Name: testPoolShared, Path: poolDir}})
	if err != nil {
		t.Fatal(err)
	}
	udevDir := t.TempDir()
	node := &NodeServer{
		NodeID:             testNodeA,
		DriverName:         DefaultDriverName,
		Pools:              pools,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		UdevRulesDir:       udevDir,
		Host:               newFakeHost(),
		Runner:             &fakeRunner{t: t},
		Log:                logr.Discard(),
		AllowUnsharedPools: true,
	}
	if err := node.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer node.Close()

	rulesFile := filepath.Join(udevDir, "99-loop-csi.rules")
	b, err := os.ReadFile(rulesFile)
	if err != nil {
		t.Fatalf("expected udev rules file %s: %v", rulesFile, err)
	}
	if !strings.Contains(string(b), `ATTR{backend}=="shared/*"`) {
		t.Fatalf("unexpected udev rules contents:\n%s", string(b))
	}
}
