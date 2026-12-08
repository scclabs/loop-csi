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
	"os"
	"path/filepath"
	"testing"
)

func TestCreateVolumeFromTemplate(t *testing.T) {
	e := newEnv(t)
	e.ctrl.ImageTemplates = true
	for _, name := range []string{"pvc-t1", "pvc-t2", "pvc-t3"} {
		if _, err := e.create(name, MinVolumeSize, nil); err != nil {
			t.Fatal(err)
		}
		img := filepath.Join(volumeDir(e.pool, name), ImageName)
		if _, err := readSuperblock(img); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		meta, err := readJSON[volumeMeta](volumeMetaPath(e.pool, name))
		if err != nil {
			t.Fatal(err)
		}
		if meta.CopyMethod != string(CopyTemplate) {
			t.Errorf("%s: CopyMethod = %q, want template", name, meta.CopyMethod)
		}
	}
	if n := e.runner.ran("mkfs.ext4"); n != 1 {
		t.Errorf("mkfs.ext4 ran %d times, want 1 (template only)", n)
	}
	entries, err := os.ReadDir(filepath.Join(e.pool.Path, TemplatesDir))
	if err != nil || len(entries) != 1 {
		t.Fatalf("templates = %v, %v; want one", entries, err)
	}

	// A different size gets its own template.
	if _, err := e.create("pvc-t4", 2*MinVolumeSize, nil); err != nil {
		t.Fatal(err)
	}
	if n := e.runner.ran("mkfs.ext4"); n != 2 {
		t.Errorf("mkfs.ext4 ran %d times, want 2", n)
	}
}

func TestCreateVolumeTemplateFallsBack(t *testing.T) {
	e := newEnv(t)
	e.ctrl.ImageTemplates = true
	// A file where the templates directory should be makes cloning fail.
	if err := os.WriteFile(filepath.Join(e.pool.Path, TemplatesDir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.create("pvc-fb", MinVolumeSize, nil); err != nil {
		t.Fatal(err)
	}
	meta, err := readJSON[volumeMeta](volumeMetaPath(e.pool, "pvc-fb"))
	if err != nil {
		t.Fatal(err)
	}
	if meta.CopyMethod == string(CopyTemplate) {
		t.Error("CopyMethod = template despite an unusable template directory")
	}
}
