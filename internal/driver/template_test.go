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
	"sync"
	"testing"
	"time"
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

type slowMkfsRunner struct {
	inner Runner
	delay time.Duration
}

func (r *slowMkfsRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name == cmdMkfsExt4 && r.delay > 0 {
		time.Sleep(r.delay)
	}
	return r.inner.Run(ctx, name, args...)
}

func TestCreateVolumeFromTemplateConcurrent(t *testing.T) {
	e := newEnv(t)
	e.ctrl.ImageTemplates = true
	e.ctrl.Runner = &slowMkfsRunner{inner: e.runner, delay: 20 * time.Millisecond}

	const workers = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			name := "pvc-tpl-concurrent-" + string(rune('a'+idx))
			_, errs[idx] = e.create(name, MinVolumeSize, nil)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d create: %v", i, errs[i])
		}
		name := "pvc-tpl-concurrent-" + string(rune('a'+i))
		meta, err := readJSON[volumeMeta](volumeMetaPath(e.pool, name))
		if err != nil {
			t.Fatal(err)
		}
		if meta.CopyMethod != string(CopyTemplate) {
			t.Errorf("%s: CopyMethod = %q, want %q", name, meta.CopyMethod, CopyTemplate)
		}
	}
	if n := e.runner.ran(cmdMkfsExt4); n != 1 {
		t.Errorf("mkfs.ext4 ran %d times, want 1 under concurrent template creation", n)
	}
}

type failTuneRunner struct {
	inner Runner
}

func (r *failTuneRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name == cmdTune2fs {
		return nil, errors.New("injected tune2fs failure")
	}
	return r.inner.Run(ctx, name, args...)
}

func TestCreateVolumeFromTemplateUUIDFailureAtomic(t *testing.T) {
	e := newEnv(t)
	e.ctrl.ImageTemplates = true
	e.ctrl.Runner = &failTuneRunner{inner: e.runner}

	dir := volumeDir(e.pool, "pvc-fail-uuid")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	img := filepath.Join(dir, ImageName)
	err := e.ctrl.createFromTemplate(context.Background(), img, CreateImageOptions{
		StagingDir: e.ctrl.stagingFor(img),
		Size:       MinVolumeSize,
		FSType:     FSTypeExt4,
		MMP:        true,
	})
	if err == nil {
		t.Fatal("createFromTemplate succeeded despite tune2fs failure")
	}
	if _, lerr := os.Lstat(img); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("dst image %s exists after failed UUID regeneration (lstat err=%v)", img, lerr)
	}
	if entries, rerr := os.ReadDir(filepath.Join(e.pool.Path, StagingDir)); rerr == nil && len(entries) != 0 {
		t.Fatalf("staging directory still has leftover files: %v", entries)
	}
}
