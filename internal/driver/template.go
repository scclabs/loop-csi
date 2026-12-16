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
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// maxTemplates bounds the number of template images kept per pool; past it
// new specs are formatted directly.
const maxTemplates = 64

// templateKey names the template for a set of mkfs options. The size is part
// of the key: mkfs derives the group/AG layout from it, and growing a small
// template (XFS in particular) would give large volumes a poor layout.
func templateKey(o CreateImageOptions) string {
	mmp := 0
	if o.MMP {
		mmp = 1
	}
	return fmt.Sprintf("%s-%d-m%d-i%d-mmp%d-v1.img", o.FSType, o.Size, o.ReservedBlocksPct, o.BytesPerInode, mmp)
}

func (c *ControllerServer) templateLock(tpl string) *sync.Mutex {
	v, ok := c.tplLocks.Load(tpl)
	if !ok {
		v, _ = c.tplLocks.LoadOrStore(tpl, &sync.Mutex{})
	}
	return v.(*sync.Mutex)
}

// createFromTemplate creates img as a copy (FICLONE where the pool supports
// it, a sparse data-extent copy otherwise) of a cached, freshly formatted
// template with the same options, then gives it its own UUID before renaming
// into place. First-time creation of each template is serialized per path;
// subsequent clones run in parallel. An error leaves img absent; the caller
// then formats img directly.
func (c *ControllerServer) createFromTemplate(ctx context.Context, img string, opts CreateImageOptions) error {
	if _, err := os.Lstat(img); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s already exists", img)
	}
	root := poolRootFor(c.Pools, img)
	if root == "" {
		return errors.New("image is outside every pool")
	}
	fsType, err := ParseFSType(string(opts.FSType))
	if err != nil {
		return err
	}
	opts.FSType = fsType
	dir := filepath.Join(root, TemplatesDir)
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := ensurePoolPathSafe(root, dir); err != nil {
		return err
	}
	tpl := filepath.Join(dir, templateKey(opts))
	validTpl := func(st os.FileInfo, err error) bool {
		return err == nil && st.Mode().IsRegular() && st.Size() == opts.Size
	}
	if st, err := os.Lstat(tpl); !validTpl(st, err) {
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		mu := c.templateLock(tpl)
		mu.Lock()
		st, err = os.Lstat(tpl)
		if !validTpl(st, err) {
			if err == nil {
				_ = os.Remove(tpl)
				err = os.ErrNotExist
			}
			if errors.Is(err, os.ErrNotExist) {
				if entries, rErr := os.ReadDir(dir); rErr == nil && len(entries) >= maxTemplates {
					mu.Unlock()
					return errors.New("template cache is full")
				}
				if err := createImageWithOptions(ctx, c.runner(), tpl, opts); err != nil {
					mu.Unlock()
					return fmt.Errorf("format template: %w", err)
				}
				err = nil
			}
		}
		mu.Unlock()
		if err != nil {
			return err
		}
	}
	if _, err := copyImageWithHook(ctx, tpl, img, opts.StagingDir, StrategyAuto, 0, func(tmp string) error {
		return regenerateFSUUID(ctx, c.runner(), tmp, fsType)
	}); err != nil {
		return fmt.Errorf("clone template: %w", err)
	}
	return nil
}
