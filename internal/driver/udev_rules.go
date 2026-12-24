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
	"slices"
	"strings"
)

// DefaultUdevRulesDir is the runtime host udev rules directory watched by
// systemd-udevd (reloaded automatically on directory mtime change).
const DefaultUdevRulesDir = "/run/udev/rules.d"

func udevRulesFilename(driverName string) string {
	if driverName == "" || driverName == DefaultDriverName {
		return "99-loop-csi.rules"
	}
	var b strings.Builder
	b.Grow(len(driverName))
	for i := range len(driverName) {
		c := driverName[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return "99-loop-csi-" + b.String() + ".rules"
}

func safeUdevMatchValue(v string) bool {
	if v == "" {
		return false
	}
	return !strings.ContainsAny(v, "\n\r\"\\*?[]")
}

// renderUdevRules builds a host udev rules file that disables udev's
// IN_CLOSE_WRITE inotify watch and udisks2 probing for block devices managed
// by loop-csi. Without this rule on Ubuntu/systemd hosts running udisks2,
// ext4 volumes with MMP enabled trigger an infinite feedback loop:
//
//	UDEV change -> udisksd runs `dumpe2fs -h` -> fsync + open(O_RDWR|O_DIRECT)
//	for MMP -> close -> IN_CLOSE_WRITE -> synthetic KERNEL change -> blkid -> repeat.
func renderUdevRules(driverName string, pools Pools) string {
	if driverName == "" {
		driverName = DefaultDriverName
	}
	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	slices.Sort(names)

	var b strings.Builder
	fmt.Fprintf(&b, "# Managed by loop-csi (%s). Do not edit manually.\n", driverName)
	b.WriteString("# Suppress systemd-udevd inotify watch and udisks2 probing on loop-csi\n")
	b.WriteString("# NBD/loop block devices to avoid ext4 MMP dumpe2fs change-event storms.\n")
	for _, name := range names {
		p := pools[name]
		if safeUdevMatchValue(p.Name) {
			fmt.Fprintf(&b,
				"ACTION!=\"remove\", SUBSYSTEM==\"block\", KERNEL==\"nbd*\", ATTR{backend}==\"%s/*\", ENV{UDISKS_IGNORE}=\"1\", OPTIONS:=\"nowatch\"\n",
				p.Name,
			)
		}
		cleanPath := strings.TrimSuffix(filepath.Clean(p.Path), "/")
		if cleanPath != "" && safeUdevMatchValue(cleanPath) {
			fmt.Fprintf(&b,
				"ACTION!=\"remove\", SUBSYSTEM==\"block\", KERNEL==\"loop*\", ATTR{loop/backing_file}==\"%s/*\", ENV{UDISKS_IGNORE}=\"1\", OPTIONS:=\"nowatch\"\n",
				cleanPath,
			)
		}
	}
	return b.String()
}

// syncUdevRules writes loop-csi's runtime udev rules into dir atomically when
// missing or out of date.
func syncUdevRules(dir, driverName string, pools Pools) (changed bool, path string, err error) {
	if dir == "" || len(pools) == 0 {
		return false, "", nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false, "", fmt.Errorf("create udev rules dir %s: %w", dir, err)
	}
	target := filepath.Join(dir, udevRulesFilename(driverName))
	content := []byte(renderUdevRules(driverName, pools))
	if existing, rErr := readFileNoFollow(target); rErr == nil && bytes.Equal(existing, content) {
		return false, target, nil
	}
	if err := writeUdevRulesAtomic(dir, target, content); err != nil {
		return false, target, err
	}
	return true, target, nil
}

func writeUdevRulesAtomic(dir, target string, content []byte) error {
	f, err := os.CreateTemp(dir, ".99-loop-csi-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		return err
	}
	ok = true
	return nil
}
