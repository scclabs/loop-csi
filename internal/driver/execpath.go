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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
)

// trustedBinDirs is the fixed search path for external helpers. The process
// PATH is intentionally ignored so a mutated environment cannot redirect
// privileged invocations of mkfs/tune2fs/cryptsetup.
var trustedBinDirs = []string{"/usr/sbin", "/sbin", "/usr/bin", "/bin"}

// cleanExecEnv is the complete environment passed to every helper process.
var cleanExecEnv = []string{"PATH=/usr/sbin:/sbin:/usr/bin:/bin", "LC_ALL=C"}

var trustedBinCache sync.Map // name -> string

// resolveTrustedBinary returns the absolute path of name inside one of
// trustedBinDirs. The binary and its directory must be owned by root and not
// writable by group or others. Results are cached for the process lifetime.
func resolveTrustedBinary(name string) (string, error) {
	if v, ok := trustedBinCache.Load(name); ok {
		return v.(string), nil
	}
	if name == "" || filepath.Base(name) != name {
		return "", fmt.Errorf("invalid helper binary name %q", name)
	}
	var lastErr error
	for _, dir := range trustedBinDirs {
		p := filepath.Join(dir, name)
		if err := checkTrustedFile(dir, p); err != nil {
			lastErr = err
			continue
		}
		// Cache and execute p (e.g. /usr/sbin/mkfs.ext4) rather than realP
		// (/usr/sbin/mke2fs) so multicall binaries inspect the expected argv[0].
		trustedBinCache.Store(name, p)
		return p, nil
	}
	if lastErr == nil {
		lastErr = os.ErrNotExist
	}
	return "", fmt.Errorf("%s: %w (%w)", name, exec.ErrNotFound, lastErr)
}

func checkTrustedFile(dir, p string) error {
	lfi, err := os.Lstat(p)
	if err != nil {
		return err
	}
	if st, ok := lfi.Sys().(*syscall.Stat_t); ok && st.Uid != 0 {
		return fmt.Errorf("%s is not owned by root", p)
	}
	realP, err := filepath.EvalSymlinks(p)
	if err != nil {
		return err
	}
	realDir := filepath.Dir(realP)
	targets := []string{dir, realP}
	if realDir != dir {
		targets = []string{dir, realDir, realP}
	}
	for _, target := range targets {
		// Stat follows symlinks: distro layouts (usrmerge /sbin -> /usr/sbin,
		// multicall /usr/sbin/mkfs.ext4 -> mke2fs) are fine as long as every
		// containing directory and the final binary are root-owned and not
		// group/other writable.
		fi, err := os.Stat(target)
		if err != nil {
			return err
		}
		if fi.Mode().Perm()&0o022 != 0 {
			return fmt.Errorf("%s is group/other writable", target)
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != 0 {
			return fmt.Errorf("%s is not owned by root", target)
		}
		if target == realP && (!fi.Mode().IsRegular() || fi.Mode().Perm()&0o111 == 0) {
			return fmt.Errorf("%s is not an executable file", target)
		}
	}
	return nil
}
