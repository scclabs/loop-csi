//go:build linux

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
	"io"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// NewCryptManager returns a LUKS2 CryptManager backed by cryptsetup on Linux.
func NewCryptManager() CryptManager {
	return NewCryptManagerForDriver("")
}

// NewCryptManagerForDriver returns a LUKS2 CryptManager whose mapper names are
// isolated per non-default CSI driver name.
func NewCryptManagerForDriver(driverName string) CryptManager {
	return cryptManager{
		driverName: driverName,
		runner:     execCryptRunner{},
		mapperDir:  devMapperDir,
	}
}

func readBlockSectorsMatchingRdev(devPath string, maj, min uint32) (uint64, bool) {
	if !isManagedBlockDevicePath(devPath) {
		return 0, false
	}
	f, err := os.OpenFile(devPath, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return 0, false
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK || unix.Major(st.Rdev) != maj || unix.Minor(st.Rdev) != min {
		return 0, false
	}
	sz, err := f.Seek(0, io.SeekEnd)
	if err != nil || sz < 0 {
		return 0, false
	}
	return uint64(sz / 512), true
}

func readBlockSectorsByMajMin(maj, min uint32) (uint64, bool) {
	var prefix string
	switch maj {
	case 7:
		prefix = "loop"
	case 43:
		prefix = "nbd"
	default:
		return 0, false
	}
	direct := "/dev/" + prefix + strconv.FormatUint(uint64(min), 10)
	if sectors, ok := readBlockSectorsMatchingRdev(direct, maj, min); ok {
		return sectors, true
	}
	// When max_part > 0, minor numbers stride by part_shift (e.g. /dev/nbd1
	// has minor 16). Scan /dev/<prefix>* and match the exact major:minor rdev.
	entries, err := os.ReadDir("/dev")
	if err != nil {
		return 0, false
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if sectors, ok := readBlockSectorsMatchingRdev("/dev/"+name, maj, min); ok {
			return sectors, true
		}
	}
	return 0, false
}
