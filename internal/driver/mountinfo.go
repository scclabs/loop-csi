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
	"bufio"
	"bytes"
	"errors"
	"io"
	"sync"
)

var mountInfoReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, 64*1024)
	},
}

// parseMountInfo returns the state of the last (topmost) mount at path with
// zero heap allocations for non-matching lines.
func parseMountInfo(r io.Reader, path string) (MountState, error) {
	br := mountInfoReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		mountInfoReaderPool.Put(br)
	}()

	var st MountState
	for {
		line, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			rest, readErr := readLongLine(br, line)
			if len(rest) > 0 {
				updateMountStateFromLine(rest, path, &st)
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					return st, nil
				}
				return st, readErr
			}
			continue
		}
		if len(line) > 0 {
			updateMountStateFromLine(line, path, &st)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return st, nil
			}
			return st, err
		}
	}
}

func readLongLine(br *bufio.Reader, prefix []byte) ([]byte, error) {
	buf := make([]byte, len(prefix), len(prefix)*2)
	copy(buf, prefix)
	for {
		frag, err := br.ReadSlice('\n')
		buf = append(buf, frag...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return buf, err
		}
	}
}

func updateMountStateFromLine(line []byte, path string, st *MountState) {
	// Fields: 0:id 1:parent 2:dev 3:root 4:mountPoint 5:mountOpts ... "-" fstype src superOpts
	rest := line
	var f []byte
	for range 4 {
		f, rest = nextSpaceField(rest)
		if len(f) == 0 {
			return
		}
	}
	mountPoint, rest := nextSpaceField(rest)
	if len(mountPoint) == 0 || !matchMountPath(mountPoint, path) {
		return
	}
	mountOpts, rest := nextSpaceField(rest)
	if len(mountOpts) == 0 {
		return
	}
	st.Mounted = true
	st.ReadOnly = hasCommaOpt(mountOpts, "ro")
	if st.ReadOnly {
		return
	}
	// Super options (after " - <fstype> <source> ") carry the ro an ext4
	// errors=remount-ro switched to.
	for {
		tok, next := nextSpaceField(rest)
		if len(tok) == 0 {
			return
		}
		rest = next
		if len(tok) == 1 && tok[0] == '-' {
			_, rest = nextSpaceField(rest) // fstype
			_, rest = nextSpaceField(rest) // source
			superOpts, _ := nextSpaceField(rest)
			if hasCommaOpt(superOpts, "ro") {
				st.ReadOnly = true
			}
			return
		}
	}
}

func nextSpaceField(b []byte) (field, rest []byte) {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t' || b[0] == '\r' || b[0] == '\n') {
		b = b[1:]
	}
	if len(b) == 0 {
		return nil, nil
	}
	if sp := bytes.IndexByte(b, ' '); sp >= 0 {
		// Fast path: standard space-separated /proc/self/mountinfo line.
		if tab := bytes.IndexByte(b[:sp], '\t'); tab < 0 {
			return b[:sp], b[sp:]
		}
	}
	i := 0
	for i < len(b) && b[i] != ' ' && b[i] != '\t' && b[i] != '\r' && b[i] != '\n' {
		i++
	}
	return b[:i], b[i:]
}

func hasCommaOpt(opts []byte, want string) bool {
	for len(opts) > 0 {
		idx := bytes.IndexByte(opts, ',')
		var tok []byte
		if idx < 0 {
			tok = opts
			opts = nil
		} else {
			tok = opts[:idx]
			opts = opts[idx+1:]
		}
		if string(tok) == want {
			return true
		}
	}
	return false
}

func matchMountPath(raw []byte, want string) bool {
	if bytes.IndexByte(raw, '\\') < 0 {
		return string(raw) == want
	}
	var stack [512]byte
	buf := stack[:0]
	if len(raw) > len(stack) {
		buf = make([]byte, 0, len(raw))
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] == '\\' && i+3 < len(raw) {
			if v, ok := parseOctalByte(raw[i+1], raw[i+2], raw[i+3]); ok {
				buf = append(buf, v)
				i += 3
				continue
			}
		}
		buf = append(buf, raw[i])
	}
	return string(buf) == want
}

func parseOctalByte(a, b, c byte) (byte, bool) {
	if a < '0' || a > '3' || b < '0' || b > '7' || c < '0' || c > '7' {
		return 0, false
	}
	return (a-'0')<<6 | (b-'0')<<3 | (c - '0'), true
}
