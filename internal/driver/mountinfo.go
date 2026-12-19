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
)

// mountLineState parses one mountinfo line into its (still escaped) mount
// point and state.
func mountLineState(line []byte) (mountPoint []byte, st MountState, ok bool) {
	// Fields: 0:id 1:parent 2:dev 3:root 4:mountPoint 5:mountOpts ... "-" fstype src superOpts
	rest := line
	var f []byte
	for range 4 {
		f, rest = nextSpaceField(rest)
		if len(f) == 0 {
			return nil, st, false
		}
	}
	mountPoint, rest = nextSpaceField(rest)
	if len(mountPoint) == 0 {
		return nil, st, false
	}
	mountOpts, rest := nextSpaceField(rest)
	if len(mountOpts) == 0 {
		return nil, st, false
	}
	st.Mounted = true
	st.ReadOnly = hasCommaOpt(mountOpts, "ro")
	if st.ReadOnly {
		return mountPoint, st, true
	}
	// Super options (after " - <fstype> <source> ") carry the ro an ext4
	// errors=remount-ro switched to.
	for {
		tok, next := nextSpaceField(rest)
		if len(tok) == 0 {
			return mountPoint, st, true
		}
		rest = next
		if len(tok) == 1 && tok[0] == '-' {
			_, rest = nextSpaceField(rest) // fstype
			// In /proc/self/mountinfo, mount_source may be empty (" - tmpfs  ro,..."),
			// so take the final whitespace-delimited token as superOpts.
			var superOpts []byte
			for {
				field, after := nextSpaceField(rest)
				if len(field) == 0 {
					break
				}
				superOpts = field
				rest = after
			}
			if hasCommaOpt(superOpts, "ro") || hasCommaOpt(superOpts, "emergency_ro") {
				st.ReadOnly = true
			}
			return mountPoint, st, true
		}
	}
}

// unescapeMountPath decodes the octal escapes (\040 etc.) of a mount point.
func unescapeMountPath(raw []byte) string {
	if bytes.IndexByte(raw, '\\') < 0 {
		return string(raw)
	}
	buf := make([]byte, 0, len(raw))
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
	return string(buf)
}

// parseMountTable indexes every mount point of a mountinfo stream; the last
// (topmost) mount at a path wins.
func parseMountTable(data []byte) map[string]MountState {
	table := make(map[string]MountState, bytes.Count(data, []byte{'\n'}))
	for len(data) > 0 {
		line := data
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			line, data = data[:i], data[i+1:]
		} else {
			data = nil
		}
		if mp, st, ok := mountLineState(line); ok {
			table[unescapeMountPath(mp)] = st
		}
	}
	return table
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

func parseOctalByte(a, b, c byte) (byte, bool) {
	if a < '0' || a > '3' || b < '0' || b > '7' || c < '0' || c > '7' {
		return 0, false
	}
	return (a-'0')<<6 | (b-'0')<<3 | (c - '0'), true
}
