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

package loopdev

import "testing"

func TestKernelAtLeast(t *testing.T) {
	for _, tc := range []struct {
		rel  string
		want bool
	}{
		{"5.15.0-91-generic", true},
		{"5.8.0", true},
		{"5.7.19", false},
		{"4.19.0", false},
		{"6.1", true},
		{"6", true},
		{"5", false},
		{"", false},
		{"abc", false},
	} {
		if got := kernelAtLeast(tc.rel, 5, 8); got != tc.want {
			t.Errorf("kernelAtLeast(%q) = %v, want %v", tc.rel, got, tc.want)
		}
	}
}
