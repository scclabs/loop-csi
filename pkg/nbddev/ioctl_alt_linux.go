//go:build linux && (ppc64 || ppc64le || mips || mipsle || mips64 || mips64le || sparc64)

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

package nbddev

// nbdIoctlNone is _IOC_NONE (1U << 29) on PowerPC/MIPS/SPARC for _IO(0xab, n).
const nbdIoctlNone = 0x20000000
