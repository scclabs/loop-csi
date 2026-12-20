//go:build !linux && !darwin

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
	"os"
)

func reflink(_, _ *os.File) error { return errReflinkUnsupported }

func preallocateFile(f *os.File, off, length int64) error {
	if length <= 0 {
		return nil
	}
	return f.Truncate(off + length)
}

func sparseCopyCtx(ctx context.Context, out, in *os.File, rateLimitBytesPerSec int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	st, err := in.Stat()
	if err != nil {
		return err
	}
	if err := out.Truncate(st.Size()); err != nil {
		return err
	}
	return copyRangeSkippingZerosCtx(ctx, out, in, 0, st.Size(), newCopyRateLimiter(rateLimitBytesPerSec))
}
