//go:build darwin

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

	"golang.org/x/sys/unix"
)

const (
	darwinSeekHole = 3
	darwinSeekData = 4
)

func reflink(_, _ *os.File) error { return errReflinkUnsupported }

func preallocateFile(f *os.File, off, length int64) error {
	if length <= 0 {
		return nil
	}
	target := off + length
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if delta := target - st.Size(); delta > 0 {
		store := &unix.Fstore_t{
			Flags:   unix.F_ALLOCATEALL,
			Posmode: unix.F_PEOFPOSMODE,
			Offset:  0,
			Length:  delta,
		}
		if err := unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, store); err != nil && !errors.Is(err, unix.ENOTSUP) && !errors.Is(err, unix.EINVAL) {
			return err
		}
		return f.Truncate(target)
	}
	return nil
}

func sparseCopyCtx(ctx context.Context, out, in *os.File, rateLimitBytesPerSec int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(in.Fd()), &st); err != nil {
		return err
	}
	size := st.Size
	if err := out.Truncate(size); err != nil {
		return err
	}
	limiter := newCopyRateLimiter(rateLimitBytesPerSec)
	firstHole, err := unix.Seek(int(in.Fd()), 0, darwinSeekHole)
	if err != nil || (firstHole >= size && st.Blocks*512 < size/10*9) {
		return copyRangeSkippingZerosCtx(ctx, out, in, 0, size, limiter)
	}
	off := int64(0)
	for off < size {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := unix.Seek(int(in.Fd()), off, darwinSeekData)
		if errors.Is(err, unix.ENXIO) {
			break
		}
		if err != nil {
			return err
		}
		if data >= size {
			break
		}
		hole, err := unix.Seek(int(in.Fd()), data, darwinSeekHole)
		if err != nil {
			return err
		}
		hole = min(hole, size)
		if hole <= data {
			return copyRangeSkippingZerosCtx(ctx, out, in, off, size, limiter)
		}
		if err := copyRangeSkippingZerosCtx(ctx, out, in, data, hole, limiter); err != nil {
			return err
		}
		off = hole
	}
	return nil
}
