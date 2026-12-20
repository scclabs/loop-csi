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
	"context"
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func reflink(out, in *os.File) error {
	var err error
	for {
		err = unix.IoctlFileClone(int(out.Fd()), int(in.Fd()))
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unix.EOPNOTSUPP), errors.Is(err, unix.ENOTTY), errors.Is(err, unix.EXDEV),
		errors.Is(err, unix.EINVAL), errors.Is(err, unix.ENOSYS):
		return errReflinkUnsupported
	}
	return err
}

// preallocateFile reserves physical blocks for [off, off+length) on Linux via
// fallocate(2) so thick-provisioned volumes cannot fail with mid-flight ENOSPC.
func preallocateFile(f *os.File, off, length int64) error {
	if length <= 0 {
		return nil
	}
	for {
		err := unix.Fallocate(int(f.Fd()), 0, off, length)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// maxCopyFileRangeChunk caps CopyFileRange transfers so context cancellation
// and rate-limit pacing remain responsive on large extents while allowing
// large multi-block server-side copies (e.g. 4 x 4 MiB GPFS blocks per call).
const maxCopyFileRangeChunk int64 = 16 << 20

// sparseCopyCtx copies only the data extents of in while honoring ctx
// cancellation and optional bandwidth pacing. Extents come from
// SEEK_DATA/SEEK_HOLE and are copied with copy_file_range, which NFS 4.2
// turns into a server-side COPY. Filesystems that implement SEEK_HOLE
// generically report one data extent covering the file; when that disagrees
// with the allocated block count the copy falls back to reading the file and
// skipping zero chunks, so a sparse 50 GiB image never becomes 50 GiB of
// written zeros.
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
	firstHole, err := unix.Seek(int(in.Fd()), 0, unix.SEEK_HOLE)
	holesReal := err == nil && (firstHole < size || st.Blocks*512 >= size/10*9)
	if !holesReal {
		return copyRangeSkippingZerosCtx(ctx, out, in, 0, size, limiter)
	}
	off := int64(0)
	for off < size {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := unix.Seek(int(in.Fd()), off, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			break // only a hole remains
		}
		if err != nil {
			return err
		}
		if data >= size {
			break
		}
		hole, err := unix.Seek(int(in.Fd()), data, unix.SEEK_HOLE)
		if err != nil {
			return err
		}
		hole = min(hole, size)
		if hole <= data {
			return copyRangeSkippingZerosCtx(ctx, out, in, off, size, limiter)
		}
		if err := copyRangeCtx(ctx, out, in, data, hole, limiter); err != nil {
			return err
		}
		off = hole
	}
	return nil
}

func copyRangeCtx(ctx context.Context, out, in *os.File, off, end int64, limiter *copyRateLimiter) error {
	for off < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := min(end-off, maxCopyFileRangeChunk)
		if capBytes := limiter.chunkCap(); capBytes > 0 {
			chunk = min(chunk, capBytes)
		}
		roff, woff := off, off
		n, err := unix.CopyFileRange(int(in.Fd()), &roff, int(out.Fd()), &woff, int(chunk), 0)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if errors.Is(err, unix.EXDEV) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) {
				return copyRangeSkippingZerosCtx(ctx, out, in, off, end, limiter)
			}
			return err
		}
		if n == 0 {
			return copyRangeSkippingZerosCtx(ctx, out, in, off, end, limiter)
		}
		if err := limiter.wait(ctx, int64(n)); err != nil {
			return err
		}
		off += int64(n)
	}
	return nil
}
