// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"fmt"
	"io"
	"math"
)

// BlockDeviceArchiveReader/Writer are adapters for a selected device, not a new
// block format. For the native BD catalog the adapter binds Catalog+Metadata.
// The caller holds the format's appropriate read/write lease throughout transfer.
// Helpers keep a1MiB buffer, never alter the selected device identity/size, and
// never Sync. A failed import can leave a partial update; report it and do not
// blindly replay non-idempotent surrounding operations.
type BlockDeviceArchiveReader interface {
	ReadAt(context.Context, []byte, uint64) error
}
type BlockDeviceArchiveWriter interface {
	WriteAt(context.Context, []byte, uint64) error
}

func ExportBlockDeviceRaw(ctx context.Context, source BlockDeviceArchiveReader, size uint64, dst io.Writer) error {
	if source == nil || dst == nil || size > math.MaxInt64 {
		return ErrRange
	}
	buffer := make([]byte, 1<<20)
	for offset := uint64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(uint64(len(buffer)), size-offset)
		if err := source.ReadAt(ctx, buffer[:n], offset); err != nil {
			return err
		}
		written, err := dst.Write(buffer[:n])
		if err != nil {
			return err
		}
		if uint64(written) != n {
			return io.ErrShortWrite
		}
		offset += n
	}
	return nil
}

// ImportBlockDeviceRaw requires exactly size bytes, including zero tails. An
// oversized stream is rejected without growing/renaming the selected device.
// Use a stat-checked local file or known-size source to reject mismatches before
// writing; streamed premature EOF still returns an honest partial-import error.
func ImportBlockDeviceRaw(ctx context.Context, target BlockDeviceArchiveWriter, size uint64, src io.Reader) error {
	if target == nil || src == nil || size > math.MaxInt64 {
		return ErrRange
	}
	buffer := make([]byte, 1<<20)
	for offset := uint64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(uint64(len(buffer)), size-offset)
		got, err := io.ReadFull(src, buffer[:n])
		if err != nil {
			return fmt.Errorf("raw input at byte%d: %w", offset+uint64(got), err)
		}
		if err = target.WriteAt(ctx, buffer[:n], offset); err != nil {
			return err
		}
		offset += n
	}
	var extra [1]byte
	n, err := io.ReadFull(src, extra[:])
	if n != 0 {
		return fmt.Errorf("raw input exceeds device size: %w", ErrRange)
	}
	if err != io.EOF {
		return err
	}
	return ctx.Err()
}
