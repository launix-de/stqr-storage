// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

// Chunk boundaries are part of the existing snapshot digest wire contract.
// Callers precharge the bounded scratch and encoded message copies before use.
func (s *Server) walkRangePin(ctx context.Context, v *volume.Volume, pin *volume.PinnedRead, yield func(uint64, []byte) error) error {
	if pin == nil {
		return nil
	}
	buffer := make([]byte, min(pin.Info().Length, 1<<20))
	for _, extent := range pin.Extents() {
		if extent.Zero {
			continue
		}
		for offset, left := extent.Offset, extent.Length; left > 0; {
			if err := ctx.Err(); err != nil {
				return err
			}
			length := min(left, uint64(len(buffer)))
			data := buffer[:length]
			end, err := s.beginTransferIO(ctx, v)
			if err != nil {
				return err
			}
			n, err := pin.ReadAt(data, int64(offset))
			end()
			if err != nil && err != io.EOF {
				return err
			}
			if uint64(n) != length {
				return io.ErrUnexpectedEOF
			}
			if err := yield(offset, data); err != nil {
				return err
			}
			offset += length
			left -= length
		}
	}
	return nil
}
