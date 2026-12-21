// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

// Chunk boundaries are part of the existing snapshot digest wire contract.
// Callers precharge the bounded scratch and encoded message copies before use.
// Retain the first walk in that same scratch space when the object fits.
// A probe and a subsequent delta send then share one read of the pinned bytes.
func (s *Server) rangeWalker(ctx context.Context, v *volume.Volume, pin *volume.PinnedRead) func(func(uint64, []byte) error) error {
	var buffer []byte
	var cached bool
	return func(yield func(uint64, []byte) error) error {
		if pin == nil {
			return nil
		}
		size := pin.Info().Length
		if buffer == nil {
			buffer = make([]byte, min(size, 1<<20))
		}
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
				if size <= uint64(len(buffer)) {
					data = buffer[offset : offset+length]
				}
				if !cached {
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
				}
				if err := yield(offset, data); err != nil {
					return err
				}
				offset += length
				left -= length
			}
		}
		cached = size <= uint64(len(buffer))
		return nil
	}
}
