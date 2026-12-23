// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

// Release local bandwidth admission before waiting for a peer.
func (s *Server) walkRangePin(ctx context.Context, v *volume.Volume, pin *volume.PinnedRead, yield func(uint64, []byte) error) error {
	if pin == nil {
		return nil
	}
	buffer := make([]byte, min(pin.Info().Length, 1<<20))
	extents := pin.Extents()
	for len(extents) > 0 {
		extent := extents[0]
		extents = extents[1:]
		if extent.Zero {
			continue
		}
		// A physical allocation boundary is not a logical hole.
		for len(extents) > 0 && !extents[0].Zero && extent.Offset+extent.Length == extents[0].Offset {
			extent.Length += extents[0].Length
			extents = extents[1:]
		}
		for offset, left := extent.Offset, extent.Length; left > 0; {
			if err := ctx.Err(); err != nil {
				return err
			}
			length := min(left, uint64(len(buffer)))
			data := buffer[:length]
			// Batch the network message but yield local admission every 128 KiB.
			for pos := uint64(0); pos < length; {
				end, err := s.beginTransferIO(ctx, v)
				if err != nil {
					return err
				}
				part := data[pos:min(pos+128<<10, length)]
				n, err := pin.ReadAt(part, int64(offset+pos))
				end()
				if err != nil && err != io.EOF {
					return err
				}
				if n != len(part) {
					return io.ErrUnexpectedEOF
				}
				pos += uint64(n)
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
