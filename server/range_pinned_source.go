// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"io"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Chunk boundaries are part of the existing snapshot digest wire contract.
// Callers precharge the bounded scratch and encoded message copies before use.
func (s *Server) walkRangePin(ctx context.Context, v *volume.Volume, pin *volume.PinnedRead, yield func(uint64, []byte) error) error {
	buffer := make([]byte, 1<<20)
	for _, extent := range pin.Extents() {
		if extent.Zero {
			continue
		}
		for offset, left := extent.Offset, extent.Length; left > 0; {
			if err := ctx.Err(); err != nil {
				return err
			}
			length := min(left, uint64(len(buffer)))
			end, err := s.beginTransferIO(ctx, v)
			if err != nil {
				return err
			}
			n, err := pin.ReadAt(buffer[:int(length)], int64(offset))
			end()
			if err != nil && err != io.EOF {
				return err
			}
			if uint64(n) != length {
				return io.ErrUnexpectedEOF
			}
			if err = yield(offset, buffer[:n]); err != nil {
				return err
			}
			offset += length
			left -= length
		}
	}
	return nil
}

func (s *Server) rangePinnedDigest(ctx context.Context, v *volume.Volume, key volume.Key, info volume.Info, pin *volume.PinnedRead) ([32]byte, error) {
	header := client.Encoder{}
	encodeRangeInfo(&header, key, info)
	hash := sha256.New()
	hash.Write(header.B)
	var sum [32]byte
	if pin != nil {
		if err := s.walkRangePin(ctx, v, pin, func(offset uint64, data []byte) error {
			chunk := client.Encoder{}
			chunk.U64(offset)
			chunk.Blob(data)
			_, err := hash.Write(chunk.B)
			return err
		}); err != nil {
			return sum, err
		}
	}
	copy(sum[:], hash.Sum(nil))
	return sum, nil
}
