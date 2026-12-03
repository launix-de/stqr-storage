// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/binary"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

// The fixed 16-byte wire descriptor may straddle arbitrary CHUNK boundaries.
// Each declared extent claims its final native destination before any body is
// accepted. The parent owns and aborts all children after any malformed frame.
type replicaSnapshotPayload struct {
	reservation        *volume.ImportReservation
	header             [16]byte
	headerUsed         int
	extent             *volume.PayloadReservation
	written, remaining uint64
	failed             error
}

func (s *replicaSnapshotPayload) Write(data []byte) (int, error) {
	if s.failed != nil {
		return 0, s.failed
	}
	total := 0
	for len(data) > 0 {
		if s.extent == nil {
			n := copy(s.header[s.headerUsed:], data)
			s.headerUsed += n
			total += n
			data = data[n:]
			if s.headerUsed != len(s.header) {
				continue
			}
			offset := binary.LittleEndian.Uint64(s.header[:8])
			length := binary.LittleEndian.Uint64(s.header[8:])
			extent, err := s.reservation.BeginExtent(offset, length)
			if err != nil {
				s.failed = err
				return total, err
			}
			s.extent = extent
			s.written = 0
			s.remaining = length
		}
		n := min(uint64(len(data)), s.remaining)
		written, err := s.extent.WriteAt(data[:int(n)], int64(s.written))
		total += written
		data = data[written:]
		s.written += uint64(written)
		s.remaining -= uint64(written)
		if err == nil && uint64(written) != n {
			err = io.ErrShortWrite
		}
		if err != nil {
			s.failed = err
			return total, err
		}
		if s.remaining == 0 {
			s.extent = nil
			s.headerUsed = 0
		}
	}
	return total, nil
}

func (s *replicaSnapshotPayload) Seal() error {
	if s.failed != nil {
		return s.failed
	}
	if s.headerUsed != 0 || s.extent != nil {
		return io.ErrUnexpectedEOF
	}
	return s.reservation.Seal()
}
