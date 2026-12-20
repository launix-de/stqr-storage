// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"io"
	"sort"
)

// Retire any legacy checksum allocation through releaseUnsharedData.
func (t *transaction) trimRawAllocation(s *dataSpan) error {
	if s.Direct || s.Skip != 0 || s.Length == 0 || s.Length > s.Stored {
		return ErrCorrupt
	}
	s.Stored, s.Capacity, s.Checksums = s.Length, s.Length, 0
	return nil
}

// writeRange changes only addressed bytes/chunks. The volume write handle keeps
// readers out; redo, rather than retained object versions, makes publication atomic.
func (t *transaction) writeRange(o *object, offset, length uint64, src io.Reader) error {
	end := offset + length
	cursor := offset
	next := make([]dataSpan, 0, len(o.Spans)+1)
	addGap := func(until uint64) error {
		if until <= cursor {
			return nil
		}
		spans, err := t.storePacked([]payloadPiece{{cursor, until - cursor, src}})
		if err != nil {
			return err
		}
		next = append(next, spans...)
		cursor = until
		return nil
	}
	for _, span := range o.Spans {
		start, stop := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if length > 0 && start < stop {
			if err := addGap(start); err != nil {
				return err
			}
			if err := t.patchRaw(&span, start-span.Offset, stop-start, src); err != nil {
				return err
			}
			cursor = stop
		}
		next = append(next, span)
	}
	if err := addGap(end); err != nil {
		return err
	}
	sort.Slice(next, func(i, j int) bool { return next[i].Offset < next[j].Offset })
	o.Spans = next
	o.Segmented = o.Segmented || len(next) > 1
	// A sparse write may add spans. saveObject updates the segment directory.
	o.dirtyFrom = -1
	return nil
}

func (t *transaction) patchRaw(s *dataSpan, offset, length uint64, src io.Reader) error {
	if !s.validPayload(t.v.limit) || offset > s.Length || length > s.Length-offset {
		return ErrCorrupt
	}
	buf := make([]byte, min(length, uint64(BlockSize)))
	for length > 0 {
		n := min(length, uint64(len(buf)))
		if _, err := io.ReadFull(src, buf[:n]); err != nil {
			return err
		}
		if err := t.patch(s.Location+s.Skip+offset, buf[:n]); err != nil {
			return err
		}
		offset += n
		length -= n
	}
	return nil
}
