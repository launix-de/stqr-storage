// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"hash/crc32"
	"io"
	"sort"
)

// A full replacement may retain a prefix of an existing RAW extent. Reclaim
// the unused suffix and recompute only its final, now shorter checksum block.
func (t *transaction) trimRawAllocation(s *dataSpan) error {
	if s.Direct || s.Skip != 0 || s.Length == 0 {
		return ErrCorrupt
	}
	if s.Length < s.Stored {
		start := (s.Length - 1) / BlockSize * BlockSize
		b := make([]byte, s.Length-start)
		if err := t.readBytes(b, s.Location+start); err != nil {
			return err
		}
		crc := checksum(b)
		if s.Length <= BlockSize {
			s.CRC, s.Checksums = crc, 0
		} else {
			var raw [4]byte
			diskOrder.PutUint32(raw[:], crc)
			if err := t.patch(s.Checksums+start/BlockSize*4, raw[:]); err != nil {
				return err
			}
		}
		s.Stored = s.Length
	}
	s.Capacity = s.Stored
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
			if span.Direct {
				var err error
				span, err = t.patchDirectChunk(span, start-span.Offset, stop-start, src)
				if err != nil {
					return err
				}
			} else if err := t.patchRaw(&span, start-span.Offset, stop-start, src); err != nil {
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
	if s.Skip > s.Stored || s.Length > s.Stored-s.Skip {
		return ErrCorrupt
	}
	position := s.Skip + offset
	for length > 0 {
		index, within := position/BlockSize, position%BlockSize
		size := min(uint64(BlockSize), s.Stored-index*BlockSize)
		storedCRC := s.CRC
		if s.Checksums != 0 {
			var b [4]byte
			if err := t.readBytes(b[:], s.Checksums+index*4); err != nil {
				return err
			}
			storedCRC = diskOrder.Uint32(b[:])
		}
		n := min(length, size-within)
		// Only replacement bytes need writable ownership. Hash immutable pages
		// directly from the transaction's current overlay/mmap view, checking
		// the ENTIRE old checksum chunk before publishing any changed page.
		// Reading the input first changes no storage if it fails or old data is
		// corrupt; callers never observe a partially verified replacement.
		replacement := make([]byte, n)
		if _, err := io.ReadFull(src, replacement); err != nil {
			return err
		}
		oldCRC, crc, err := t.patchedRawCRC(s.Location+index*BlockSize, size, within, replacement)
		if err != nil {
			return err
		}
		if oldCRC != storedCRC {
			return ErrCorrupt
		}
		if err := t.patch(s.Location+position, replacement); err != nil {
			return err
		}
		if s.Checksums == 0 {
			s.CRC = crc
		} else {
			var b [4]byte
			diskOrder.PutUint32(b[:], crc)
			if err := t.patch(s.Checksums+index*4, b[:]); err != nil {
				return err
			}
		}
		position += n
		length -= n
	}
	return nil
}

// patchedRawCRC computes old and prospective checksums in one read traversal.
// Each page is borrowed only until the next iteration; no pointer escapes and
// no borrowed bytes are modified. Private transaction pages/spills and published
// deferred/fence overlays retain readOnlyPage's existing precedence. This is a
// checksum observation, not a bypass of corruption checks or an object revision.
func (t *transaction) patchedRawCRC(location, size, within uint64, replacement []byte) (oldCRC, nextCRC uint32, err error) {
	if location > t.v.limit || size > t.v.limit-location || within > size || uint64(len(replacement)) > size-within {
		return 0, 0, ErrCorrupt
	}
	end := within + uint64(len(replacement))
	whole := within == 0 && uint64(len(replacement)) == size
	if whole {
		// The replacement already owns the complete chunk. Hash it once as a
		// contiguous slice while still verifying every old borrowed page.
		nextCRC = checksum(replacement)
	}
	for off := uint64(0); off < size; {
		position := location + off
		page, err := t.readOnlyPage(position / PageSize * PageSize)
		if err != nil {
			return 0, 0, err
		}
		at := position % PageSize
		n := min(size-off, uint64(PageSize)-at)
		data := page[at : at+n]
		oldCRC = crc32.Update(oldCRC, crcTable, data)
		if whole {
			off += n
			continue
		}
		first, last := max(off, within), min(off+n, end)
		if first < last {
			nextCRC = crc32.Update(nextCRC, crcTable, data[:first-off])
			nextCRC = crc32.Update(nextCRC, crcTable, replacement[first-within:last-within])
			nextCRC = crc32.Update(nextCRC, crcTable, data[last-off:])
		} else {
			nextCRC = crc32.Update(nextCRC, crcTable, data)
		}
		off += n
	}
	return oldCRC, nextCRC, nil
}

// Direct chunks occur in older raw volumes. Keep their physical layout and
// checksums while updating only the addressed bytes.
func (t *transaction) patchDirectChunk(s dataSpan, offset, length uint64, src io.Reader) (dataSpan, error) {
	raw, err := t.v.directChunk(s)
	if err != nil {
		return s, err
	}
	if _, err = io.ReadFull(src, raw[s.Skip+offset:s.Skip+offset+length]); err != nil {
		return s, err
	}
	if err = t.patch(s.Location, raw); err != nil {
		return s, err
	}
	s.CRC = checksum(raw)
	s.Checksums = uint64(len(raw))<<32 | uint64(s.CRC)
	return s, nil
}

func (v *Volume) directChunk(s dataSpan) ([]byte, error) {
	length := uint64(s.Checksums >> 32)
	if length == 0 || length > BlockSize || s.Stored != length || s.Skip > length || s.Length > length-s.Skip {
		return nil, ErrCorrupt
	}
	raw := make([]byte, s.Stored)
	if err := v.readBytes(raw, s.Location); err != nil {
		return nil, err
	}
	if checksum(raw) != uint32(s.Checksums) || checksum(raw) != s.CRC {
		return nil, ErrCorrupt
	}
	return raw, nil
}
