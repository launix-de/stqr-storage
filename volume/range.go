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
	if s.Codec != Raw || s.Direct || s.Skip != 0 || s.Length == 0 {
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
func (t *transaction) writeRange(o *object, offset, length uint64, src io.Reader, codec Compression) error {
	end := offset + length
	cursor := offset
	next := make([]dataSpan, 0, len(o.Spans)+1)
	addGap := func(until uint64) error {
		if until <= cursor {
			return nil
		}
		spans, err := t.storePacked([]payloadPiece{{cursor, until - cursor, src}}, codec)
		if err != nil {
			return err
		}
		next = append(next, spans...)
		cursor = until
		return nil
	}
	for _, original := range o.Spans {
		spans := []dataSpan{original}
		if length > 0 && original.Offset < end && offset < original.Offset+original.Length && original.Codec != Raw && !original.Direct {
			var err error
			spans, err = t.unpackChunks(original)
			if err != nil {
				return err
			}
		}
		for _, s := range spans {
			start, stop := max(offset, s.Offset), min(end, s.Offset+s.Length)
			if length > 0 && start < stop {
				if err := addGap(start); err != nil {
					return err
				}
				var err error
				if s.Direct {
					s, err = t.patchChunk(s, start-s.Offset, stop-start, src, codec)
				} else {
					err = t.patchRaw(&s, start-s.Offset, stop-start, src)
				}
				if err != nil {
					return err
				}
				cursor = stop
			}
			next = append(next, s)
		}
	}
	if err := addGap(end); err != nil {
		return err
	}
	sort.Slice(next, func(i, j int) bool { return next[i].Offset < next[j].Offset })
	o.Spans = next
	o.Segmented = o.Segmented || len(next) > 1
	// A compressed span may expand into independently owned chunks, or a sparse
	// write may add spans. saveObject updates/relinks the packed segment directory.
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

// unpackChunks retains encoded payload addresses. The caller retires the old
// table and padding by subtracting the final allocation union exactly once.
func (t *transaction) unpackChunks(s dataSpan) ([]dataSpan, error) {
	if s.Stored < 8 {
		return nil, ErrCorrupt
	}
	var head [8]byte
	if err := t.readBytes(head[:], s.Location); err != nil {
		return nil, err
	}
	count := diskOrder.Uint64(head[:])
	if count == 0 || count > (s.Stored-8)/32 || count != (s.Skip+s.Length+BlockSize-1)/BlockSize {
		return nil, ErrCorrupt
	}
	previous := uint64(8) + count*32
	out := make([]dataSpan, 0, count)
	for i := uint64(0); i < count; i++ {
		var b [32]byte
		if err := t.readBytes(b[:], s.Location+8+i*32); err != nil {
			return nil, err
		}
		off, n, decoded := diskOrder.Uint64(b[:]), uint64(diskOrder.Uint32(b[8:])), uint64(diskOrder.Uint32(b[12:]))
		actual := Compression(b[24])
		if off < previous || off > s.Stored || n == 0 || n > s.Stored-off || n > BlockSize || decoded == 0 || decoded > BlockSize || !actual.valid() {
			return nil, ErrCorrupt
		}
		// Packed compressed objects have no sliced/shared allocation owners.
		if s.Skip != 0 || decoded != min(uint64(BlockSize), s.Length-i*BlockSize) {
			return nil, ErrCorrupt
		}
		out = append(out, dataSpan{Offset: s.Offset + i*BlockSize, Length: decoded, Location: s.Location + off, Stored: n, Capacity: n, Codec: actual, CRC: diskOrder.Uint32(b[16:]), Checksums: decoded<<32 | uint64(diskOrder.Uint32(b[20:])), Direct: true})
		previous = off + n
	}
	return out, nil
}
func (t *transaction) patchChunk(s dataSpan, offset, length uint64, src io.Reader, codec Compression) (dataSpan, error) {
	raw, err := t.v.directChunk(s)
	if err != nil {
		return s, err
	}
	if _, err = io.ReadFull(src, raw[s.Skip+offset:s.Skip+offset+length]); err != nil {
		return s, err
	}
	encoded, err := compressBlock(codec, raw)
	if err != nil {
		return s, err
	}
	actual := codec
	if len(encoded) >= len(raw) {
		encoded = raw
		actual = Raw
	}
	n := uint64(len(encoded))
	if n <= s.Capacity {
		if err = t.patch(s.Location, encoded); err != nil {
			return s, err
		}
	} else {
		at, e := t.alloc(n, false)
		if e != nil {
			return s, e
		}
		if e = t.writeBytes(at, encoded); e != nil {
			return s, e
		}
		s.Location = at
	}
	s.Stored = n
	s.Capacity = n
	s.Codec = actual
	s.CRC = checksum(raw)
	s.Checksums = uint64(len(raw))<<32 | uint64(checksum(encoded))
	return s, nil
}
func (v *Volume) directChunk(s dataSpan) ([]byte, error) {
	decoded := uint32(s.Checksums >> 32)
	if decoded == 0 || decoded > BlockSize || s.Stored > BlockSize || s.Skip > uint64(decoded) || s.Length > uint64(decoded)-s.Skip {
		return nil, ErrCorrupt
	}
	encoded := make([]byte, s.Stored)
	if err := v.readBytes(encoded, s.Location); err != nil {
		return nil, err
	}
	if checksum(encoded) != uint32(s.Checksums) {
		return nil, ErrCorrupt
	}
	raw, err := decompressBlock(s.Codec, encoded, decoded)
	if err != nil {
		return nil, err
	}
	if checksum(raw) != s.CRC {
		return nil, ErrCorrupt
	}
	return raw, nil
}
