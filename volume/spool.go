// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
)

// Redo and witness encodings are bounded by the protected page budget and stay
// in RAM. Nothing is ever staged in a temporary file; payload is written to its
// final volume location directly.
type encodedSpool struct {
	memory []byte
	size   int64
}

func (s *encodedSpool) Write(b []byte) (int, error) {
	s.memory = append(s.memory, b...)
	s.size += int64(len(b))
	return len(b), nil
}
func (s *encodedSpool) ReadAt(b []byte, off int64) (int, error) {
	return bytes.NewReader(s.memory).ReadAt(b, off)
}
func (s *encodedSpool) WriteAt(b []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(b)) > s.size {
		return 0, ErrRange
	}
	return copy(s.memory[off:], b), nil
}
func (s *encodedSpool) Close() { s.memory = nil }

// storeCompressed reserves the worst case (each chunk may stay raw) once and
// encodes every chunk straight into it; the unused tail is released again.
func (t *transaction) storeCompressed(pieces []payloadPiece, codec Compression) ([]dataSpan, error) {
	bound := uint64(0)
	for _, p := range pieces {
		if p.length == 0 {
			continue
		}
		chunks := (p.length + BlockSize - 1) / BlockSize
		if chunks > uint64(^uint(0)>>1)/32 {
			return nil, ErrRange
		}
		var e error
		if bound, e = add(bound, 8+chunks*32); e != nil {
			return nil, e
		}
		if bound, e = add(bound, p.length); e != nil {
			return nil, e
		}
	}
	if bound == 0 {
		return nil, nil
	}
	base, e := t.alloc(bound, false)
	if e != nil {
		return nil, e
	}
	buffer := make([]byte, BlockSize)
	var spans []dataSpan
	used := uint64(0)
	for _, p := range pieces {
		if p.length == 0 {
			continue
		}
		chunks := (p.length + BlockSize - 1) / BlockSize
		table := make([]byte, 8+chunks*32)
		diskOrder.PutUint64(table, chunks)
		s := dataSpan{Offset: p.offset, Length: p.length, Location: base + used, Codec: codec}
		cursor := used + uint64(len(table))
		for i := uint64(0); i < chunks; i++ {
			n := min(uint64(BlockSize), p.length-i*BlockSize)
			raw := buffer[:n]
			if _, e := io.ReadFull(p.src, raw); e != nil {
				return nil, e
			}
			encoded, e := compressBlock(codec, raw)
			if e != nil {
				return nil, e
			}
			actual := codec
			if len(encoded) >= len(raw) {
				actual = Raw
				encoded = raw
			}
			entry := table[8+i*32:]
			diskOrder.PutUint64(entry, cursor-used)
			diskOrder.PutUint32(entry[8:], uint32(len(encoded)))
			diskOrder.PutUint32(entry[12:], uint32(n))
			diskOrder.PutUint32(entry[16:], checksum(raw))
			diskOrder.PutUint32(entry[20:], checksum(encoded))
			entry[24] = byte(actual)
			if e = t.writeBytes(base+cursor, encoded); e != nil {
				return nil, e
			}
			cursor += uint64(len(encoded))
		}
		if e := t.writeBytes(s.Location, table); e != nil {
			return nil, e
		}
		s.Stored = cursor - used
		s.Capacity = s.Stored
		used = cursor
		spans = append(spans, s)
	}
	if used < bound {
		t.release(base+used, bound-used, false)
	}
	return spans, nil
}
