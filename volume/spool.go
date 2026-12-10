// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
)

// Redo and witness encodings are bounded by the protected page budget and stay
// in RAM. Nothing is ever staged in a temporary file; payload is written to its
// final volume location directly.
type spillSpool struct {
	memory []byte
	size   int64
}

func (s *spillSpool) Write(b []byte) (int, error) {
	s.memory = append(s.memory, b...)
	s.size += int64(len(b))
	return len(b), nil
}
func (s *spillSpool) ReadAt(b []byte, off int64) (int, error) {
	return bytes.NewReader(s.memory).ReadAt(b, off)
}
func (s *spillSpool) WriteAt(b []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(b)) > s.size {
		return 0, ErrRange
	}
	return copy(s.memory[off:], b), nil
}
func (s *spillSpool) Close() { s.memory = nil }
