// SPDX-License-Identifier: GPL-3.0-only
// Package wsframe writes masked binary WebSocket frames from immutable slices.
package wsframe

import (
	"encoding/binary"
	"math/bits"
)

// maskCopy consumes the mask in wire order, including across part boundaries.
func maskCopy(dst, src []byte, key uint32) uint32 {
	dst = dst[:len(src)]
	next := bits.RotateLeft32(key, -8*(len(src)&3))
	word := uint64(key) * 0x100000001
	if n := len(src) &^ 31; n != 0 && vector {
		maskBlocks(&dst[0], &src[0], n, word)
		dst, src = dst[n:], src[n:]
	}
	for len(src) >= 8 {
		binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src)^word)
		dst, src = dst[8:], src[8:]
	}
	for i, b := range src {
		dst[i] = b ^ byte(key)
		key = bits.RotateLeft32(key, -8)
	}
	return next
}
