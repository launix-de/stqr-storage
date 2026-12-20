// SPDX-License-Identifier: GPL-3.0-only
// Package transfer implements the native v2 data digest slot. Negotiated
// peers reserve the same 32 bytes as zeros so framing stays unambiguous.
package transfer

import (
	"crypto/sha256"
	"hash"
	"io"
)

func Sum(data []byte, omit bool) [32]byte {
	if omit {
		return [32]byte{}
	}
	return sha256.Sum256(data)
}

func New(omit bool) hash.Hash {
	if omit {
		return nil
	}
	return sha256.New()
}

func Finish(h hash.Hash) (sum [32]byte) {
	if h != nil {
		h.Sum(sum[:0])
	}
	return sum
}

func Writer(dst io.Writer, h hash.Hash) io.Writer {
	if h == nil {
		return dst
	}
	return io.MultiWriter(dst, h)
}
