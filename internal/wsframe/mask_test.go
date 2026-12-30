// SPDX-License-Identifier: GPL-3.0-only
package wsframe

import (
	"bytes"
	"testing"
)

func TestMaskParts(t *testing.T) {
	src := make([]byte, 66000)
	for i := range src {
		src[i] = byte(i * 71)
	}
	want := bytes.Clone(src)
	for i := range want {
		want[i] ^= byte(1 + i%4)
	}
	for _, n := range []int{0, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 123, 65535, 65536} {
		dst := make([]byte, len(src))
		key := maskCopy(dst, src[:n], 0x04030201)
		maskCopy(dst[n:], src[n:], key)
		if !bytes.Equal(dst, want) {
			t.Fatalf("split %d", n)
		}
	}
}
func BenchmarkMask(b *testing.B) {
	src, dst := make([]byte, 65536), make([]byte, 65536)
	b.SetBytes(int64(len(src)))
	b.Run("copy-then-xor", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		for b.Loop() {
			copy(dst, src)
			maskCopy(dst, dst, 0x04030201)
		}
	})
	b.Run("fused", func(b *testing.B) {
		b.SetBytes(int64(len(src)))
		for b.Loop() {
			maskCopy(dst, src, 0x04030201)
		}
	})
}
