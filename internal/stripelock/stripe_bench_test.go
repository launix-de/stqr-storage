// SPDX-License-Identifier: GPL-3.0-only
package stripelock

import (
	"fmt"
	"testing"
)

// The sparse masks model ordinary object+request admission and a wider
// actor/bucket/object/request operation; dense measures the worst case too.
func benchmarkMask(count int) Set {
	var want Set
	for i := 0; i < count; i++ {
		index := i
		if count < Count {
			index = (i*193 + 63) & (Count - 1)
		}
		want.Add(Index(index), i%3 == 0)
	}
	return want
}

func BenchmarkAcquireRelease(b *testing.B) {
	for _, count := range []int{2, 6, Count} {
		b.Run(fmt.Sprintf("%d", count), func(b *testing.B) {
			want := benchmarkMask(count)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				g := Acquire(want)
				g.Close()
			}
		})
	}
}

func BenchmarkTryExtendRelease(b *testing.B) {
	for _, count := range []int{2, 6, Count} {
		b.Run(fmt.Sprintf("%d", count), func(b *testing.B) {
			want := benchmarkMask(count)
			b.ReportAllocs()
			b.ResetTimer()
			var g Guard
			for i := 0; i < b.N; i++ {
				if !g.TryExtend(want) {
					b.Fatal("uncontended extension failed")
				}
				g.Close()
			}
		})
	}
}
