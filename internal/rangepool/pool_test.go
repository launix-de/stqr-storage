// SPDX-License-Identifier: GPL-3.0-only

package rangepool

import (
	"math"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func check(t *testing.T, p *Pool, want []bool) {
	t.Helper()
	got := make([]bool, len(want))
	p.Range(func(off, n uint64) bool {
		if n == 0 || off+n < off || off+n > uint64(len(want)) {
			t.Fatalf("invalid interval %d+%d", off, n)
		}
		for i := off; i < off+n; i++ {
			if got[i] {
				t.Fatalf("offered twice: %d", i)
			}
			got[i] = true
		}
		return true
	})
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("wrong ownership at %d: free=%t, want %t", i, got[i], want[i])
		}
	}
	for b := p.first.Load(); b != nil; b = b.next.Load() {
		for i := 0; i < slots; i++ {
			s := b.at(i)
			if uintptr(unsafe.Pointer(s))%16 != 0 {
				t.Fatal("unaligned CAS")
			}
			x := s.peek()
			if x.n != 0 && bucket(x.off+x.n) != i/64 {
				t.Fatal("misplaced range")
			}
			l := &b.lanes[i/64]
			bit := uint64(1) << (i % 64)
			for j := range l.classes {
				if (l.classes[j].Load()&bit != 0) != (j == class(x.n)) {
					t.Fatal("mask mismatch")
				}
			}
		}
	}
}
func TestSplitMerge(t *testing.T) {
	var p Pool
	if _, ok := p.Take(1, 1); ok {
		t.Fatal("empty")
	}
	p.Offer(3, 40960)
	off, ok := p.Take(4096, 4096)
	if !ok || off != 4096 {
		t.Fatal(off, ok)
	}
	if p.Claim(4095, 2) || p.Claim(4096, 1) || !p.Claim(9901, 21) {
		t.Fatal("exact claim")
	}
	p.Offer(4096, 4096)
	p.Offer(9901, 21)
	if !p.Claim(3, 40960) {
		t.Fatal("adjacent pieces did not coalesce")
	}
	p.Offer(0, large*3)
	p.Offer(large*6, 33)
	if off, ok := p.Take(20, 1); !ok || off != large*6 {
		t.Fatal("large extent sacrificed", off)
	}
	if off, ok := p.Take(large*3, 1); !ok || off != 0 {
		t.Fatal("oversized request", off)
	}
	if off, ok := p.Take(13, 1); !ok || off != large*6+20 {
		t.Fatal("remainder")
	}
	p.Offer(0, large)
	p.Offer(2*large, 2)
	if off, ok := p.Take(3, 1); !ok || off != 0 {
		t.Fatal("fallback")
	}
	p.Reset()
	check(t, &p, nil)
}
func TestOverflow(t *testing.T) {
	var p Pool
	p.Offer(math.MaxUint64-10, 10)
	for _, x := range []extent{{0, 1}, {1, 0}, {1, 3}, {1, 1 << 63}, {11, 1}, {2, 16}} {
		if _, ok := p.Take(x.off, x.n); ok {
			t.Fatal("unexpected success", x)
		}
	}
	if p.Claim(math.MaxUint64-1, 2) || p.Claim(0, 0) || !p.Claim(math.MaxUint64-10, 10) {
		t.Fatal("overflowing claim")
	}
}
func TestHoles(t *testing.T) {
	var p Pool
	const n = 1 << 14
	want := make([]bool, n)
	for i := 0; i < n; i += 2 {
		p.Offer(uint64(i), 1)
		want[i] = true
	}
	check(t, &p, want)
	if p.first.Load().next.Load() == nil {
		t.Fatal("expected linked list")
	}
	count := 0
	p.Range(func(off, n uint64) bool { count++; return false })
	if count != 1 {
		t.Fatal("early stop")
	}
	for i := 0; i < n; i += 128 {
		if !p.Claim(uint64(i), 1) {
			t.Fatal("claim", i)
		}
		want[i] = false
	}
	check(t, &p, want)
	for i := 0; i < n; i += 128 {
		p.Offer(uint64(i), 1)
		want[i] = true
	}
	for i := n - 1; i > 0; i -= 2 {
		p.Offer(uint64(i), 1)
		want[i] = true
	}
	check(t, &p, want)
	if _, ok := p.Take(n, 1); !ok {
		t.Fatal("fragmented whole-range request")
	}
	check(t, &p, make([]bool, n))
}
func TestReference(t *testing.T) {
	const size = 4096
	r := rand.New(rand.NewSource(11))
	var p Pool
	p.Offer(0, size)
	want := make([]bool, size)
	for i := range want {
		want[i] = true
	}
	for it := 0; it < 8000; it++ {
		n := 1 + r.Intn(80)
		off := r.Intn(size - n + 1)
		switch r.Intn(3) {
		case 0:
			for j := off; j < off+n; {
				if want[j] {
					j++
					continue
				}
				start := j
				for j < off+n && !want[j] {
					want[j] = true
					j++
				}
				p.Offer(uint64(start), uint64(j-start))
			}
		case 1:
			ok := p.Claim(uint64(off), uint64(n))
			if ok == slices.Contains(want[off:off+n], false) {
				t.Fatal("bad claim", it, off, n, ok)
			}
			if ok {
				clear(want[off : off+n])
			}
		case 2:
			a := 1 << r.Intn(8)
			got, ok := p.Take(uint64(n), uint64(a))
			if !ok {
				for i := 0; i+n <= size; i += a {
					if !slices.Contains(want[i:i+n], false) {
						t.Fatal("false full", it, i, n, a)
					}
				}
				break
			}
			i := int(got)
			if i%a != 0 || i+n > size || slices.Contains(want[i:i+n], false) {
				t.Fatal("bad take", it, i, n, a)
			}
			clear(want[i : i+n])
		}
		if it%100 == 0 {
			check(t, &p, want)
		}
	}
	check(t, &p, want)
}
func TestConcurrentOwnership(t *testing.T) {
	const size = 1 << 15
	var p Pool
	p.Offer(0, size)
	owners := make([]atomic.Uint32, size)
	var wg sync.WaitGroup
	const workers = 12
	for w := 1; w <= workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < 4096; i++ {
				n := uint64(1 + r.Intn(24))
				a := uint64(1) << r.Intn(4)
				var off uint64
				var ok bool
				if i%3 == 0 {
					off = uint64(r.Intn(512))
					ok = p.Claim(off, n)
				} else {
					off, ok = p.Take(n, a)
				}
				if !ok {
					continue
				}
				if off+n > size || i%3 != 0 && off%a != 0 {
					t.Error("wrong range", off, n, a)
					return
				}
				for j := off; j < off+n; j++ {
					if !owners[j].CompareAndSwap(0, uint32(w)) {
						t.Error("duplicate", j)
						return
					}
				}
				if i%125 == 0 {
					runtime.Gosched()
				}
				for j := off; j < off+n; j++ {
					if !owners[j].CompareAndSwap(uint32(w), 0) {
						t.Error("lost", j)
						return
					}
				}
				p.Offer(off, n)
			}
		}(w)
	}
	wg.Wait()
	want := make([]bool, size)
	for i := range want {
		want[i] = true
	}
	check(t, &p, want)
	if !p.Claim(0, size) {
		t.Fatal("could not restore entire range")
	}
}
func TestNativeRecyclingAllocs(t *testing.T) {
	var p Pool
	p.Offer(0, 1<<30)
	if n := testing.AllocsPerRun(1000, func() {
		off, ok := p.Take(4096, 4096)
		if !ok {
			panic("exhausted")
		}
		p.Offer(off, 4096)
	}); n != 0 {
		t.Fatal("allocations", n)
	}
}
func BenchmarkRecycle(b *testing.B) {
	var p Pool
	p.Offer(0, 1<<30)
	var misses atomic.Uint64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			for {
				off, ok := p.Take(4096, 4096)
				if ok {
					p.Offer(off, 4096)
					break
				}
				// An in-flight merge can own the last free interval temporarily.
				misses.Add(1)
				runtime.Gosched()
			}
		}
	})
	b.StopTimer()
	if !p.Claim(0, 1<<30) {
		b.Fatal("lost space after recycling")
	}
	b.ReportMetric(1e6*float64(misses.Load())/float64(b.N), "retries/Mop")
}
func BenchmarkFragmented(b *testing.B) {
	const n = 8192
	order := rand.New(rand.NewSource(11)).Perm(n)
	sizes := []uint64{128, 256, 512, 1024, 4096, 8192, 16384, 65536, 257, 733, 1729, 4096}
	for _, mixed := range []bool{false, true} {
		name := "98pct"
		capacity := uint64(n+128) * 4096
		if mixed {
			name = "mixed"
			capacity = 4 << 30
		}
		b.Run(name, func(b *testing.B) {
			var p Pool
			p.Offer(0, capacity)
			live := make([]extent, n)
			take := func(id int) {
				n := uint64(4096)
				if mixed {
					n = sizes[id%len(sizes)]
				}
				a := uint64(1)
				if n >= 4096 {
					a = 4096
				}
				off, ok := p.Take(n, a)
				if !ok {
					b.Fatal("out of space", id)
				}
				live[id] = extent{off, n}
			}
			free := func(id int) { x := live[id]; p.Offer(x.off, x.n) }
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < n; j++ {
					take(j)
				}
				for _, id := range order[:n/2] {
					free(id)
				}
				for j := n/2 - 1; j >= 0; j-- {
					take(order[j])
				}
				for j := n - 1; j >= 0; j-- {
					free(order[j])
				}
				if !p.Claim(0, capacity) {
					b.Fatal("coalescing failed")
				}
				p.Offer(0, capacity)
			}
			b.ReportMetric(float64(3*n*b.N)*1e3/float64(b.Elapsed().Nanoseconds()), "Mops/s")
			blocks := 0
			for a := p.first.Load(); a != nil; a = a.next.Load() {
				blocks++
			}
			b.ReportMetric(float64(blocks), "blocks")
		})
	}
}

func TestAlignedTailReuse(t *testing.T) {
	var p Pool
	const page = 4096
	p.Offer(1, 1<<30)
	for i := 1; i <= 8192; i++ {
		at, ok := p.Take(page, page)
		if !ok || at != uint64(i)*page {
			t.Fatal(i, at, ok)
		}
	}
	count := 0
	p.Range(func(off, n uint64) bool { count++; return true })
	if count != 2 || p.first.Load().next.Load() != nil {
		t.Fatal("unbounded alignment padding", count)
	}
}
