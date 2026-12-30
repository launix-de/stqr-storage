// SPDX-License-Identifier: GPL-3.0-only

// Package rangepool allocates byte ranges from an exclusive reservoir of
// reusable space. The caller owns persistence and the lifetime of the reservoir.
package rangepool

import (
	"math/bits"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	lanes = 16
	slots = lanes * 64
	large = 4 << 20
)

// Pool is ready for concurrent use in its zero (empty) state. Do not copy
// after first use. A miss is a hint, not proof of exhausted volume capacity:
// concurrent split/merge operations can temporarily own the desired interval.
type Pool struct {
	first atomic.Pointer[block]
}

// Each lane is a small unsorted pool. Its masks are search hints, never
// ownership. A split that consumes a prefix keeps the same end address and
// hence the same lane. The predecessor of a freed extent can be found by
// hashing its start. Blocks stay reachable until the caller resets the pool.
type lane struct {
	classes [4]atomic.Uint64
	mu      sync.Mutex // Used only on CPUs without 16-byte CAS.
	_       [24]byte
}
type block struct {
	next  atomic.Pointer[block]
	lanes [lanes]lane
	raw   [slots*16 + 15]byte
}

type extent struct{ off, n uint64 }

func (b *block) at(i int) *extent {
	start := unsafe.Pointer(&b.raw[0])
	return (*extent)(unsafe.Add(start, (-uintptr(start)&15)+uintptr(i)*16))
}

func bucket(end uint64) int {
	// Multiplicative high bits mix aligned and byte-granularity ends.
	return int((end * 0x9e3779b97f4a7c15) >> 60)
}

// Both reads are speculative. Only a successful CAS can authorize use of an
// observed pair. Concurrent removal and re-publication of exactly the same
// free bytes is safe: a slot represents bytes, not a particular allocation.
func (s *extent) peek() extent {
	return extent{atomic.LoadUint64(&s.off), atomic.LoadUint64(&s.n)}
}

func fallback(l *lane, s *extent, old, next extent) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s.peek() != old {
		return false
	}
	atomic.StoreUint64(&s.off, next.off)
	atomic.StoreUint64(&s.n, next.n)
	return true
}

func class(n uint64) int {
	switch {
	case n == 0:
		return -1
	case n < 4096:
		return 0
	case n < 65536:
		return 1
	case n < large:
		return 2
	default:
		return 3
	}
}

func (b *block) replace(i int, old, next extent) bool {
	s := b.at(i)
	l := &b.lanes[i/64]
	if !swap(l, s, old, next) {
		return false
	}
	if class(old.n) != class(next.n) {
		// A subsequent owner can already have changed the slot. Repair against
		// the current class and recheck after publishing to avoid stale negatives.
		bit := uint64(1) << (i % 64)
		for {
			c := class(atomic.LoadUint64(&s.n))
			for j := range l.classes {
				m := &l.classes[j]
				if j == c {
					m.Or(bit)
				} else if m.Load()&bit != 0 {
					m.And(^bit)
				}
			}
			if c == class(atomic.LoadUint64(&s.n)) {
				break
			}
		}
	}
	return true
}
func (l *lane) used() uint64 {
	return l.classes[0].Load() | l.classes[1].Load() | l.classes[2].Load() | l.classes[3].Load()
}

// unlinkLeft removes and returns an adjacent predecessor, if any.
func (p *Pool) unlinkLeft(off uint64) extent {
	idx := bucket(off)
	for b := p.first.Load(); b != nil; b = b.next.Load() {
		for mask := b.lanes[idx].used(); mask != 0; mask &= mask - 1 {
			i := idx*64 + bits.TrailingZeros64(mask)
			x := b.at(i).peek()
			if x.n != 0 && x.off+x.n == off && b.replace(i, x, extent{}) {
				return x
			}
		}
	}
	return extent{}
}

// Offer transfers ownership of [off, off+n) to the pool. As for free(3), the
// caller must own every byte exclusively. Overlapping offers are invalid.
func (p *Pool) Offer(off, n uint64) {
	if n == 0 {
		return
	}
	end := off + n
	if end < off {
		panic("rangepool: overflowing free range")
	}
	for off != 0 {
		left := p.unlinkLeft(off)
		if left.n == 0 {
			break
		}
		off = left.off
	}
	idx := bucket(end)
	for link := &p.first; ; {
		b := link.Load()
		if b == nil {
			link.CompareAndSwap(nil, new(block))
			b = link.Load()
		}
		for holes := ^b.lanes[idx].used(); holes != 0; holes &= holes - 1 {
			i := idx*64 + bits.TrailingZeros64(holes)
			if b.replace(i, extent{}, extent{off, end - off}) {
				return
			}
		}
		link = &b.next
	}
}

// join costs no temporary index. It runs only if no individual slot can
// satisfy the request. Each successful merge keeps the right slot and thus
// its hash lane. Release a detached left piece if a competing claim wins.
func (p *Pool) join() {
	for b := p.first.Load(); b != nil; b = b.next.Load() {
		for j := range b.lanes {
			for mask := b.lanes[j].used(); mask != 0; mask &= mask - 1 {
				i := j*64 + bits.TrailingZeros64(mask)
				right := b.at(i).peek()
				for right.n != 0 && right.off != 0 {
					left := p.unlinkLeft(right.off)
					if left.n == 0 {
						break
					}
					together := extent{left.off, left.n + right.n}
					if !b.replace(i, right, together) {
						p.Offer(left.off, left.n)
						break
					}
					right = together
				}
			}
		}
	}
}

// Take allocates n bytes with a power-of-two start alignment. Small requests
// first try extents under 4 MiB. No request-size limit is imposed.
func (p *Pool) Take(n, alignment uint64) (uint64, bool) {
	if n == 0 || alignment == 0 || alignment&(alignment-1) != 0 {
		return 0, false
	}
	return p.take(0, n, alignment)
}

// Claim removes the exact interval [off,off+n) if it is available.
func (p *Pool) Claim(off, n uint64) bool {
	if n == 0 || off+n < off {
		return false
	}
	_, ok := p.take(off, n, 0)
	return ok
}

func (p *Pool) take(at, n, alignment uint64) (uint64, bool) {
	if p.first.Load() == nil {
		return 0, false
	}
	start := int(rand.Uint32() & (lanes - 1))
	// A racing owner can move an extent between classes during the first
	// search. Bound the repair work and retry once after merging neighbors.
	for pass := 0; pass < 2; pass++ {
		for c := class(n); c < 4; c++ {
			if off, ok := p.find(at, n, alignment, start, c); ok {
				return off, true
			}
		}
		if pass == 0 {
			p.join()
		}
	}
	return 0, false
}

func (p *Pool) find(at, n, alignment uint64, start, c int) (uint64, bool) {
	for b := p.first.Load(); b != nil; b = b.next.Load() {
		for k := 0; k < lanes; k++ {
			j := (start + k) & (lanes - 1)
			l := &b.lanes[j]
			m := &l.classes[c]
			for mask := m.Load(); mask != 0; mask &= mask - 1 {
				i := j*64 + bits.TrailingZeros64(mask)
				s := b.at(i)
				for {
					x := s.peek()
					if x.n < n || class(x.n) != c {
						break
					}
					off := at
					if alignment != 0 {
						off = (x.off + alignment - 1) &^ (alignment - 1)
						// Prefer a whole suffix over leaving both a prefix and a tail.
						if off != x.off && (x.off+x.n-n)&(alignment-1) == 0 {
							off = x.off + x.n - n
						}
					}
					if off < x.off || off-x.off > x.n-n {
						break
					}
					remain := x.n - (off - x.off) - n
					var right extent
					if remain > 0 {
						right = extent{off + n, remain}
					}
					if !b.replace(i, x, right) {
						continue
					}
					if off > x.off {
						p.Offer(x.off, off-x.off)
					}
					return off, true
				}
			}
		}
	}
	return 0, false
}

// Range visits free ranges in unspecified order. As with Reset, callers must
// exclude concurrent mutations for the duration of the call.
func (p *Pool) Range(visit func(off, n uint64) bool) {
	for b := p.first.Load(); b != nil; b = b.next.Load() {
		for j := range b.lanes {
			for mask := b.lanes[j].used(); mask != 0; mask &= mask - 1 {
				x := b.at(j*64 + bits.TrailingZeros64(mask)).peek()
				if !visit(x.off, x.n) {
					return
				}
			}
		}
	}
}

// Reset drops all space and backing blocks. Call only at quiescence.
func (p *Pool) Reset() { p.first.Store(nil) }
