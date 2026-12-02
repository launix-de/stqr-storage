// SPDX-License-Identifier: GPL-3.0-only

// Package stripelock owns the process-wide object lock pool. Callers must acquire
// stripes before volume metadata locks and propagate a guard instead of locking
// the same stripe recursively. In particular, RWMutex read locks are not
// reentrant when a writer is pending.
package stripelock

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"unsafe"
)

const Count = 1024

// A 128-byte stride avoids false sharing on both 64- and 128-byte cache lines.
// There is exactly one pool, with no constructor or resizing operation.
type paddedStripe struct {
	mu sync.RWMutex
	_  [128 - unsafe.Sizeof(sync.RWMutex{})]byte
}

var pool [Count]paddedStripe

type Index uint16

// Object ignores placement prefixes and volume identity. The numeric low words
// are big-endian, just like lexicographically ordered object identifiers.
func Object(bucket [16]byte, object [32]byte) Index {
	return Index((binary.BigEndian.Uint64(bucket[8:]) ^ binary.BigEndian.Uint64(object[24:])) & (Count - 1))
}

// Page selects a native storage page's stripe in the same process-wide pool.
// pageIndex is a page number, not a byte offset. Native callers supply their
// page size; this package knows neither the volume layout nor its contents.
func Page(volume [16]byte, pageIndex uint64) Index {
	return Index((binary.BigEndian.Uint64(volume[8:]) ^ pageIndex ^ 0x91e10da5c79e7b1d) & (Count - 1))
}

// Identity selects a stripe for another distributed identity (bucket, upload or
// commit). A shorter identity is interpreted as an unsigned big-endian number.
func Identity(identity []byte) Index {
	var last uint64
	if len(identity) > 8 {
		identity = identity[len(identity)-8:]
	}
	for _, b := range identity {
		last = last<<8 | uint64(b)
	}
	return Index(last & (Count - 1))
}

// Set collects lock requirements without allocating. Exclusive access wins when
// different identities collide. Build the whole set before Acquire whenever
// possible; extending a held guard is strictly nonblocking.
type Set struct{ read, write [Count / 64]uint64 }

// Merge combines an immutable configuration mask with local operation keys.
// Exclusive requirements dominate, independently of merge/insertion order.
func (s *Set) Merge(other Set) {
	for i := range s.read {
		s.write[i] |= other.write[i]
		s.read[i] = (s.read[i] | other.read[i]) &^ s.write[i]
	}
}

func (s *Set) Add(index Index, write bool) {
	i := uint16(index) & (Count - 1)
	word, bit := i/64, uint64(1)<<(i%64)
	if write {
		s.write[word] |= bit
		s.read[word] &^= bit
	} else if s.write[word]&bit == 0 {
		s.read[word] |= bit
	}
}

func (s *Set) mode(i int) (present, write bool) {
	bit := uint64(1) << (i % 64)
	return (s.read[i/64]|s.write[i/64])&bit != 0, s.write[i/64]&bit != 0
}

// Guard must not be copied or used concurrently. Close is idempotent. It can be
// passed down to code that needs the same stripes; Covers validates that code's
// requirements without attempting a second acquisition.
type Guard struct{ held Set }

func Acquire(want Set) *Guard {
	// Most operations need only a few stripes. Visit occupied bits directly;
	// scanning all 1024 slots also copied the complete Set for each mode check.
	for word := range want.read {
		writes := want.write[word]
		for pending := want.read[word] | writes; pending != 0; pending &= pending - 1 {
			bit := bits.TrailingZeros64(pending)
			index := word*64 + bit
			if writes&(uint64(1)<<bit) != 0 {
				pool[index].mu.Lock()
			} else {
				pool[index].mu.RLock()
			}
		}
	}
	return &Guard{held: want}
}

func Lock(index Index) *Guard {
	var want Set
	want.Add(index, true)
	return Acquire(want)
}

func RLock(index Index) *Guard {
	var want Set
	want.Add(index, false)
	return Acquire(want)
}

func (g *Guard) Covers(index Index, write bool) bool {
	if g == nil {
		return false
	}
	present, exclusive := g.held.mode(int(uint16(index) & (Count - 1)))
	return present && (!write || exclusive)
}

// TryExtend either acquires all additional stripes without waiting, or rolls
// back just those new acquisitions. A shared-to-exclusive upgrade cannot be
// performed safely: callers must Close, merge the requirements and retry.
func (g *Guard) TryExtend(want Set) bool {
	if g == nil {
		return false
	}
	var added Set
	for word := range want.read {
		writes := want.write[word]
		for pending := want.read[word] | writes; pending != 0; pending &= pending - 1 {
			bit := bits.TrailingZeros64(pending)
			mask := uint64(1) << bit
			write := writes&mask != 0
			if (g.held.read[word]|g.held.write[word])&mask != 0 {
				if write && g.held.write[word]&mask == 0 {
					release(added)
					return false
				}
				continue
			}
			index := word*64 + bit
			var ok bool
			if write {
				ok = pool[index].mu.TryLock()
			} else {
				ok = pool[index].mu.TryRLock()
			}
			if !ok {
				release(added)
				return false
			}
			if write {
				added.write[word] |= mask
			} else {
				added.read[word] |= mask
			}
		}
	}
	for i := range g.held.read {
		g.held.read[i] |= added.read[i]
		g.held.write[i] |= added.write[i]
	}
	return true
}

func release(held Set) {
	for word := len(held.read) - 1; word >= 0; word-- {
		writes := held.write[word]
		pending := held.read[word] | writes
		for pending != 0 {
			bit := 63 - bits.LeadingZeros64(pending)
			mask := uint64(1) << bit
			index := word*64 + bit
			if writes&mask != 0 {
				pool[index].mu.Unlock()
			} else {
				pool[index].mu.RUnlock()
			}
			pending &^= mask
		}
	}
}

func (g *Guard) Close() {
	if g != nil {
		release(g.held)
		g.held = Set{}
	}
}
