// SPDX-License-Identifier: GPL-3.0-only
// Package udpwire keeps packet receipt independent of message dispatch.
// A session has a separate sequence space for each direction.
package udpwire

import (
	"errors"
	"math/bits"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

const (
	Slots   = 1024
	Payload = 1200
)

var ErrWindow = errors.New("udp: invalid fragment or exhausted receive window")
var ErrCapacity = errors.New("udp: receive budget exhausted")

// Window is owned by the receive loop. An ACK retires one sequence, not
// all messages up to that sequence. Only receipt bits survive dispatch.
type Window struct {
	next uint64
	high uint64 // exclusive, including announced packets never seen on UDP
	seen [Slots / 64]uint64
}

func NewWindow(first uint64) Window { return Window{next: first, high: first} }

func (w *Window) Has(seq uint64) bool {
	return seq < w.next || seq-w.next < Slots && w.seen[seq%Slots/64]&(1<<(seq%64)) != 0
}

func (w *Window) Announce(end uint64) error {
	if end <= w.high {
		return nil
	}
	if end-w.next > Slots {
		return ErrWindow
	}
	w.high = end
	return nil
}

// Mark is called only after authentication and successful fragment placement.
func (w *Window) Mark(seq uint64) error {
	if w.Has(seq) {
		return nil
	}
	if seq-w.next >= Slots || seq == ^uint64(0) {
		return ErrWindow
	}
	w.high = max(w.high, seq+1)
	w.seen[seq%Slots/64] |= 1 << (seq % 64)
	for w.Has(w.next) {
		w.seen[w.next%Slots/64] &^= 1 << (w.next % 64)
		w.next++
	}
	return nil
}

// Missing emits only holes, in increasing order, including across ring wrap.
func (w *Window) Missing(emit func(uint64)) {
	for start := w.next; start < w.high; {
		n := min(64-start%64, w.high-start)
		mask := ^(w.seen[start%Slots/64] >> (start % 64)) & ((uint64(1) << n) - 1)
		for mask != 0 {
			emit(start + uint64(bits.TrailingZeros64(mask)))
			mask &= mask - 1
		}
		start += n
	}
}

// Fragment identifies a position within the message independently of Seq.
// Retransmissions preserve both coordinates.
type Fragment struct {
	Seq          uint64
	ID           uint64
	Index, Total uint64
}

type partial struct {
	data      []byte
	seen      []uint64
	left      int
	credit    *memorybudget.Credit
	first     [1]uint64
	committed bool
}

// Receiver writes directly into the eventual message allocation. Reserve
// enforces the connection's memory budget before accepting a new message.
type Receiver struct {
	Window
	Reserve Reserve
	Deliver func(uint64, []byte, *memorybudget.Credit)
	pending map[uint64]*partial
}

func (r *Receiver) Close() {
	for id, m := range r.pending {
		m.credit.Release()
		delete(r.pending, id)
	}
}

func (r *Receiver) Accept(f Fragment, data []byte) error {
	if r.Has(f.Seq) {
		return nil
	}
	m, dst, err := r.prepare(f, len(data), Payload)
	if err != nil {
		return err
	}
	copy(dst, data)
	return r.commit(f, m)
}

// prepare only lends a previously uncommitted range to recvmsg. Authentication
// must succeed before commit makes it visible or marks the packet received.
func (r *Receiver) prepare(f Fragment, n int, unit uint64) (*partial, []byte, error) {
	hi, off := bits.Mul64(f.Index, unit)
	if f.Seq-r.next >= Slots || f.Seq == ^uint64(0) || hi != 0 || off >= f.Total || n != int(min(unit, f.Total-off)) || f.Total > uint64(^uint(0)>>1) {
		return nil, nil, ErrWindow
	}
	m := r.pending[f.ID]
	if m == nil {
		if len(r.pending) >= Slots {
			return nil, nil, ErrWindow
		}
		count := 1 + (int(f.Total)-1)/int(unit)
		words := 1 + (count-1)/64
		credit, ok := r.Reserve(f.Total + uint64(words)*8 + 4096)
		if !ok {
			return nil, nil, ErrCapacity
		}
		m = &partial{data: make([]byte, int(f.Total)), left: count, credit: credit}
		m.seen = m.first[:]
		if words > 1 {
			m.seen = make([]uint64, words)
		}
		if r.pending == nil {
			r.pending = make(map[uint64]*partial)
		}
		r.pending[f.ID] = m
	}
	i := f.Index
	if len(m.data) != int(f.Total) || m.seen[i/64]&(1<<(i%64)) != 0 {
		return nil, nil, ErrWindow
	}
	return m, m.data[off : off+uint64(n)], nil
}
func (r *Receiver) commit(f Fragment, m *partial) error {
	i := f.Index
	m.seen[i/64] |= 1 << (i % 64)
	m.committed = true
	m.left--
	if err := r.Mark(f.Seq); err != nil {
		return err
	}
	if m.left == 0 {
		delete(r.pending, f.ID)
		r.Deliver(f.ID, m.data, m.credit)
	}
	return nil
}
