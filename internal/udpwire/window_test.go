// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestSparseWindow(t *testing.T) {
	for _, start := range []uint64{100, Slots - 2} {
		var got []byte
		pool := memorybudget.New(1 << 20)
		r := Receiver{Window: NewWindow(start), Reserve: func(n uint64) (*memorybudget.Credit, bool) { return pool.TryReserve(nil, n) }, Deliver: func(id uint64, p []byte, credit *memorybudget.Credit) {
			defer credit.Release()
			if !bytes.Equal(p[:Payload], bytes.Repeat([]byte{byte(id)}, Payload)) || p[Payload] != byte(id)+1 {
				t.Fatal("corrupt message")
			}
			got = append(got, byte(id))
		}}
		send := func(n uint64) {
			a := byte('A' + n/2)
			f := Fragment{start + n, uint64(a), n % 2, Payload + 1}
			if err := r.Accept(f, bytes.Repeat([]byte{a + byte(n%2)}, int(min(Payload, f.Total-f.Index*Payload)))); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range []uint64{0, 3, 5, 2, 3} {
			send(n)
		}
		var holes []uint64
		r.Missing(func(n uint64) { holes = append(holes, n) })
		if string(got) != "B" || len(r.pending) != 2 || !reflect.DeepEqual(holes, []uint64{start + 1, start + 4}) {
			t.Fatal(string(got), len(r.pending), holes)
		}
		send(4)
		send(1)
		send(3)
		if live, _ := pool.Usage(); string(got) != "BCA" || live != 0 || r.next != start+6 {
			t.Fatal(string(got), live, r.next)
		}
	}
}
func TestMissingMessage(t *testing.T) {
	w := NewWindow(0)
	if w.Mark(Slots) != ErrWindow || w.Mark(2) != nil {
		t.Fatal("window bound")
	}
	var holes []uint64
	w.Missing(func(seq uint64) { holes = append(holes, seq) })
	if !reflect.DeepEqual(holes, []uint64{0, 1}) {
		t.Fatal(holes)
	}
	for seq := uint64(0); seq < 3*Slots; seq++ {
		if err := w.Mark(seq); err != nil {
			t.Fatal(err)
		}
	}
	if w.next != 3*Slots {
		t.Fatal(w.next)
	}
}

// Exercise the actual encoder at a logical offset above 4 GiB without
// allocating a multi-gigabyte object. The first span is referenced repeatedly.
func TestFragmentBeyond32Bits(t *testing.T) {
	span := make([]byte, 1<<20)
	parts := make([][]byte, 4097)
	for i := range parts {
		parts[i] = span
	}
	offset := (uint64(1)<<32)/Payload*Payload + Payload
	total := uint64(len(parts)) << 20
	m := message{parts: parts, part: int(offset >> 20), within: int(offset % (1 << 20)), index: offset / Payload, offset: offset, total: total}
	defer m.pins.Unpin()
	pkt := m.fragment(&key{}, 1, Payload)
	if order.Uint64(pkt.header[32:])*Payload != offset || order.Uint64(pkt.header[40:]) != total || len(pkt.parts) != 1 || &pkt.parts[0][0] != &span[offset%(1<<20)] {
		t.Fatal("truncated fragment address")
	}
}

func TestAuthenticatedFragment(t *testing.T) {
	var tx, rx key
	tx.secret[0] = 42
	rx.secret = tx.secret
	m := message{total: 5, parts: [][]byte{[]byte("hello")}}
	defer m.pins.Unpin()
	pkt := m.fragment(&tx, 100, Payload)
	h := pkt.header
	if !rx.valid(h[:], pkt.parts...) {
		t.Fatal("valid fragment rejected")
	}
	h = pkt.header
	h[32] ^= 1
	if rx.valid(h[:], pkt.parts...) {
		t.Fatal("changed fragment index accepted")
	}
	h = pkt.header
	if rx.valid(h[:], []byte("other")) {
		t.Fatal("changed payload accepted")
	}
	h = pkt.header
	var other key
	if other.valid(h[:], pkt.parts...) {
		t.Fatal("wrong session accepted")
	}
}

func TestFragmentIndexOverflow(t *testing.T) {
	var r Receiver
	// A wrapped offset of zero must be rejected before reserving storage.
	if _, _, err := r.prepare(Fragment{ID: 1, Index: 1 << 63, Total: 1}, 1, 1200); err != ErrWindow {
		t.Fatal(err)
	}
}

func TestFragmentSpansStayImmutable(t *testing.T) {
	var m message
	var expected []byte
	for i := 0; i < 300; i++ {
		b := bytes.Repeat([]byte{byte(i)}, i%17*119)
		m.parts = append(m.parts, b)
		expected = append(expected, b...)
	}
	m.total = uint64(len(expected))
	defer m.pins.Unpin()
	var packets []*packet
	var k key
	for m.offset < m.total {
		packets = append(packets, m.fragment(&k, uint64(len(packets)), Payload))
	}
	var got []byte
	for i, p := range packets {
		header := p.header
		if !k.valid(header[:], p.parts...) || order.Uint64(header[32:]) != uint64(i) {
			t.Fatalf("fragment %d changed", i)
		}
		for _, b := range p.parts {
			got = append(got, b...)
		}
	}
	if !bytes.Equal(got, expected) {
		t.Fatal("payload spans changed")
	}
}
