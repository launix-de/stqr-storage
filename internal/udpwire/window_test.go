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
		r := Receiver{Window: NewWindow(start), Reserve: func(n uint64) (*memorybudget.Credit, bool) { return pool.TryReserve(nil, n) }, Deliver: func(id [16]byte, p []byte, credit *memorybudget.Credit) {
			defer credit.Release()
			if !bytes.Equal(p[:Payload], bytes.Repeat([]byte{id[0]}, Payload)) || p[Payload] != id[0]+1 {
				t.Fatal("corrupt message")
			}
			got = append(got, id[0])
		}}
		send := func(n uint64) {
			a := byte('A' + n/2)
			f := Fragment{start + n, [16]byte{a}, (n % 2) * Payload, Payload + 1}
			if err := r.Accept(f, bytes.Repeat([]byte{a + byte(n%2)}, int(min(Payload, f.Total-f.Offset)))); err != nil {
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
	offset := uint64(1)<<32 + 17
	total := uint64(len(parts)) << 20
	m := message{parts: parts, offset: offset, total: total}
	pkt := m.fragment(&key{}, 1, Payload)
	if order.Uint64(pkt.header[40:]) != offset || order.Uint64(pkt.header[48:]) != total || len(pkt.parts) != 1 || &pkt.parts[0][0] != &span[17] {
		t.Fatal("truncated fragment address")
	}
}

func TestAuthenticatedFragment(t *testing.T) {
	var tx, rx key
	tx.secret[0] = 42
	rx.secret = tx.secret
	m := message{total: 5, parts: [][]byte{[]byte("hello")}}
	pkt := m.fragment(&tx, 100, Payload)
	h := pkt.header
	if !rx.valid(h[:], pkt.parts...) {
		t.Fatal("valid fragment rejected")
	}
	h = pkt.header
	h[40] ^= 1
	if rx.valid(h[:], pkt.parts...) {
		t.Fatal("changed offset accepted")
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
