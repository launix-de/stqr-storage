// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"bytes"
	"reflect"
	"testing"
)

func TestSparseWindow(t *testing.T) {
	for _, start := range []uint64{100, Slots - 2} {
		var got []byte
		live := 0
		r := Receiver{Window: NewWindow(start), Reserve: func(id [16]byte, n int) ([]byte, func(), error) {
			live++
			return make([]byte, n), func() { live-- }, nil
		}, Deliver: func(id [16]byte, p []byte) {
			if !bytes.Equal(p[:Payload], bytes.Repeat([]byte{id[0]}, Payload)) || p[Payload] != id[0]+1 {
				t.Fatal("corrupt message")
			}
			got = append(got, id[0])
		}}
		send := func(n uint64) {
			a := byte('A' + n/2)
			f := Fragment{start + n, [16]byte{a}, uint32(n%2) * Payload, Payload + 1}
			if err := r.Accept(f, bytes.Repeat([]byte{a + byte(n%2)}, int(min(Payload, f.Total-f.Offset)))); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range []uint64{0, 3, 5, 2, 3} {
			send(n)
		}
		var holes []uint64
		r.Missing(func(n uint64) { holes = append(holes, n) })
		if string(got) != "B" || live != 2 || !reflect.DeepEqual(holes, []uint64{start + 1, start + 4}) {
			t.Fatal(string(got), live, holes)
		}
		send(4)
		send(1)
		send(3)
		if string(got) != "BCA" || live != 0 || r.next != start+6 {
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
