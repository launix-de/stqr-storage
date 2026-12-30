// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func reuseWire(continuation bool) []byte {
	m := client.Message{Kind: client.Request, Opcode: 0x101, Body: make([]byte, 97)}
	if continuation {
		e := client.Encoder{}
		e.ID(client.ID{1})
		e.U64(1 << 20)
		e.U64(0)
		e.Blob(bytes.Repeat([]byte{0xab}, 1<<20))
		m.Kind, m.Opcode, m.Body = client.Continuation, 0x102, e.B
	}
	return client.EncodeMessage(m)
}

func BenchmarkTransportReuse(b *testing.B) {
	for _, c := range []bool{false, true} {
		b.Run(map[bool]string{false: "RangeGET", true: "Continuation"}[c], func(b *testing.B) {
			ws := new(wsSession)
			wire := reuseWire(c)
			r := new(bytes.Reader)
			b.ReportAllocs()
			b.SetBytes(int64(len(wire)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r.Reset(wire)
				m, buf, err := ws.readMemoryMessage(r)
				if err != nil || !ws.retainInputMemory(m, buf) {
					b.Fatal(err)
				}
				if c {
					ws.releaseInputMemory(m)
				} else {
					ws.detachInputMemory(m)()
				}
			}
		})
	}
}

func TestTransportReuseLifetime(t *testing.T) {
	for _, c := range []bool{false, true} {
		t.Run(map[bool]string{false: "RangeGET", true: "Continuation"}[c], func(t *testing.T) {
			ws := transportMemorySession(t, 1<<30, 50)
			wire := reuseWire(c)
			read := func() (client.Message, *transportMemoryBuffer) {
				m, b, err := ws.readMemoryMessage(bytes.NewReader(wire))
				if err != nil || b.owned == nil || !bytes.Equal(m.Body, wire[20:]) || !ws.retainInputMemory(m, b) {
					t.Fatal(err)
				}
				return m, b
			}
			m, b := read()
			live := b.owned
			if used := transportMemoryUsed(ws); used != uint64(cap(m.Body)+4096) {
				t.Fatal("unaccounted input", used)
			}
			release := func() { ws.releaseInputMemory(m) }
			if !c {
				release = ws.detachInputMemory(m)
			}
			wire[len(wire)-1] ^= 1
			other, ob := read()
			if live == ob.owned || m.Body[len(m.Body)-1] == other.Body[len(other.Body)-1] {
				t.Fatal("overwrote a live frame")
			}
			release()
			next, nb := read()
			if nb.owned != live {
				t.Fatal("unused receive buffer was not recycled")
			}
			runtime.KeepAlive(live)
			ws.releaseInputMemory(next)
			ws.close()
			ws.releaseRemainingInputMemory()
			if used := transportMemoryUsed(ws); used != 0 {
				t.Fatal("input charge survived close", used)
			}
		})
	}
}

func TestTransportReuseNeverRecyclesInlineOrReply(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 50)
	for _, m := range []client.Message{
		{Kind: client.Request, Opcode: 0x102, Body: bytes.Repeat([]byte{77}, 1<<20)},
		{Kind: client.Response, Opcode: 0x101, Body: make([]byte, 97)},
	} {
		reply, b, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(m)))
		if err != nil || b.owned != nil {
			t.Fatalf("escaped payload in slot: %v", err)
		}
		b.detachRelease()()
		if !bytes.Equal(reply.Body, m.Body) || transportMemoryUsed(ws) != 0 {
			t.Fatal("escaped input damaged")
		}
	}
}
