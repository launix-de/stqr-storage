// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func casHeader(scope client.CASScope, accepted bool) client.Message {
	e := client.Encoder{B: make([]byte, 80)}
	op := uint16(0x108)
	if accepted {
		e.U16(op)
		op = client.ObjectAccepted
	}
	e.U8(uint8(scope))
	e.U64(0)
	e.Bool(false)
	e.Bool(false)
	e.Bool(false)
	return client.Message{Kind: client.Request, Opcode: op, Body: e.B}
}

func casWire(scope client.CASScope, accepted bool, old, newLen int) []byte {
	m := casHeader(scope, accepted)
	e := client.Encoder{B: m.Body}
	e.Blob(bytes.Repeat([]byte{0x5a}, old))
	e.Blob(bytes.Repeat([]byte{0xa5}, newLen))
	m.Body = e.B
	return client.EncodeMessage(m)
}

func BenchmarkTransportCAS(b *testing.B) {
	for _, tc := range []struct {
		name  string
		scope client.CASScope
		size  int
	}{{"Range", client.CASRange, 1 << 20}, {"Resize", client.CASObject, 2 << 20}} {
		b.Run(tc.name, func(b *testing.B) {
			ws := new(wsSession)
			wire := casWire(tc.scope, true, 1<<20, tc.size)
			r := new(bytes.Reader)
			b.ReportAllocs()
			b.SetBytes(int64(len(wire)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r.Reset(wire)
				_, buf, err := ws.readMemoryMessage(r)
				if err != nil {
					b.Fatal(err)
				}
				buf.release()
			}
		})
	}
}

func TestTransportCASCapacity(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 50)
	for _, accepted := range []bool{false, true} {
		for _, tc := range []struct {
			scope       client.CASScope
			old, newLen int
		}{
			{client.CASRange, 1 << 20, 1 << 20},
			{client.CASObject, 1 << 20, 2 << 20},
			{client.CASObject, 1 << 20, 8192},
			{client.CASObject, 1 << 20, 0},
		} {
			frame := casWire(tc.scope, accepted, tc.old, tc.newLen)
			for _, split := range []int{24, 119, 4097} {
				r := io.MultiReader(bytes.NewReader(frame[:split]), bytes.NewReader(frame[split:]))
				msg, buf, err := ws.readMemoryMessage(r)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(msg.Body, frame[20:]) {
					t.Fatal("payload changed")
				}
				if spare := cap(msg.Body) - len(msg.Body); spare > 3 {
					t.Fatalf("scope %d, accepted %t, %d to %d, split %d: %d unused bytes", tc.scope, accepted, tc.old, tc.newLen, split, spare)
				}
				if used := transportMemoryUsed(ws); used != uint64(cap(msg.Body)+4096) {
					t.Fatal("incorrect charge", used)
				}
				buf.release()
				if transportMemoryUsed(ws) != 0 {
					t.Fatal("leaked CAS input credit")
				}
			}
		}
	}
}

func TestTransportCASInvalidLength(t *testing.T) {
	for _, scope := range []client.CASScope{client.CASRange, client.CASObject, 2} {
		m := casHeader(scope, false)
		for _, n := range []uint64{client.MaxMessage, ^uint64(0)} {
			e := client.Encoder{B: m.Body}
			e.V(n)
			if hint := mutationCapacity(m, e.B); hint != 0 {
				t.Fatal("oversized expected value", hint)
			}
			e.B = m.Body
			e.V(0)
			e.V(n)
			if hint := mutationCapacity(m, e.B); scope != client.CASRange && hint != 0 {
				t.Fatal("oversized replacement", hint)
			}
		}
	}
	ws := transportMemorySession(t, 1<<30, 50)
	frame := casWire(client.CASRange, true, 16384, 16384)
	// A hint cannot turn a truncated or overlong body into a valid CAS.
	for _, wire := range [][]byte{frame[:len(frame)-1], append(bytes.Clone(frame), 7)} {
		msg, buf, err := ws.readMemoryMessage(bytes.NewReader(wire))
		if err != nil || !bytes.Equal(msg.Body, wire[20:]) {
			t.Fatalf("invalid frame boundary: %v", err)
		}
		buf.release()
	}
}

func TestTransportCASPressure(t *testing.T) {
	ws := transportMemorySession(t, 64<<20, 50)
	busy, ok := ws.reserveMemory(5 << 20)
	if !ok {
		t.Fatal("failed to fill the connection budget")
	}
	defer busy.Release()
	before := transportMemoryUsed(ws)
	_, _, err := ws.readMemoryMessage(bytes.NewReader(casWire(client.CASRange, true, 1<<20, 1<<20)))
	if !errors.Is(err, errTransportMemory) || transportMemoryUsed(ws) != before {
		t.Fatalf("budget pressure: %v, used %d instead of %d", err, transportMemoryUsed(ws), before)
	}
}
