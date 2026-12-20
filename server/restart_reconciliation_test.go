// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestProcessIdentityHELLOKeepsLegacyBodyAndUnknownHeaders(t *testing.T) {
	s := testServer(t)
	hello := func(capabilities uint64) []byte {
		e := client.Encoder{}
		e.U16(client.WireVersion)
		e.U16(client.WireVersion)
		e.U64(capabilities)
		e.Text("identity-test")
		body, status := s.dispatch(client.Message{Kind: client.Request, Opcode: client.Hello, ID: client.NewRequestID(), Body: e.B}, nil)
		if status != 200 {
			t.Fatal("hello", status)
		}
		return body
	}
	old := client.Decoder{B: hello(0)}
	if old.V() != 200 {
		t.Fatal("status")
	}
	headers := client.Decoder{B: old.Blob()}
	if headers.V() != 0 || headers.Done() != nil {
		t.Fatal("unrequested new header")
	}
	oldBody := append([]byte(nil), old.B...)
	s.writeEpoch = client.ID{8}
	s.writeEpochRestored = true
	current := client.Decoder{B: hello(capabilityRestartReconciliation)}
	if current.V() != 200 {
		t.Fatal("status")
	}
	metadata := current.Blob()
	if !bytes.Equal(oldBody, current.B) {
		t.Fatal("HELLO result ABI changed")
	}
	parsed := client.Decoder{B: metadata}
	if parsed.V() != 1 || parsed.V() != processIdentityHeader {
		t.Fatal("missing negotiated identity")
	}
	id := client.Decoder{B: parsed.Blob()}
	if id.ID() != s.boot || id.ID() != s.writeEpoch || !id.Bool() || id.Done() != nil || parsed.Done() != nil {
		t.Fatal("conflated process/statistics boot and verified write epoch")
	}
	// Old decoders skip arbitrary response headers and retain their exact body.
	if current.U16() != client.WireVersion {
		t.Fatal("legacy protocol version")
	}
	current.U64()
	current.ID()
	current.ID()
	current.U64()
	current.U64()
	if current.Done() != nil {
		t.Fatal("unknown header broke legacy body decoder")
	}
}

func TestSocketDrainHELLO(t *testing.T) {
	s := testServer(t)
	previous := client.NewRequestID()
	current := client.NewRequestID()
	ws := &wsSession{server: s, socketID: current, ctx: t.Context(), done: make(chan struct{})}
	s.wsMu.Lock()
	s.socketIDs = map[client.ID]struct{}{previous: {}, current: {}}
	s.wsMu.Unlock()
	e := client.Encoder{}
	e.U16(client.WireVersion)
	e.U16(client.WireVersion)
	e.U64(capabilityRestartReconciliation | capabilitySocketDrain)
	e.Text("drain-test")
	e.ID(previous)
	hello := func() ([]byte, int) {
		return s.dispatch(client.Message{Kind: client.Request, Opcode: client.Hello, ID: client.NewRequestID(), Body: e.B}, ws)
	}
	if _, status := hello(); status != 503 {
		t.Fatalf("active predecessor returned %d", status)
	}
	s.wsMu.Lock()
	delete(s.socketIDs, previous)
	s.wsMu.Unlock()
	raw, status := hello()
	if status != 200 {
		t.Fatal(status)
	}
	d := client.Decoder{B: raw}
	if d.V() != 200 {
		t.Fatal("HELLO failed")
	}
	headers := client.Decoder{B: d.Blob()}
	if headers.V() != 2 || headers.V() != processIdentityHeader {
		t.Fatal("missing process identity")
	}
	headers.Blob()
	if headers.V() != socketDrainHeader {
		t.Fatal("missing drain proof")
	}
	proof := client.Decoder{B: headers.Blob()}
	if proof.ID() != current || proof.ID() != previous || proof.Done() != nil || headers.Done() != nil {
		t.Fatal("wrong connection identities")
	}
}
