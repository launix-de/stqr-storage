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
		e.U16(2)
		e.U16(2)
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
	if current.U16() != 2 {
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
