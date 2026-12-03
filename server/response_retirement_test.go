// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

//go:noinline
func terminalRetirementProbe(ws *wsSession, u *serverObjectUpload, done chan<- error) {
	done <- ws.finishUpload(u, nil, 400, fail(400, "bad digest"))
}

func TestConnectionTerminalResponseWaitsForRetirement(t *testing.T) {
	s := testServer(t)
	ws := connectionTestSession(s)
	defer ws.close()
	m := connectionTestMessage(0x0102, client.Request)
	if !ws.admitConnectionMessage(m) {
		t.Fatal("header admission")
	}
	u := &serverObjectUpload{op: &objectMutation{message: m}}
	ws.fenceMu.Lock()
	locked := true
	defer func() {
		if locked {
			ws.fenceMu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go terminalRetirementProbe(ws, u, done)
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		waiting := false
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "terminalRetirementProbe") && strings.Contains(frame, "(*wsSession).completeConnectionMessage") {
				waiting = true
				break
			}
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("terminal did not reach actual retirement barrier")
		}
		runtime.Gosched()
	}
	select {
	case wire := <-ws.responses:
		ws.releaseOutputMemory(wire)
		t.Fatal("terminal response became visible before retiring its request ID")
	default:
	}
	ws.fenceMu.Unlock()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("terminal did not finish after retirement unblocked")
	}
	select {
	case wire := <-ws.responses:
		ws.releaseOutputMemory(wire)
		if msg, err := client.DecodeMessage(wire); err != nil || msg.ID != m.ID {
			t.Fatal(msg, err)
		}
	case <-time.After(time.Second):
		t.Fatal("missing terminal response")
	}
	ws.fenceMu.Lock()
	prior := ws.connectionJobs[m.ID]
	ws.fenceMu.Unlock()
	if prior != nil {
		t.Fatal("old request still owns ID after terminal response")
	}
	if !ws.admitConnectionMessage(m) {
		t.Fatal("terminal response did not permit immediate ID reuse")
	}
	ws.completeConnectionMessage(m, 400, client.ResponseBody(400, nil, "reused"))
}

func TestConnectionTerminalRetainsBuffersAcrossIDReuse(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	defer ws.close()
	m := connectionTestMessage(0x0102, client.Request)
	admit := func() client.Message {
		frame, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(m)))
		if err != nil {
			t.Fatal(err)
		}
		if !ws.retainInputMemory(frame, buffer) || !ws.tryAdmitClientMessage(frame) {
			t.Fatal("paid frame admission")
		}
		return frame
	}
	first := admit()
	ctx := ws.connectionContext(context.Background(), first.ID)
	if err := ws.server.retainBufferedReply(ctx, ws, 2048); err != nil {
		t.Fatal(err)
	}
	before := transportMemoryUsed(ws)
	var next client.Message
	var nextBytes uint64
	body := client.ResponseBody(400, nil, "owned response")
	ws.completeConnectionMessageBeforeReply(first, 400, body, func() {
		if used := transportMemoryUsed(ws); used != before {
			t.Fatal("source credits released before wire copy", used, before)
		}
		ws.fenceMu.Lock()
		old := ws.connectionJobs[first.ID]
		ws.fenceMu.Unlock()
		if old != nil {
			t.Fatal("old ledger entry visible to replying worker")
		}
		// Empty bodies have the same transport map key; old deferred cleanup
		// must not look up and release this new incarnation's paid frame.
		next = admit()
		nextBytes = transportMemoryUsed(ws) - before
		if nextBytes == 0 {
			t.Fatal("new request input was not paid")
		}
		if err := ws.queueMessage(ws.ctx, client.Message{Kind: client.Response, Opcode: first.Opcode, ID: first.ID, Body: body}); err != nil {
			t.Fatal(err)
		}
		wire := <-ws.responses
		if got, err := client.DecodeMessage(wire); err != nil || !bytes.Equal(got.Body, body) {
			t.Fatal("wire copy lost retained source", got, err)
		}
		ws.releaseOutputMemory(wire)
	})
	if used := transportMemoryUsed(ws); used != nextBytes {
		t.Fatal("old cleanup released reused ID or retained old source", used, nextBytes)
	}
	ws.completeConnectionMessage(next, 400, nil)
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("terminal cleanup leaked input/reply credit", used)
	}
}
