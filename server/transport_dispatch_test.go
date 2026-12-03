// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"runtime"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Stop the dispatcher completely while receiving more than the old handoff's
// sixteen messages. Every queued node must own real frame credit, and dequeue
// must preserve wire order without another payload allocation.
func TestTransportDispatchPaidFIFO(t *testing.T) {
	ws := transportMemorySession(t, 64<<20, 25)
	defer ws.close()
	defer ws.releaseRemainingInputMemory()
	const burst = 64
	var want [burst]client.ID
	for i := range want {
		original := connectionTestMessage(client.Ping, client.Request)
		original.Body = []byte{byte(i)}
		m, memory, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(original)))
		if err != nil || !ws.retainInputMemory(m, memory) {
			t.Fatal("input admission", i, err)
		}
		want[i] = m.ID
		if !ws.enqueueRequestRoute(m, i%3 != 0) {
			t.Fatal("scheduler gap rejected paid input", i)
		}
	}
	used, _ := ws.memory.scope.Usage()
	if used < burst*4096 {
		t.Fatal("queued descriptors escaped shared admission", used)
	}
	for i := range want {
		m, auxiliary, ok := ws.takeQueuedRequestItem()
		if !ok || auxiliary != (i%3 != 0) || m.ID != want[i] || len(m.Body) != 1 || m.Body[0] != byte(i) {
			t.Fatal("FIFO changed frame", i, m)
		}
		// Ownership moves to the worker, not to the mailbox consumer. Dequeuing
		// alone must not make any still-referenced input free.
		current, _ := ws.memory.scope.Usage()
		if current != used {
			t.Fatal("dequeue released live consumer credit", current, used)
		}
		ws.releaseInputMemory(m)
		used, _ = ws.memory.scope.Usage()
	}
	if _, _, ok := ws.takeQueuedRequestItem(); ok {
		t.Fatal("duplicate queued input")
	}
	if used != 0 {
		t.Fatal("completed frames retained credit", used)
	}
}

func TestTransportDispatchCloseDropsQueuedInput(t *testing.T) {
	ws := transportMemorySession(t, 64<<20, 25)
	original := connectionTestMessage(client.Ping, client.Request)
	m, memory, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(original)))
	if err != nil || !ws.retainInputMemory(m, memory) || !ws.enqueueRequest(m) {
		t.Fatal("input", err)
	}
	ws.close()
	ws.discardQueuedRequests()
	ws.releaseRemainingInputMemory() // Same final ownership boundary as serveWebSocket.
	if ws.enqueueRequest(m) {
		t.Fatal("closed dispatcher accepted input")
	}
	if _, _, ok := ws.takeQueuedRequestItem(); ok {
		t.Fatal("close retained queued body")
	}
	if used, _ := ws.memory.scope.Usage(); used != 0 {
		t.Fatal("close leaked frame credit", used)
	}
}

// Auxiliary peer routes bypass client fences but must retain paid input through
// their asynchronous response callback, including output backpressure and close.
func TestTransportDispatchAuxiliaryConsumerCredit(t *testing.T) {
	ws := connectionTestSession(testServer(t))
	ws.authorization = &connectionAuthorization{}
	var stopped chan struct{}
	defer func() {
		ws.close()
		if stopped != nil {
			<-stopped
		}
		ws.releaseQueuedOutputMemory()
		ws.releaseRemainingInputMemory()
	}()
	for i := 0; i < cap(ws.responses); i++ {
		if !ws.tryQueueMessage(client.Message{Kind: client.Response, Opcode: client.Ping, ID: client.NewRequestID()}) {
			t.Fatal("output fixture")
		}
	}
	m, memory, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(connectionTestMessage(client.Ping, client.Request))))
	if err != nil || !ws.retainInputMemory(m, memory) || !ws.enqueueRequestRoute(m, true) {
		t.Fatal("auxiliary input", err)
	}
	stopped = make(chan struct{})
	go func() { ws.requestLoop(); close(stopped) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		ws.memory.mu.Lock()
		blocked, retained := ws.memory.wake != nil, len(ws.memory.input)
		ws.memory.mu.Unlock()
		if blocked {
			if retained != 1 {
				t.Fatal("consumer input freed before response handoff", retained)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("auxiliary callback did not reach blocked output")
		}
		runtime.Gosched()
	}
	ws.close()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("auxiliary callback did not cancel")
	}
	ws.memory.mu.Lock()
	retained := len(ws.memory.input)
	ws.memory.mu.Unlock()
	if retained != 0 {
		t.Fatal("finished auxiliary consumer retained input", retained)
	}
}
