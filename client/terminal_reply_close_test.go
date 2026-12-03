// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestQueuedTerminalReplySurvivesTransportClose(t *testing.T) {
	_, host := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
	c := dialConnectionTest(t, host)
	transport := c.transport
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx, stop := context.WithCancel(transport.memoryContext(ctx))
	defer stop()
	id := NewRequestID()
	pending := &pendingObject{context: ctx, opcode: ConnectionSync, reply: make(chan wireReply, 1), messageReady: make(chan struct{}, 1), stopDelivery: stop}
	transport.mu.Lock()
	transport.pending[id] = pending
	transport.mu.Unlock()
	// The reader has accepted the entire response, but its delivery worker has
	// not run yet. A following EOF must not replace this definitive result.
	transport.queueReply(id, Message{Kind: Response, Opcode: ConnectionSync, ID: id, Body: ResponseBody(410, nil, "old prefix unavailable")})
	transport.fail(io.EOF)
	done := make(chan struct{})
	go func() { defer close(done); transport.requestReplies(ctx, id, pending) }()
	defer func() { cancel(); <-done }()
	select {
	case reply := <-pending.reply:
		defer reply.close()
		var status *StatusError
		if !errors.As(reply.err, &status) || status.Status != 410 {
			t.Fatalf("accepted terminal reply was replaced: %v", reply.err)
		}
	case <-ctx.Done():
		t.Fatal("terminal reply was not delivered", ctx.Err())
	}
}
