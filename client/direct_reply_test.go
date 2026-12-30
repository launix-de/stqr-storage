// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"testing"
	"time"
)

// A normal terminal response must reach the waiting caller without a delivery
// goroutine. The two CAS operands stay borrowed only while the writer runs.
func TestCASBorrowAndDirectReply(t *testing.T) {
	for _, sizes := range [][2]int{{0, 0}, {0, 5}, {128, 0}, {1 << 20, 1 << 20}, {65537, 16383}} {
		tr := &objectTransport{pending: make(map[ID]*pendingObject), send: make(chan outboundObject, 4), done: make(chan struct{})}
		c := &Client{transport: tr, done: make(chan struct{})}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		expected := bytes.Repeat([]byte{7}, sizes[0])
		replacement := bytes.Repeat([]byte{9}, sizes[1])
		done := make(chan error, 1)
		go func() {
			_, err := c.CAS(ctx, ObjectID{9}, 0, expected, replacement, CASOptions{Scope: CASObject})
			done <- err
		}()
		var out outboundObject
		select {
		case out = <-tr.send:
		case err := <-done:
			cancel()
			t.Fatalf("early result: %v", err)
		case <-ctx.Done():
			cancel()
			t.Fatal(ctx.Err())
		}
		if !out.beginWrite(tr) || out.tail == nil {
			cancel()
			t.Fatal("missing CAS fields")
		}
		p := out.request
		if p.messageReady != nil || p.stopDelivery != nil {
			cancel()
			t.Fatal("unexpected reply worker")
		}
		if len(expected) > 0 && &out.payload[0] != &expected[0] || len(replacement) > 0 && &out.tail.replacement[0] != &replacement[0] {
			cancel()
			t.Fatal("copied operands")
		}
		var want Encoder
		want.Blob(expected)
		want.Blob(replacement)
		body := bytes.Clone(out.message.Body)
		body = append(body, out.payload...)
		body = append(body, out.tail.size[:out.tail.n]...)
		body = append(body, out.tail.replacement...)
		if !bytes.HasSuffix(body, want.B) {
			cancel()
			t.Fatal("noncanonical CAS operands")
		}
		out.endWrite()
		out.credit.Release()
		var info Encoder
		fixtureInfo(&info, 1, uint64(len(replacement)))
		tr.queueReply(out.message.ID, Message{ID: out.message.ID, Kind: Response, Opcode: objectCAS, Body: ResponseBody(200, info.B, "")})
		err := <-done
		cancel()
		if err != nil || p.data != nil || p.tail != nil || p.messageReady != nil || p.messageHead != nil || p.stopDelivery != nil {
			t.Fatalf("CAS completion: %v", err)
		}
	}
}
