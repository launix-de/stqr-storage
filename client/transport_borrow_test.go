// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// Capture frames immediately before the single WebSocket writer would claim them.
func TestBorrowedPayloadLifetime(t *testing.T) {
	for _, active := range []bool{false, true} {
		tr := &objectTransport{pending: map[ID]*pendingObject{}, send: make(chan outboundObject, 8), done: make(chan struct{})}
		c := &Client{transport: tr, done: make(chan struct{})}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		data := bytes.Repeat([]byte{93}, 4096)
		done := make(chan error, 1)
		id := NewRequestID()
		go func() { _, err := c.PutRange(ctx, ObjectID{9}, 37, data, PutOptions{RequestID: id}); done <- err }()
		var frame outboundObject
		select {
		case frame = <-tr.send:
		case <-ctx.Done():
			cancel()
			t.Fatal(ctx.Err())
		}
		if frame.payload != nil || frame.request == nil {
			cancel()
			t.Fatal("queue retained a payload outside the pending request")
		}
		if active {
			if !frame.beginWrite(tr) || &frame.payload[0] != &data[0] {
				cancel()
				t.Fatal("payload copied before socket write")
			}
		}
		cancel()
		select {
		case signal := <-tr.send:
			signal.credit.Release()
			if signal.message.Opcode != 7 {
				t.Fatal("missing cancellation")
			}
		case <-time.After(time.Second):
			t.Fatal("cancellation blocked behind frame")
		}
		if active {
			select {
			case <-done:
				t.Fatal("caller regained active bytes")
			default:
			}
			frame.endWrite()
		}
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("cancellation waited for an unclaimed frame")
		}
		clear(data)
		if frame.request.data != nil || frame.payload != nil {
			t.Fatal("payload retained after return")
		}
		tr.mu.Lock()
		tr.pending[id] = &pendingObject{}
		tr.mu.Unlock()
		if frame.beginWrite(tr) {
			t.Fatal("a retry claimed a stale frame")
		}
		frame.credit.Release()
	}
}

func TestBorrowedPayloadStreamRetry(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer.dropNext.Store(true)
	data := bytes.Repeat([]byte("sample"), transferChunk/4)
	want := bytes.Clone(data)
	id := NewRequestID()
	_, err = c.Append(ctx, ObjectID{8}, data, AppendOptions{RequestID: id})
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if peer.seen[id] != 2 || peer.commits.Load() != 1 || !bytes.Equal(peer.data[ObjectID{8}], want) {
		t.Fatal("lost reply changed ID, data or commit count")
	}
}

// Compare the caller-slice API with the generic reader path. Use the same
// request admission, writer claim and reply handling, omitting socket I/O.
func BenchmarkBorrowedPayload(b *testing.B) {
	for _, reader := range []bool{false, true} {
		b.Run(map[bool]string{true: "reader", false: "bytes"}[reader], func(b *testing.B) {
			tr := &objectTransport{pending: map[ID]*pendingObject{}, send: make(chan outboundObject, 8), done: make(chan struct{})}
			c := &Client{transport: tr, done: make(chan struct{})}
			data := make([]byte, transferChunk)
			var info Encoder
			fixtureInfo(&info, 1, uint64(len(data)))
			response := ResponseBody(200, info.B, "")
			go func() {
				for out := range tr.send {
					if !out.beginWrite(tr) {
						panic("missing request")
					}
					out.endWrite()
					out.credit.Release()
					tr.completeReply(out.request, Message{Kind: Response, Opcode: objectPut, ID: out.message.ID, Body: response}, nil)
				}
			}()
			defer close(tr.send)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				if reader {
					_, err = c.PutFrom(context.Background(), ObjectID{8}, bytes.NewReader(data), uint64(len(data)), PutOptions{})
				} else {
					_, err = c.Put(context.Background(), ObjectID{8}, data, PutOptions{})
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
