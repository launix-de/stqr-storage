// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func waitInvalidation(t *testing.T, ctx context.Context, sub *client.Subscription) {
	t.Helper()
	for {
		data, _, _, err := sub.Snapshot()
		if errors.Is(err, client.ErrSubscriptionInvalidated) {
			if len(data) != 0 {
				t.Fatal("terminal invalidation retained payload")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-sub.Changes():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestObjectInvalidateWholeAndRange(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{31}
	if _, err := writer.Put(ctx, id, []byte("abcdefgh"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		opt  client.InvalidateOptions
		want string
	}{
		{"whole", client.InvalidateOptions{}, "abcdefgh"},
		{"range", client.InvalidateOptions{Ranged: true, Offset: 2, Length: 3}, "cde"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := writer.Put(ctx, id, []byte("abcdefgh"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
				t.Fatal(err)
			}
			sub, err := reader.Invalidate(ctx, id, tc.opt)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close(ctx)
			data, info, cursor, err := sub.Snapshot()
			if err != nil || string(data) != tc.want || info.Length != 8 || cursor == 0 {
				t.Fatal(string(data), info, cursor, err)
			}
			if _, err = writer.PutRange(ctx, id, 3, []byte("Z"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
				t.Fatal(err)
			}
			waitInvalidation(t, ctx, sub)
			s.objectSubscriptions.mu.Lock()
			count := s.objectSubscriptions.count
			s.objectSubscriptions.mu.Unlock()
			if count != 0 {
				t.Fatalf("terminal invalidation retained %d subscriptions", count)
			}
			select {
			case <-sub.Changes():
			default:
			}
			if _, err = writer.PutRange(ctx, id, 4, []byte("Y"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-sub.Changes():
				t.Fatal("terminal subscription received a second update")
			case <-time.After(20 * time.Millisecond):
			}
			if err = sub.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWriteWithoutCacheAcknowledgement(t *testing.T) {
	s, _, writer, ctx := subscriptionClients(t)
	b, err := s.BucketByName("subscribed")
	if err != nil {
		t.Fatal(err)
	}
	id := client.ObjectID{31}
	if _, err = writer.Put(ctx, id, []byte("original"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	c := connectionTestRaw(t, s, b)
	request := connectionTestMessage(client.ObjectInvalidate, client.Request)
	enc := connectionTestRef(b, id)
	enc.ID(client.NewRequestID())
	enc.Bool(false)
	enc.U64(0)
	enc.U64(0)
	enc.Bool(false)
	request.Body = enc.B
	connectionTestSend(t, c, request)
	reply := connectionTestRead(t, c)
	if reply.ID != request.ID || connectionTestStatus(reply.Body) != 200 {
		t.Fatal("invalidate", reply)
	}
	// Never send SubscriptionAck or even read the queued invalidation.
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err = writer.Put(deadline, id, []byte("changed"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
}
