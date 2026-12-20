// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestOrderedMutationPushCapabilityIsAdditive(t *testing.T) {
	s := testServer(t)
	for _, requested := range []uint64{0, client.CapabilityOrderedMutationPush} {
		ws := connectionTestSession(s)
		ws.authorization = &connectionAuthorization{}
		hello := client.Encoder{}
		hello.U16(client.WireVersion)
		hello.U16(client.WireVersion)
		hello.U64(requested)
		hello.Text("ordered-push-test")
		body, status, err := s.execute(client.Message{Kind: client.Request, Opcode: client.Hello, Body: hello.B}, ws)
		if err != nil || status != 200 {
			t.Fatal(status, err)
		}
		d := client.Decoder{B: body}
		if d.U16() != client.WireVersion {
			t.Fatal("protocol changed")
		}
		caps := d.U64()
		if caps&client.CapabilityOrderedMutationPush == 0 || caps&client.CapabilityObjectSubscriptions == 0 {
			t.Fatal("missing independent visibility capability", caps)
		}
	}
}

func TestOrderedMutationPushPrecedesSameSocketCASReply(t *testing.T) {
	// The existing Go client does not request the new capability. Its normal
	// handshake and decoder must continue to work with the additive server bit.
	_, c, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{73}
	before := []byte("first")
	if _, err := writer.Put(ctx, id, before, client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	sub, err := c.Subscribe(ctx, id, client.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close(ctx)
	_, _, cursor, err := sub.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, after := range [][]byte{[]byte("second"), []byte("third"), []byte("first"), []byte("fourth")} {
		_, err = c.CAS(ctx, id, 0, before, after, client.CASOptions{Scope: client.CASObject,
			MutationOptions: client.MutationOptions{Accepted: true, RequestID: client.NewRequestID()}})
		if err != nil {
			t.Fatal(err)
		}
		// No waitSubscription/poll is allowed here: the same socket's reader must
		// have processed the publication before releasing the CAS caller.
		got, _, next, err := sub.Snapshot()
		if err != nil || !bytes.Equal(got, after) || next <= cursor {
			t.Fatal("ACK overtook publication", string(got), next, cursor, err)
		}
		before, cursor = after, next
	}
	if err := c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedMutationPushResyncPrecedesQueuedMutationReply(t *testing.T) {
	for _, opcode := range []uint16{0x0108, client.ObjectAccepted} {
		t.Run(fmt.Sprintf("opcode-%x", opcode), func(t *testing.T) {
			_, ws, sub := deferSubscriptionResync(t)
			// The writer selected one older normal frame while the publisher noticed
			// a full queue. Its freed slot lets this CAS reply precede mailbox selection.
			<-ws.responses
			ackID := client.NewRequestID()
			ws.responses <- client.EncodeMessage(client.Message{Kind: client.Response, Opcode: opcode,
				ID: ackID, Body: client.ResponseBody(200, nil, "")})
			var sent []client.Message
			if !ws.writeSubscriptionResync(func(wire []byte) bool {
				m, err := client.DecodeMessage(wire)
				if err != nil {
					t.Error(err)
					return false
				}
				sent = append(sent, m)
				return true
			}) {
				t.Fatal("writer failed")
			}
			resync, ack := -1, -1
			for i, m := range sent {
				if m.ID == ackID {
					ack = i
				}
				if m.Opcode == client.ObjectUpdateMessage {
					u, err := client.DecodeObjectUpdate(m.Body)
					if err != nil || u.Subscription != sub.id || u.Change != client.UpdateResyncRequired {
						t.Fatal(u, err)
					}
					resync = i
				}
			}
			if resync < 0 || ack <= resync {
				t.Fatal("mutation ACK overtook fail-closed invalidation", resync, ack)
			}
			if ws.subscriptionResync.count() != 0 {
				t.Fatal("notice leaked")
			}
		})
	}
}
