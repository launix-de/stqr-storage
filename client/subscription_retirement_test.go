// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/gorilla/websocket"
)

func retiredSubscriptionFixture(t *testing.T) (*Client, *objectTransport, *Subscription, *Subscription) {
	t.Helper()
	peer, host := newWirePeer(t)
	request := &http.Request{Header: make(http.Header)}
	request.SetBasicAuth("user", "credential")
	request.Header.Set(BucketHeader, peer.bucket.String())
	request.Header.Set(FormatHeader, "fs")
	dialer := websocket.Dialer{Subprotocols: []string{"stqr.v2"}}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(host.URL, "http")+"/api/ws", request.Header)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{subscriptions: map[ID]weak.Pointer[Subscription]{}, subscriptionSources: map[ID]*objectTransport{}}
	transport := &objectTransport{subscriptionClient: c, conn: conn, pending: map[ID]*pendingObject{}, done: make(chan struct{}), send: make(chan outboundObject, 1)}
	old := &Subscription{client: c, id: NewRequestID(), source: transport, ready: true, valid: true, cursor: 1, changed: make(chan struct{}, 1)}
	live := &Subscription{client: c, id: NewRequestID(), source: transport, ready: true, valid: true, cursor: 1, changed: make(chan struct{}, 1)}
	for _, sub := range []*Subscription{old, live} {
		c.subscriptions[sub.id] = weak.Make(sub)
		c.subscriptionSources[sub.id] = transport
	}
	t.Cleanup(func() {
		transport.fail(ErrClosed)
		for {
			select {
			case out := <-transport.send:
				out.credit.Release()
			default:
				return
			}
		}
	})
	return c, transport, old, live
}

func receiveRemoteRetirement(t *testing.T, c *Client, sub *Subscription) {
	t.Helper()
	body, err := (ObjectUpdate{Subscription: sub.id, Cursor: 2, Parts: 1, Change: UpdateResyncRequired}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if err = c.receiveSubscription(sub.source, Message{Kind: Push, Opcode: ObjectUpdateMessage, Body: body}); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionRemoteRetirementCleanupKeepsIndependentWatch(t *testing.T) {
	c, transport, old, live := retiredSubscriptionFixture(t)
	receiveRemoteRetirement(t, c, old)
	credit, err := reserveSDKMemory(context.Background(), wireMemory, 128, false)
	if err != nil {
		t.Fatal(err)
	}
	transport.send <- outboundObject{credit: credit}
	// This is the exact action performed by AddCleanup after the weak target is
	// collected. Queue saturation must not turn a redundant unsubscribe into a
	// transport failure which invalidates an unrelated, freshly attached watch.
	c.abandonSubscription(old.id)
	select {
	case <-transport.done:
		t.Fatal("retired cleanup disconnected independent watch", transport.failure())
	default:
	}
	if _, _, _, err := live.Snapshot(); err != nil {
		t.Fatal("independent watch lost coverage", err)
	}
	if len(transport.send) != 1 {
		t.Fatal("retired watch queued redundant unsubscribe")
	}
}

func TestSubscriptionRemoteRetirementLateBindingCannotResurrectCleanup(t *testing.T) {
	c, transport, old, _ := retiredSubscriptionFixture(t)
	receiveRemoteRetirement(t, c, old)
	if err := c.bindSubscriptionTransport(old.id, transport); !errors.Is(err, ErrSubscriptionResync) {
		t.Fatal("terminal listener permitted rebinding", err)
	}
	c.subMu.Lock()
	bound, known := c.subscriptionSources[old.id]
	c.subMu.Unlock()
	if !known || bound != nil {
		t.Fatal("late binding resurrected retired server listener")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := old.Close(ctx); err != nil {
		t.Fatal("remote retirement still required an RPC", err)
	}
	if len(transport.send) != 0 {
		t.Fatal("Close sent redundant control")
	}
}

func TestSubscriptionActiveCleanupStillUnsubscribes(t *testing.T) {
	c, transport, old, live := retiredSubscriptionFixture(t)
	c.abandonSubscriptionMatching(old.id, weak.Make(old))
	select {
	case out := <-transport.send:
		defer out.credit.Release()
		d := Decoder{B: out.message.Body}
		if out.message.Kind != FireAndForget || out.message.Opcode != ObjectUnsubscribe || d.ID() != old.id || d.Err != nil {
			t.Fatal("active cleanup did not unsubscribe its server listener")
		}
	default:
		t.Fatal("active cleanup lost server unsubscribe")
	}
	if _, _, _, err := live.Snapshot(); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionStaleCleanupPreservesReusedID(t *testing.T) {
	c, transport, old, live := retiredSubscriptionFixture(t)
	stale := weak.Make(old)
	c.subMu.Lock()
	c.subscriptions[old.id] = weak.Make(live)
	c.subscriptionSources[old.id] = transport
	c.subMu.Unlock()
	c.abandonSubscriptionMatching(old.id, stale)
	c.subMu.Lock()
	current, bound := c.subscriptions[old.id], c.subscriptionSources[old.id]
	c.subMu.Unlock()
	if current.Value() != live || bound != transport || len(transport.send) != 0 {
		t.Fatal("stale cleanup removed a reused subscription ID")
	}
}

func TestSubscriptionRetirementBeforeCollectedCleanup(t *testing.T) {
	c, transport, old, _ := retiredSubscriptionFixture(t)
	// The target may be collected before its queued runtime cleanup executes.
	// A registered weak entry still carries the remote listener's lifetime.
	c.subMu.Lock()
	c.subscriptions[old.id] = weak.Pointer[Subscription]{}
	c.subMu.Unlock()
	receiveRemoteRetirement(t, c, old)
	c.abandonSubscription(old.id)
	if len(transport.send) != 0 {
		t.Fatal("collected retired listener sent redundant unsubscribe")
	}
}

func TestSubscriptionMovedRetirementBeforeInitialBinding(t *testing.T) {
	c, transport, old, _ := retiredSubscriptionFixture(t)
	patch := testMapPatch()
	c.bucket = patch.Bucket
	c.subscriptionSources = nil // SUBSCRIBE was registered, no reply/header yet.
	wire, err := patch.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	e := Encoder{}
	e.ID(old.id)
	e.U64(2)
	e.B = append(e.B, wire...)
	if err = c.receiveSubscription(transport, Message{Kind: Push, Opcode: SubscriptionMoved, Body: e.B}); err != nil {
		t.Fatal(err)
	}
	if err := c.bindSubscriptionTransport(old.id, transport); !errors.Is(err, ErrSubscriptionResync) {
		t.Fatal("terminal listener permitted rebinding", err)
	}
	c.abandonSubscription(old.id)
	if len(transport.send) != 0 {
		t.Fatal("early moved listener was resurrected")
	}
}

func TestSubscriptionRetirementStopsAutomaticRetry(t *testing.T) {
	var attempts atomic.Int64
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			m, err := DecodeMessage(raw)
			if err != nil {
				t.Error(err)
				return
			}
			result, status := Encoder{}, 200
			switch m.Opcode {
			case Hello:
				result.U16(2)
				result.U64(CapabilityObjectSubscriptions)
				result.ID(ID{1})
				result.ID(ID{2})
				result.U64(1)
				result.U64(1)
			case ObjectSubscribe:
				attempts.Add(1)
				d := Decoder{B: m.Body}
				d.Take(80)
				id := d.ID()
				body, err := (ObjectUpdate{Subscription: id, Cursor: 2, Parts: 1, Change: UpdateResyncRequired}).MarshalBinary()
				if err != nil {
					t.Error(err)
					return
				}
				if err = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Push, Opcode: ObjectUpdateMessage, Body: body})); err != nil {
					return
				}
				// The listener has retired before its initial response succeeds. A
				// retry must not create another listener hidden behind the nil marker.
				status = 503
			default:
				t.Errorf("unexpected opcode %x", m.Opcode)
				return
			}
			if err = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Response, Opcode: m.Opcode, ID: m.ID, Body: ResponseBody(status, result.B, "")})); err != nil {
				return
			}
		}
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := Dial(ctx, host.URL, "user", "password", BucketID{7}, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sub, err := c.Subscribe(ctx, ObjectID{1}, SubscribeOptions{})
	if sub != nil {
		sub.Close(ctx)
		t.Fatal("retired snapshot unexpectedly succeeded")
	}
	if !errors.Is(err, ErrSubscriptionResync) || attempts.Load() != 1 {
		t.Fatalf("retired subscription retried: attempts=%d error=%v", attempts.Load(), err)
	}
}
