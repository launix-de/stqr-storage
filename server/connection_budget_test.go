// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func admitBlocks(t *testing.T, ws *wsSession, m client.Message) chan bool {
	t.Helper()
	done := make(chan bool, 1)
	go func() { done <- ws.admitClientMessage(m) }()
	select {
	case <-done:
		t.Fatal("admission bypassed an exhausted request budget")
	case <-time.After(20 * time.Millisecond):
	}
	return done
}

// A client socket cannot pin unbounded workers or decoded request bodies: each
// storage message used to start a goroutine at once, so one bucket user could
// queue thousands of 16 MiB frames and exhaust node memory.
func TestClientRequestBudgetBackpressure(t *testing.T) {
	for _, size := range []int{0, client.MaxMessage - 20} {
		t.Run(map[bool]string{true: "bytes", false: "count"}[size != 0], func(t *testing.T) {
			ws := connectionTestSession(nil)
			limit := maxPendingRequests
			if size != 0 {
				limit = maxPendingRequestBytes / size
			}
			admitted := make([]client.Message, 0, limit)
			for range limit {
				m := connectionTestMessage(0x0107, client.Request)
				m.Body = make([]byte, size)
				if !ws.admitClientMessage(m) {
					t.Fatal("admission within budget")
				}
				admitted = append(admitted, m)
			}
			next := connectionTestMessage(0x0107, client.Request)
			next.Body = make([]byte, size)
			done := admitBlocks(t, ws, next)
			// Completion, never dispatch, returns the reservation.
			ws.completeConnectionMessage(admitted[0], 200, nil)
			select {
			case ok := <-done:
				if !ok {
					t.Fatal("released budget rejected")
				}
			case <-time.After(time.Second):
				t.Fatal("completion did not wake the receiver")
			}
			if count, bytes := ws.requestBudget.usage(); count != limit || bytes != limit*size {
				t.Fatal("incorrect accounting", count, bytes)
			}
			last := connectionTestMessage(0x0107, client.Request)
			last.Body = make([]byte, size)
			blocked := admitBlocks(t, ws, last)
			ws.close()
			select {
			case ok := <-blocked:
				if ok {
					t.Fatal("closed full session admitted")
				}
			case <-time.After(time.Second):
				t.Fatal("disconnect did not unblock receiver")
			}
		})
	}
}

// ConnectionSync waits for prior work (including uploads whose frames follow),
// so it must never wait for request budget; pending fences have their own cap.
// Duplicate request IDs keep closing the socket without leaking a reservation.
func TestConnectionFenceBypassesRequestBudgetButIsBounded(t *testing.T) {
	ws := connectionTestSession(nil)
	for range maxPendingRequests {
		if !ws.admitClientMessage(connectionTestMessage(0x0107, client.Request)) {
			t.Fatal("admission within budget")
		}
	}
	fences := 0
	for ; fences <= maxPendingConnectionFences; fences++ {
		if !ws.admitClientMessage(connectionTestMessage(client.ConnectionSync, client.Request)) {
			break
		}
	}
	if fences == 0 || fences > maxPendingConnectionFences {
		t.Fatal("fences bypassed request count but not finite metadata/count limits", fences)
	}
	if ws.admitClientMessage(connectionTestMessage(client.ConnectionSync, client.Request)) {
		t.Fatal("pending fence budget grew without release")
	}
	ws.fenceMu.Lock()
	ws.releaseConnectionTrackingMemory()
	ws.connectionFences = nil
	ws.fenceMu.Unlock()
	other := connectionTestSession(nil)
	m := connectionTestMessage(0x0107, client.Request)
	if !other.admitClientMessage(m) || other.admitClientMessage(m) {
		t.Fatal("duplicate request ID admitted")
	}
	if count, _ := other.requestBudget.usage(); count != 1 {
		t.Fatal("rejected duplicate leaked its reservation", count)
	}
	peer := connectionTestSession(nil)
	peer.principal.ClusterPeer = true
	for range maxPendingRequests + 1 {
		if !peer.admitClientMessage(connectionTestMessage(0x0107, client.Request)) {
			t.Fatal("duplex peer socket was budgeted")
		}
	}
}

// Every reply path of a real socket returns its reservation, including errors,
// redirects of the envelope and HELLO/PING, so a long-lived client never stalls.
func TestClientRequestBudgetReturnsOnEveryReply(t *testing.T) {
	s, b, user := s3TestSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	c, err := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", client.BucketID(b.ID()), "s3")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	object := client.ObjectID(volume.ObjectID{3})
	for i := range 2 * maxPendingRequests {
		switch i % 4 {
		case 0:
			_, err = c.Put(ctx, object, []byte("value"), client.PutOptions{})
		case 1:
			_, _, err = c.Get(ctx, object)
		case 2:
			_, err = c.Put(ctx, object, []byte("value"), client.PutOptions{Compare: []byte("other")})
			if errors.Is(err, client.ErrPrecondition) {
				err = nil
			}
		case 3:
			_, _, err = c.Get(ctx, client.ObjectID(volume.ObjectID{4}))
			if errors.Is(err, client.ErrNotFound) {
				err = nil
			}
		}
		if err != nil {
			t.Fatal(i, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		used := 0
		s.wsMu.Lock()
		for ws := range s.sockets {
			count, _ := ws.requestBudget.usage()
			used += count
		}
		s.wsMu.Unlock()
		if used == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("request reservations leaked", used)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestConnectionBudgetProductionAdmissionNeverWaitsForSync(t *testing.T) {
	ws := connectionTestSession(nil)
	for range maxPendingRequests {
		if !ws.tryAdmitClientMessage(connectionTestMessage(0x107, client.Request)) {
			t.Fatal("initial admission")
		}
	}
	result := make(chan bool, 1)
	go func() { result <- ws.tryAdmitClientMessage(connectionTestMessage(0x107, client.Request)) }()
	select {
	case ok := <-result:
		if ok {
			t.Fatal("full budget admitted")
		}
	case <-time.After(time.Second):
		t.Fatal("sole receiver blocked")
	}
	fence := connectionTestMessage(client.ConnectionSync, client.Request)
	if !ws.tryAdmitClientMessage(fence) {
		t.Fatal("Sync blocked by request count")
	}
	ws.completeConnectionMessage(fence, 200, nil)
}
func TestConnectionBudgetAcceptedInnerCompletionReturnsOriginalInput(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	original := connectionTestMessage(client.ObjectAccepted, client.Request)
	original.Body = make([]byte, 128)
	m, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(original)))
	if err != nil {
		t.Fatal(err)
	}
	if !ws.retainInputMemory(m, buffer) || !ws.tryAdmitClientMessage(m) {
		t.Fatal("admit")
	}
	inner := m
	inner.Opcode = 0x102
	inner.Body = append([]byte(nil), m.Body...)
	ws.completeConnectionMessage(inner, 201, nil)
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("inner opcode/body detached original credit", used)
	}
}
