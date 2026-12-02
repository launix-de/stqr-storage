// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestSubscriptionEmptySnapshotsConsumeMetadataBudget(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{92}
	if _, err := writer.Put(ctx, id, nil, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	initial, err := reader.Subscribe(ctx, id, client.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if data, _, _, err := initial.Snapshot(); err != nil || len(data) != 0 {
		t.Fatal("empty snapshot", data, err)
	}
	r := &s.objectSubscriptions
	r.mu.Lock()
	var original *objectSubscription
	for _, session := range r.sessions {
		for _, sub := range session {
			original = sub
		}
	}
	r.mu.Unlock()
	if original == nil {
		t.Fatal("missing socket descriptor")
	}
	// Admit sequential watches of the same empty object, exactly as separate
	// completed requests do. No in-flight request or retained payload fills RAM.
	const limit = maxSubscriptionJournalBytes / subscriptionDescriptorBytes
	for i := 1; i < limit; i++ {
		if err := r.add(&objectSubscription{ws: original.ws, id: client.NewRequestID(), key: original.key}); err != nil {
			t.Fatal("premature byte pressure", i, err)
		}
	}
	r.mu.Lock()
	bytes, snapshots, metadata := r.bytes, r.snapshotBytes, r.descriptorBytes.Load()
	r.mu.Unlock()
	if bytes != 0 || snapshots != 0 || metadata != maxSubscriptionJournalBytes {
		t.Fatal("empty retention escaped byte accounting", bytes, snapshots, metadata)
	}
	excess, err := reader.Subscribe(ctx, id, client.SubscribeOptions{})
	if excess != nil {
		excess.Close(ctx)
	}
	if !errors.Is(err, client.ErrFull) {
		t.Fatal("sequential empty watches bypassed RAM pressure", err)
	}
	if data, _, err := reader.Get(ctx, id); err != nil || len(data) != 0 {
		t.Fatal("resource pressure closed object transport", data, err)
	}
	runtime.KeepAlive(initial)
	reader.Close()
	deadline := time.Now().Add(3 * time.Second)
	for r.descriptorBytes.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("disconnect retained metadata credits", r.descriptorBytes.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSubscriptionMetadataCreditSurvivesSelectedCancellation(t *testing.T) {
	s, ws, sub := deferSubscriptionResync(t)
	r := &s.objectSubscriptions
	if r.descriptorBytes.Load() != subscriptionDescriptorBytes {
		t.Fatal("active-to-notice transfer lost credit")
	}
	selected := ws.subscriptionResync.take()
	if len(selected) != 1 {
		t.Fatal("missing selected notice")
	}
	resyncControl(t, s, ws, sub, client.ObjectUnsubscribe)
	if r.descriptorBytes.Load() != subscriptionDescriptorBytes {
		t.Fatal("canceled selected wire became uncharged")
	}
	replacement := *sub
	if err := r.add(&replacement); err != nil {
		t.Fatal(err)
	}
	if r.descriptorBytes.Load() != 2*subscriptionDescriptorBytes {
		t.Fatal("reused SID shared old credit")
	}
	ws.subscriptionResync.finish(selected[0])
	ws.subscriptionResync.finish(selected[0])
	if r.descriptorBytes.Load() != subscriptionDescriptorBytes {
		t.Fatal("selected credit released more than once")
	}
	r.closeSession(ws)
	if r.descriptorBytes.Load() != 0 {
		t.Fatal("fresh descriptor leaked after close")
	}
}

func TestSubscriptionDescriptorUsesSharedNodeBudget(t *testing.T) {
	pool := memorybudget.New(4 * subscriptionDescriptorBytes)
	s := &Server{}
	s.memory = memoryBudgetState{physical: 32 << 20, configured: 1, pool: pool}
	ws := &wsSession{server: s}
	var registry objectSubscriptionRegistry
	registry.mu.Lock()
	credit, err := registry.reserveDescriptorLocked(ws)
	registry.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if used, _ := pool.Usage(); used != subscriptionDescriptorBytes {
		t.Fatalf("descriptor bypassed shared pool: %d", used)
	}
	credit.release()
	credit.release()
	if used, _ := pool.Usage(); used != 0 || registry.descriptorBytes.Load() != 0 {
		t.Fatal("descriptor double-release leaked or underflowed")
	}
	blocker, ok := pool.TryReserve(nil, 4*subscriptionDescriptorBytes)
	if !ok {
		t.Fatal("positive control reservation")
	}
	defer blocker.Release()
	registry.mu.Lock()
	refused, err := registry.reserveDescriptorLocked(ws)
	registry.mu.Unlock()
	if refused != nil || statusOf(err) != 503 || registry.descriptorBytes.Load() != 0 {
		t.Fatalf("node pressure escaped descriptor admission: %v", err)
	}
}
