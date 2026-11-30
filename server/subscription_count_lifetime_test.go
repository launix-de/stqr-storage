// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestSubscriptionRegistryHasNoWatchCountQuota(t *testing.T) {
	s := &Server{}
	const n = 20000
	const perSession = 1024
	var sessions []*wsSession
	var first *objectSubscription
	defer func() {
		for _, ws := range sessions {
			ws.close()
		}
	}()
	key := volume.Key{Object: volume.ObjectID{1}}
	for i := 0; i < n; i++ {
		if i%perSession == 0 {
			ws := connectionTestSession(s)
			ws.authorization = &connectionAuthorization{bucket: &Bucket{}}
			sessions = append(sessions, ws)
		}
		ws := sessions[len(sessions)-1]
		sub := &objectSubscription{ws: ws, id: client.NewRequestID(), key: key}
		if first == nil {
			first = sub
		}
		if err := s.objectSubscriptions.add(sub); err != nil {
			t.Fatalf("watch %d: %v", i, err)
		}
	}
	r := &s.objectSubscriptions
	if err := r.add(&objectSubscription{ws: first.ws, id: first.id, key: key}); statusOf(err) != 409 {
		t.Fatal("duplicate SID admitted", err)
	}
	unauthorized := connectionTestSession(s)
	defer unauthorized.close()
	if err := r.add(&objectSubscription{ws: unauthorized, id: client.NewRequestID(), key: key}); !errors.Is(err, ErrBucketForbidden) {
		t.Fatal("unauthorized watch admitted", err)
	}
	if r.count != n || len(r.objects) != 1 || len(r.objects[key]) != n || len(r.sessions) != len(sessions) {
		t.Fatal("indexed watch accounting", r.count)
	}
	for _, ws := range sessions {
		r.closeSession(ws)
	}
	if r.count != 0 || len(r.objects) != 0 || len(r.sessions) != 0 || r.resyncCount.Load() != 0 {
		t.Fatal("disconnect retained watches")
	}
}

func TestDaemonSubscriptionBeyondFormerSessionCap(t *testing.T) {
	t.Run("fanout", func(t *testing.T) { testDaemonSubscriptionBeyondFormerSessionCap(t, false) })
	t.Run("all-invalidated", func(t *testing.T) { testDaemonSubscriptionBeyondFormerSessionCap(t, true) })
}

func testDaemonSubscriptionBeyondFormerSessionCap(t *testing.T, invalidateAll bool) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{71}
	if _, err := writer.Put(ctx, id, []byte("old"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	before := map[*volume.Volume]volume.IOStats{}
	s.mu.RLock()
	for _, v := range s.volumes {
		before[v.store] = v.store.IOStats()
	}
	s.mu.RUnlock()
	const n = 2050
	subs := make([]*client.Subscription, 0, n)
	for i := 0; i < n; i++ {
		sub, err := reader.Subscribe(ctx, id, client.SubscribeOptions{})
		if err != nil {
			t.Fatalf("watch %d: %v", i, err)
		}
		subs = append(subs, sub)
	}
	s.objectSubscriptions.mu.Lock()
	count := s.objectSubscriptions.count
	// Keep the original session identity: a later GET may reconnect, while
	// Close must still unsubscribe on the session that owned each watch.
	sources := make(map[client.ID]*wsSession, n)
	for ws, watches := range s.objectSubscriptions.sessions {
		for sid := range watches {
			sources[sid] = ws
		}
	}
	s.objectSubscriptions.mu.Unlock()
	if count != n {
		t.Fatal("watch registration count", count)
	}
	if invalidateAll {
		// Deterministically exercise the valid all-RESYNC outcome as well as
		// ordinary fanout, without depending on socket scheduling pressure.
		s.objectSubscriptions.resyncWhere(func(key volume.Key) bool { return key.Object == volume.ObjectID(id) })
	}
	if _, err := writer.Put(ctx, id, []byte("new"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	delivered := 0
	for i, sub := range subs {
		for {
			b, _, _, err := sub.Snapshot()
			if err == nil && string(b) == "new" {
				delivered++
				break
			}
			// Bounded response payload queues may explicitly invalidate a slow watch;
			// silently keeping its old bytes or closing independent operations is wrong.
			if errors.Is(err, client.ErrSubscriptionResync) {
				break
			}
			if err != nil {
				t.Fatalf("watch %d: %v", i, err)
			}
			select {
			case <-sub.Changes():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	t.Logf("fanout delivered %d updates; remaining watches explicitly resynced", delivered)
	if b, _, err := reader.Get(ctx, id); err != nil || string(b) != "new" {
		t.Fatal("watch fanout broke object transport", string(b), err)
	}
	settled := make(map[*wsSession]bool)
	for _, sub := range subs[:3] {
		source := sources[sub.ID()]
		if _, _, _, err := sub.Snapshot(); errors.Is(err, client.ErrSubscriptionResync) && source != nil && !settled[source] {
			// Client transport failure reaches the server asynchronously. Allow
			// teardown to settle before Close, so Close's own cleanup cannot
			// turn a live-session error into an accepted terminal outcome.
			timer := time.NewTimer(3 * time.Second)
			select {
			case <-source.done:
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			timer.Stop()
			settled[source] = true
		}
		if err := closeFanoutSubscription(ctx, sub, sources[sub.ID()]); err != nil {
			t.Fatal(err)
		}
	}
	if delivered == 0 {
		// Queue pressure may invalidate every watch in a burst. Prove that a
		// fresh isolated watch still receives updates after that finite cut.
		s.objectSubscriptions.mu.Lock()
		remaining := s.objectSubscriptions.count
		s.objectSubscriptions.mu.Unlock()
		if remaining != 0 {
			t.Fatal("resynced watches remained active", remaining)
		}
		sub, err := reader.Subscribe(ctx, id, client.SubscribeOptions{})
		if err != nil {
			t.Fatal("resubscribe after fanout pressure", err)
		}
		if _, err := writer.Put(ctx, id, []byte("after-pressure"), client.PutOptions{Accepted: true}); err != nil {
			t.Fatal(err)
		}
		for {
			b, _, _, err := sub.Snapshot()
			if err != nil {
				t.Fatal("isolated watch lost coverage after pressure", err)
			}
			if string(b) == "after-pressure" {
				break
			}
			select {
			case <-sub.Changes():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reader.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.objectSubscriptions.mu.Lock()
		clean := s.objectSubscriptions.count == 0 && len(s.objectSubscriptions.sessions) == 0 && s.objectSubscriptions.resyncCount.Load() == 0
		s.objectSubscriptions.mu.Unlock()
		if clean {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("disconnect leaked active watches/notices")
		}
		time.Sleep(time.Millisecond)
	}
	for v, old := range before {
		if now := v.IOStats(); now.SyncOps != old.SyncOps {
			t.Fatal("subscription lifecycle implicitly synced storage", old.SyncOps, now.SyncOps)
		}
	}
}

// A failed source invalidates every watch and Close still reports that source's
// terminal error, even after an independent GET has reconnected successfully.
// A live-session Close failure or any other error remains a test failure.
func closeFanoutSubscription(ctx context.Context, sub *client.Subscription, source *wsSession) error {
	_, _, _, snapshotErr := sub.Snapshot()
	sourceClosed := false
	if source != nil {
		select {
		case <-source.done:
			sourceClosed = true
		default:
		}
	}
	err := sub.Close(ctx)
	if err == client.ErrWouldBlock && errors.Is(snapshotErr, client.ErrSubscriptionResync) && sourceClosed {
		return nil
	}
	return err
}

// Exercise the same subscription cache used by Go filesystem frontends over a
// real socket: neither its old1024-entry cap nor the server's2048 cap may evict
// small snapshots whose existing charged byte budget still has room.
func TestSubscriptionStoreRetainsManySmallSnapshotsWithinByteBudget(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	const n = 2051
	ids := make([]client.ObjectID, n)
	for i := range ids {
		var key [8]byte
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		ids[i] = client.ObjectID(sha256.Sum256(key[:]))
		if _, err := writer.Put(ctx, ids[i], []byte("tiny"), client.PutOptions{Accepted: true}); err != nil {
			t.Fatal(i, err)
		}
	}
	cache := client.NewSubscriptionStore(reader, 8<<20)
	defer cache.Close()
	for i, id := range ids {
		if b, _, err := cache.Get(ctx, id); err != nil || string(b) != "tiny" {
			t.Fatal(i, string(b), err)
		}
	}
	s.objectSubscriptions.mu.Lock()
	count := s.objectSubscriptions.count
	s.objectSubscriptions.mu.Unlock()
	if count != n {
		t.Fatalf("cache evicted within charged byte budget: watches=%d want=%d", count, n)
	}
	for _, i := range []int{0, n / 2, n - 1} {
		if b, _, err := cache.Get(ctx, ids[i]); err != nil || string(b) != "tiny" {
			t.Fatal(i, string(b), err)
		}
	}
	cache.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.objectSubscriptions.mu.Lock()
		count = s.objectSubscriptions.count
		s.objectSubscriptions.mu.Unlock()
		if count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cache close retained watches", count)
		}
		time.Sleep(time.Millisecond)
	}
}
