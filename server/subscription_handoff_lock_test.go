// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep the real protocol handler and its real key/range/node mutexes, but make
// handoff admission explicit rather than depending on planner timing or sleeps.
func subscriptionLockFixture(t *testing.T, inherited bool) (*Server, *Bucket, principal, *wsSession, client.Message, *rangeTxn) {
	t.Helper()
	s := storageTestServer(t)
	addTestVolume(t, s, "subscription-a", "hdd", 8<<20)
	addTestVolume(t, s, "subscription-b", "hdd", 8<<20)
	source, _ := createProtocolBucket(t, s, "subscription-source")
	p := userPrincipal(t, s)
	object := volume.ObjectID{17}
	if _, err := source.Put(context.Background(), p, object, []byte("seed"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	b := source
	if inherited {
		b, _ = createProtocolBucket(t, s, "subscription-child")
		if err := referenceAdminClone(t, s, source, b); err != nil {
			t.Fatal(err)
		}
	}
	// Model an existing unpinned cohort, as used by deployed multi-volume buckets.
	unpinTestBucket(t, s, b)
	if err := s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	description := b.storageDescription()
	description.LocalVolumes = nil
	b.mu.Lock()
	b.setDescription(description)
	b.mu.Unlock()
	for _, v := range b.volumesFor(b.storageDescription()) {
		if err := v.WarmKeyMembership(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !b.membershipReadCouldSkip(volume.Key{Bucket: b.ID(), Object: object}) {
		t.Fatalf("fixture must exercise guarded key selection: cohort=%d description=%+v", len(b.volumesFor(b.storageDescription())), b.storageDescription())
	}
	// This facade swaps private routing managers. Stop serving background
	// workers first, so statistics never races the test-owned pointer swap.
	s.cancel()
	s.workers.Wait()
	// The local handler facade has an independent lifetime; no serving loops
	// are restarted, and Close still cancels this test-owned context.
	s.ctx, s.cancel = context.WithCancel(context.Background())
	previousReplicas := s.replicas
	s.replicas = newReplicaManager(s)
	node := client.ID{1}
	txn := &rangeTxn{plan: rangePlan{Source: node, Target: client.ID{2}, Before: client.MapPatch{Bucket: client.ID(b.ID())}, Moving: client.RangeEntry{PrefixBits: 0}}}
	r := &rangeManager{server: s, node: node, txns: map[[32]byte]*rangeTxn{{1}: txn}}
	priorScopes := s.scopes
	s.scopes = r
	t.Cleanup(func() { s.scopes = priorScopes; s.replicas = previousReplicas })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	ws := &wsSession{server: s, ctx: ctx, authorization: &connectionAuthorization{bucket: b, bucketID: b.ID()}, done: make(chan struct{}), responses: make(chan []byte, 8)}
	t.Cleanup(func() { s.objectSubscriptions.closeSession(ws) })
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.B = append(e.B, object[:]...)
	e.U64(0)
	e.U64(0)
	e.ID(client.ID{})
	e.ID(client.NewRequestID())
	e.Bool(false)
	e.U64(0)
	e.U64(0)
	e.Bool(false)
	m := client.Message{Kind: client.Request, Opcode: client.ObjectSubscribe, ID: client.NewRequestID(), Body: e.B}
	return s, b, p, ws, m, txn
}

//go:noinline
func subscriptionHandoffProbe(s *Server, m client.Message, ws *wsSession, p principal, done chan<- error) {
	raw, status, err := s.executeObjectSubscription(m, ws, p)
	if err == nil && (status != 200 || !bytes.HasSuffix(raw, []byte("seed"))) {
		err = client.ErrProtocol
	}
	done <- err
}

func awaitSubscriptionLockStack(t *testing.T, contains string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	buf := make([]byte, 128<<10)
	for {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf))
			continue
		}
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.Contains(stack, "subscriptionHandoffProbe") || !strings.Contains(stack, contains) || !strings.Contains(stack, "sync.") {
				continue
			}

			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscription never reached expected lock wait %q", contains)
		}
		runtime.Gosched()
	}
}

func TestSubscriptionKeyWaitDoesNotHoldHandoffLease(t *testing.T) {
	for _, fence := range []bool{false, true} {
		name := "unchanged"
		if fence {
			name = "key-released"
		}
		t.Run(name, func(t *testing.T) {
			s, b, p, ws, m, txn := subscriptionLockFixture(t, false)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{17}}
			keyGuard := stripelock.Lock(stripelock.Object(key.Bucket, key.Object))
			releaseKey := keyGuard.Close
			defer func() {
				if releaseKey != nil {
					releaseKey()
				}
			}()
			done := make(chan error, 1)
			go subscriptionHandoffProbe(s, m, ws, p, done)
			awaitSubscriptionLockStack(t, "stripelock.Acquire")
			// This is the fence's actual node->lease order. TryLock makes a
			// regression fail without deadlocking and hiding the evidence.
			s.opMu.Lock()
			canFence := txn.lease.TryLock()
			if canFence {
				if fence {
					s.scopes.mu.Lock()
					txn.cut = &keyCut{Through: volume.ObjectID{17}}
					s.scopes.mu.Unlock()
				}
				txn.lease.Unlock()
			}
			s.opMu.Unlock()
			releaseKey()
			releaseKey = nil
			err := <-done
			if !canFence {
				t.Fatal("SUBSCRIBE kept a range lease while waiting for the object key; a fence and queued writer would deadlock")
			}
			assertSubscriptionHandoffOutcome(t, s, fence, err)
		})
	}
}

func assertSubscriptionHandoffOutcome(t *testing.T, s *Server, fence bool, err error) {
	t.Helper()
	if !fence {
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	if redirect, ok := err.(*objectRedirect); !ok || !redirect.temporary {
		t.Fatalf("released snapshot must return a temporary redirect, got %v", err)
	}
	s.objectSubscriptions.mu.Lock()
	count := s.objectSubscriptions.count
	s.objectSubscriptions.mu.Unlock()
	if count != 0 {
		t.Fatal("subscription registered after its key was released")
	}
}

func TestInheritedSubscriptionNodeWaitDoesNotHoldHandoffLease(t *testing.T) {
	for _, fence := range []bool{false, true} {
		name := "unchanged"
		if fence {
			name = "key-released"
		}
		t.Run(name, func(t *testing.T) {
			s, b, p, ws, m, txn := subscriptionLockFixture(t, true)
			identity := b.ID()
			identityGuard := stripelock.Lock(stripelock.Identity(identity[:]))
			locked := true
			defer func() {
				if locked {
					identityGuard.Close()
				}
			}()
			done := make(chan error, 1)
			go subscriptionHandoffProbe(s, m, ws, p, done)
			awaitSubscriptionLockStack(t, "stripelock.Acquire")
			canFence := txn.lease.TryLock()
			if canFence {
				if fence {
					s.scopes.mu.Lock()
					txn.cut = &keyCut{Through: volume.ObjectID{17}}
					s.scopes.mu.Unlock()
				}
				txn.lease.Unlock()
			}
			identityGuard.Close()
			locked = false
			err := <-done
			if !canFence {
				t.Fatal("inherited SUBSCRIBE kept a range lease while waiting for node admission; the handoff fence would deadlock")
			}
			assertSubscriptionHandoffOutcome(t, s, fence, err)
		})
	}
}

func TestSubscriptionNativeSnapshotDoesNotWaitForRangeAdministration(t *testing.T) {
	for _, busy := range []string{"manager", "lease"} {
		t.Run(busy, func(t *testing.T) {
			s, b, _, _, _, txn := subscriptionLockFixture(t, false)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{17}}
			store, _, found, err := b.selectVolume(b.storageDescription(), key, volume.ID{}, false)
			if err != nil || !found {
				t.Fatal("snapshot owner", found, err)
			}
			h, err := store.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			var unlock func()
			if busy == "manager" {
				s.scopes.mu.Lock()
				unlock = s.scopes.mu.Unlock
			} else {
				txn.lease.Lock()
				unlock = txn.lease.Unlock
			}
			defer unlock()
			result := make(chan error, 1)
			go func() {
				release, err := s.scopes.guardSnapshot(key.Bucket, key.Object)
				if release != nil {
					release()
				}
				result <- err
			}()
			select {
			case err = <-result:
				if statusOf(err) != 503 {
					t.Fatalf("busy %s must require snapshot retry, got %v", busy, err)
				}
			case <-time.After(time.Second):
				t.Fatal("native snapshot waited for range administration while retaining its Volume read handle")
			}
			// A reserve transition can now obtain its native write handle without
			// first dropping the range manager mutex it already legitimately owns.
			h.Close()
			writable := make(chan error, 1)
			go func() {
				w, err := store.Open(true)
				if err == nil {
					w.Close()
				}
				writable <- err
			}()
			select {
			case err = <-writable:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("snapshot retry retained its native read handle")
			}
		})
	}
}
