// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectAdmissionPreparedQuotaOutlivesMaskAndRestoresOnce(t *testing.T) {
	s, b, _, v, _ := parallelAdmissionFixture(t, true, "logical", 128<<10)
	p := quotaPrincipal(t, s)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 43}}
	request := volume.ID(client.NewRequestID())
	opts := volume.Options{Accepted: true, RequestID: request}
	old := volume.Info{Deleted: true}
	ticket, e := s.reserveMutationQuota(b, b.storageDescription(), v.Identity().VolumeID, key, 0x0102, 0, 80<<10, old, false, opts, mutationLogicalQuota)
	if e != nil {
		t.Fatal(e)
	}
	opts.AdmissionTag = ticket.tag
	a, e := acquireObjectAdmission(context.Background(), b, p, key.Object, request, true, nil)
	if e != nil {
		t.Fatal(e)
	}
	h, e := v.OpenGuarded(true, a.guard)
	if e != nil {
		a.Close()
		t.Fatal(e)
	}
	binding := volume.ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}}
	_, e = h.PrepareMutation(1, key, 0, 80<<10, bytes.NewReader(bytes.Repeat([]byte{7}, 80<<10)), nil, opts, binding)
	h.Close()
	a.Close()
	if e != nil {
		t.Fatal(e)
	}
	if e = s.retainPendingMutationQuota(request, key, 0, ticket); e != nil {
		t.Fatal(e)
	}
	assertObjectStripeFree(t, key, true)
	if _, e = s.pendingMutationQuota(request, volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 44}}); !errors.Is(e, volume.ErrRequestID) {
		t.Fatal("wrong key reused prepared quota", e)
	}
	if _, e = s.reserveMutationQuota(b, b.storageDescription(), v.Identity().VolumeID, volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 45}}, 0x0102, 0, 80<<10, old, false, volume.Options{Accepted: true}, mutationLogicalQuota); !errors.Is(e, volume.ErrFull) {
		t.Fatal("ACK gap donated prepared quota", e)
	}
	// A new serving instance reconstructs aggregate reservations from unresolved
	// native metadata once; it never relies on the departed process's RAM table.
	recovery := &Server{control: s.control, volumes: s.volumes, bucketsByID: map[volume.ID]*Bucket{}}
	recovery.memory.pool = s.memoryBudgetPool()
	recovery.placement.Store(s.placement.Load())
	recoveredBucket := &Bucket{server: recovery, description: b.storageDescription()}
	recovery.bucketsByID[b.ID()] = recoveredBucket
	if e = recovery.restorePendingMutationQuotas(context.Background()); e != nil {
		t.Fatal(e)
	}
	if e = recovery.restorePendingMutationQuotas(context.Background()); e != nil {
		t.Fatal(e)
	}
	recoveredBucket.usage.mu.Lock()
	growth, tickets := recoveredBucket.usage.reservedGrowth, recoveredBucket.usage.activeTickets
	recoveredBucket.usage.mu.Unlock()
	if growth != 80<<10 || tickets != 1 {
		t.Fatal("recovery lost or doubled pending growth", growth, tickets)
	}
	if recovery.pendingMutationGrowth(b.ID()) != 80<<10 {
		t.Fatal("pending aggregate missing")
	}
	recoveredBucket.usage.mu.Lock()
	busy := recovery.rollbackRestoredMutationQuotas(v)
	recoveredBucket.usage.mu.Unlock()
	if statusOf(busy) != 503 || recovery.pendingMutationGrowth(b.ID()) != 80<<10 {
		t.Fatal("busy rollback donated unresolved quota", busy)
	}
	if e = recovery.rollbackRestoredMutationQuotas(v); e != nil {
		t.Fatal(e)
	}
	if recovery.pendingMutationGrowth(b.ID()) != 0 || s.pendingMutationGrowth(b.ID()) != 80<<10 {
		t.Fatal("rollback crossed serving-instance ownership")
	}
	if e = recovery.restorePendingMutationQuotas(context.Background(), v); e != nil {
		t.Fatal("retry after abandoned exposure", e)
	}

	// Explicit native abort is proof of nonpublication; a timeout alone would not
	// permit either instance to refund this semantic reservation.
	h, e = v.Open(true)
	if e != nil {
		t.Fatal(e)
	}
	e = h.AbortReplica(request, binding)
	h.Close()
	if e != nil {
		t.Fatal(e)
	}
	if !s.finishPendingMutationQuota(request, key, volume.Info{Deleted: true}, volume.ErrPrecondition) {
		t.Fatal("original pending ticket missing")
	}
	if s.finishPendingMutationQuota(request, key, volume.Info{}, nil) {
		t.Fatal("pending settled twice")
	}
	if !recovery.finishPendingMutationQuota(request, key, volume.Info{Deleted: true}, volume.ErrPrecondition) {
		t.Fatal("recovered pending ticket missing")
	}
	assertParallelReservationsEmpty(t, s, b)
	recoveredBucket.usage.mu.Lock()
	growth, tickets = recoveredBucket.usage.reservedGrowth, recoveredBucket.usage.activeTickets
	recoveredBucket.usage.mu.Unlock()
	if growth != 0 || tickets != 0 {
		t.Fatal("abort leaked recovered reservation", growth, tickets)
	}
}

func TestObjectAdmissionConsumedSourceRewindsOnlyAfterDefiniteLateMask(t *testing.T) {
	s, b, _, v, _ := parallelAdmissionFixture(t, true, "physical", 1<<20)
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	var injected atomic.Bool
	if e := v.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		reserved, e := actual(change)
		if e == nil && change.AdmissionTag != 0 && injected.CompareAndSwap(false, true) {
			return reserved, &volume.StripeRequirementsError{Writes: []stripelock.Index{17}}
		}
		return reserved, e
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); e != nil {
		t.Fatal(e)
	}
	data := bytes.Repeat([]byte("replay-immutable-input"), 5000)
	key := volume.ObjectID{31: 47}
	before := v.IOStats()
	if _, e := b.PutReader(context.Background(), quotaPrincipal(t, s), key, bytes.NewReader(data), uint64(len(data)), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); e != nil {
		t.Fatal(e)
	}
	got, _, e := b.Get(context.Background(), quotaPrincipal(t, s), key)
	if e != nil || !bytes.Equal(got, data) {
		t.Fatal("late retry lost body", len(got), e)
	}
	if !injected.Load() {
		t.Fatal("negative control did not reach native admission")
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("retry introduced Sync")
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestObjectAdmissionTicketMemoryFollowsPendingAndQuarantine(t *testing.T) {
	s := &Server{}
	s.memory.pool = memorybudget.New(4096)
	device := volume.ID{15: 9}
	request := volume.ID{15: 10}
	key := volume.Key{Bucket: volume.ID{15: 11}, Object: volume.ObjectID{31: 12}}
	ticket, e := s.reservePhysicalQuotaTicket(device)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.retainPendingMutationQuota(request, key, 0, ticket); e != nil {
		t.Fatal(e)
	}
	used, _ := s.memory.pool.Usage()
	if used != quotaTicketMemoryBytes {
		t.Fatal("pending descriptor uncharged", used)
	}
	// The request and its socket can disappear; this semantic ticket has its own
	// node credit, independent of a connection scope or a response-buffer cleanup.
	if !s.finishPendingMutationQuota(request, key, volume.Info{}, nil) {
		t.Fatal("pending ticket missing")
	}
	used, _ = s.memory.pool.Usage()
	if used != 0 {
		t.Fatal("settlement retained descriptor", used)
	}
	ticket, e = s.reservePhysicalQuotaTicket(device)
	if e != nil {
		t.Fatal(e)
	}
	s.parallelQuota.mu.Lock()
	ticket.physical = map[volume.ID]uint64{key.Bucket: 1}
	s.parallelQuota.physical = map[volume.ID]uint64{key.Bucket: 1}
	s.parallelQuota.mu.Unlock()
	s.finishPhysicalQuotaTicket(ticket, volume.ErrRecovery)
	used, _ = s.memory.pool.Usage()
	if used != quotaTicketMemoryBytes {
		t.Fatal("uncertainty donated descriptor credit", used)
	}
	s.publishQuotaUsageSnapshot(device, volume.StorageSnapshot{})
	used, _ = s.memory.pool.Usage()
	if used != 0 {
		t.Fatal("exact accounting retained quarantine descriptor", used)
	}
	s.memory.pool.SetLimit(1)
	if _, e = s.reservePhysicalQuotaTicket(device); statusOf(e) != 503 {
		t.Fatal("descriptor pressure did not backpressure before ticket install", e)
	}
	s.parallelQuota.mu.Lock()
	live := len(s.parallelQuota.slots)
	s.parallelQuota.mu.Unlock()
	if live != 0 {
		t.Fatal("pressure left installed ticket", live)
	}
}

// The initial native admission-observer publication owns the real metadata
// mutex but no object/page stripes. A payload transaction is unsuitable here:
// its shared-pool W slots may alias the reader's identity or object R slots,
// making the fixture test a legitimate stripe wait instead of metadata wait.
// Release and callback completion are explicit on every exit.
type nativeMetadataBarrier struct{ release func() }

func (b *nativeMetadataBarrier) Close() error { b.release(); return nil }
func holdNativeMetadata(t *testing.T, s *Server, v *volume.Volume) *nativeMetadataBarrier {
	t.Helper()
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var enteredOnce, releaseOnce sync.Once
	go func() {
		e := v.SetAdmission(actual, func(snapshot volume.StorageSnapshot) {
			s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot)
			enteredOnce.Do(func() { close(entered) })
			<-release
		})
		done <- e
		close(done)
	}()
	b := &nativeMetadataBarrier{release: func() {
		releaseOnce.Do(func() { close(release) })
		select {
		case e := <-done:
			if e != nil {
				t.Error("native metadata barrier", e)
			}
		case <-time.After(3 * time.Second):
			t.Error("native barrier cleanup blocked")
		}
	}}
	t.Cleanup(func() { b.Close() })
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		b.Close()
		t.Fatal("native metadata callback not reached")
	}
	return b
}
