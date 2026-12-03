// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func referenceAdmissionPrincipal(t *testing.T, s *Server) principal {
	p := quotaPrincipal(t, s)
	p.internalCoordination = true
	p.frontendPermission = BucketRead
	return p
}

func referenceAdmissionLink(b, peer *Bucket) func() {
	b.mu.Lock()
	old := b.description
	linked := old
	linked.ClonePeers = []BucketClonePeer{{Bucket: peer.ID().String()}}
	b.setDescription(linked)
	b.mu.Unlock()
	return func() { b.mu.Lock(); b.setDescription(old); b.mu.Unlock() }
}

// Preserve random request identities while selecting their lock requirement.
// This also exercises collision coalescing of object and request slots.
func referenceRequestAtStripe(index stripelock.Index) volume.ID {
	id := volume.ID(client.NewRequestID())
	word := binary.BigEndian.Uint64(id[8:])
	binary.BigEndian.PutUint64(id[8:], word&^uint64(stripelock.Count-1)|uint64(index))
	return id
}

//go:noinline
func referenceAdmissionWrite(b *Bucket, p principal, object volume.ObjectID, payload []byte, options volume.Options, done chan<- error) {
	_, err := b.Put(context.Background(), p, object, payload, options)
	done <- err
}

func TestReferenceSharedAdmissionColdCloneDoesNotBlockIndependentVolume(t *testing.T) {
	referenceColdCloneAdmission(t, false)
}

func TestReferenceSharedAdmissionCollisionResumesAfterPublisher(t *testing.T) {
	referenceColdCloneAdmission(t, true)
}

func referenceColdCloneAdmission(t *testing.T, collision bool) {
	s, a, b, va, vb := parallelAdmissionFixture(t, false, "logical", 0, !collision)
	p := referenceAdmissionPrincipal(t, s)
	root := volume.ObjectID(client.ObjectReferenceRootID())
	var firstOptions, otherOptions volume.Options
	var otherObject volume.ObjectID
	for attempt := 0; ; attempt++ {
		firstStripe := stripelock.Object(a.ID(), root)
		if collision {
			bucketID := b.ID()
			firstStripe = stripelock.Identity(bucketID[:])
		}
		firstOptions = volume.Options{Accepted: true, WholeObject: true, RequestID: referenceRequestAtStripe(firstStripe)}
		admission, err := acquireObjectAdmission(context.Background(), a, p, root, firstOptions.RequestID, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		actor, _ := bucketID(p.User.ID)
		conflict := admission.guard.Covers(stripelock.Identity(actor[:]), true) || admission.guard.Covers(stripelock.Object(b.ID(), volume.ObjectID{}), true) || admission.guard.Covers(s.inventoryStripe(), true)
		if !collision && !parallelNativeDomainDisjoint(admission.guard, vb) {
			conflict = true
		}
		if conflict && !collision {
			// Initial identities and any B metadata/payload page can legitimately
			// alias the paused fixed-root mask. Select a cohort whose complete
			// small-volume page domain proves independent native progress.
			admission.Close()
			if attempt == 31 {
				t.Fatal("could not construct independent native cohort")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, a, b, va, vb = parallelAdmissionFixture(t, false, "logical", 0, !collision)
			p = referenceAdmissionPrincipal(t, s)
			continue
		}
		for i := stripelock.Index(0); i < stripelock.Count; i++ {
			if admission.guard.Covers(i, false) {
				continue
			}
			otherObject = volume.ObjectID{130}
			bucketID := b.ID()
			binary.BigEndian.PutUint64(otherObject[24:], binary.BigEndian.Uint64(bucketID[8:])^uint64(i))
			otherOptions = parallelOpts()
			otherOptions.RequestID = referenceRequestAtStripe(i)
			break
		}
		admission.Close()
		if otherOptions.RequestID == (volume.ID{}) {
			t.Fatal("no independent stripe")
		}
		break
	}
	old := []byte("old holders")
	if _, err := a.Put(context.Background(), p, root, old, parallelOpts()); err != nil {
		t.Fatal(err)
	}
	unlink := referenceAdmissionLink(a, b)
	defer unlink()
	a.usage.mu.Lock()
	a.usage.valid = false
	a.usage.mu.Unlock()
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("new holders")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	first := make(chan error, 1)
	go func() {
		_, err := a.mutateUnmetered(context.Background(), p, root, 0x0108, 0, 11, gate, old, firstOptions)
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reference did not reach payload without a COW scan")
	}
	other := make(chan error, 1)
	otherPrincipal := quotaPrincipal(t, s)
	otherPayload := []byte("independent")
	if !collision {
		// Keep the full-page payload assertion alongside the complete native
		// page-domain proof above: descriptor metadata can need a physical
		// writer too, so alignment alone never proves independent admission.
		otherPayload = bytes.Repeat([]byte{0x49}, 2*volume.PageSize)
	}
	checkOther := func() {
		t.Helper()
		got, _, err := b.Get(context.Background(), otherPrincipal, otherObject)
		if err != nil || !bytes.Equal(got, otherPayload) {
			t.Fatal("independent payload mismatch", len(got), err)
		}
	}
	go referenceAdmissionWrite(b, otherPrincipal, otherObject, otherPayload, otherOptions, other)
	if collision {
		// Positive control: this request must wait on the publisher's exclusive
		// alias of its bucket-identity reader, despite independent payload keys.
		stack := make([]byte, 1<<20)
		deadline := time.Now().Add(3 * time.Second)
		for {
			n := runtime.Stack(stack, true)
			if n == len(stack) {
				stack = make([]byte, len(stack)*2)
				continue
			}
			found := false
			for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
				if strings.Contains(frame, "referenceAdmissionWrite") && strings.Contains(frame, "stripelock.Acquire") {
					found = true
					break
				}
			}
			if found {
				break
			}
			select {
			case err := <-other:
				t.Fatal("colliding writer crossed publisher", err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("colliding writer never reached stripe wait")
			}
			runtime.Gosched()
		}
	} else {
		awaitParallel(t, other)
		checkOther() // The exact independent bytes are readable while A is paused.
	}
	a.usage.mu.Lock()
	admissions, tickets, reserved, valid := a.usage.activeAdmissions, a.usage.activeTickets, a.usage.reservedGrowth, a.usage.valid
	a.usage.mu.Unlock()
	if admissions != 1 || tickets != 1 || reserved != 0 || valid {
		t.Fatal("unknown usage was invented or admission untracked", admissions, tickets, reserved, valid)
	}
	s.parallelQuota.mu.Lock()
	ticket := onlyQuotaTicketForVolume(&s.parallelQuota, va.Identity().VolumeID)
	s.parallelQuota.mu.Unlock()
	if ticket == nil || ticket.kind != mutationPhysicalOnlyQuota {
		t.Fatal("missing independent physical admission ticket")
	}
	stats := make(chan error, 1)
	go func() { _, err := a.logicalUsage(); stats <- err }()
	select {
	case err := <-stats:
		if statusOf(err) != 503 {
			t.Fatal("cold logical query did not report unknown", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cold usage waited for a publisher's Volume lock")
	}

	// Shared admission still pins configuration/placement for the whole operation.
	admin := make(chan struct{})
	go func() { id := a.ID(); g := stripelock.Lock(stripelock.Identity(id[:])); g.Close(); close(admin) }()
	select {
	case <-admin:
		t.Fatal("exclusive admin crossed reference publisher")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	if collision {
		awaitParallel(t, other)
		checkOther()
	}
	select {
	case <-admin:
	case <-time.After(3 * time.Second):
		t.Fatal("admin did not resume")
	}
	assertParallelReservationsEmpty(t, s, a)
	if va.IOStats().SyncOps != beforeA.SyncOps || vb.IOStats().SyncOps != beforeB.SyncOps {
		t.Fatal("accepted references introduced a Sync")
	}
	a.usage.mu.Lock()
	valid = a.usage.valid
	a.usage.mu.Unlock()
	if valid {
		t.Fatal("unknown inherited usage became an invented total")
	}
	unlink()
	// Exact reconstruction is still available on an explicit subsequent query.
	got, err := a.logicalUsage()
	if err != nil || got != uint64(4+11) {
		t.Fatal("logical reconstruction lost root delta", got, err)
	}
}

func TestReferenceSharedAdmissionKnownUsageAndFailureSettlement(t *testing.T) {
	for _, cold := range []bool{false, true} {
		t.Run(map[bool]string{false: "known", true: "unknown"}[cold], func(t *testing.T) {
			s, a, b, va, _ := parallelAdmissionFixture(t, false, "logical", 0)
			p := referenceAdmissionPrincipal(t, s)
			root := volume.ObjectID(client.ObjectReferenceRootID())
			old := []byte("old")
			if _, err := a.Put(context.Background(), p, root, old, parallelOpts()); err != nil {
				t.Fatal(err)
			}
			if !cold {
				if _, e := a.primeLogicalUsage(); e != nil {
					t.Fatal("known scalar fixture", e)
				}
			}
			restore := referenceAdmissionLink(a, b)
			defer restore()
			a.usage.mu.Lock()
			before := a.usage.bytes
			if cold {
				a.usage.valid = false
			}
			a.usage.mu.Unlock()
			syncs := va.IOStats().SyncOps
			_, err := a.CAS(context.Background(), p, root, 0, old, []byte("larger holders"), volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())})
			if err != nil {
				t.Fatal(err)
			}
			assertParallelReservationsEmpty(t, s, a)
			a.usage.mu.Lock()
			valid, used := a.usage.valid, a.usage.bytes
			a.usage.mu.Unlock()
			if valid == cold || !cold && used != before-uint64(len(old))+14 {
				t.Fatal("logical settlement", valid, used, before)
			}
			_, err = a.CAS(context.Background(), p, root, 0, old, []byte("rejected"), volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())})
			if !errors.Is(err, volume.ErrPrecondition) {
				t.Fatal("CAS mismatch", err)
			}
			assertParallelReservationsEmpty(t, s, a)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err = a.CAS(ctx, p, root, 0, nil, nil, parallelOpts()); !errors.Is(err, context.Canceled) {
				t.Fatal("cancel", err)
			}
			assertParallelReservationsEmpty(t, s, a)
			if va.IOStats().SyncOps != syncs {
				t.Fatal("reference settlement started Sync")
			}
		})
	}
}

func TestReferenceSharedAdmissionEligibilityIsPrivateAndUnlimited(t *testing.T) {
	s, a, b, _, _ := parallelAdmissionFixture(t, false, "logical", 0)
	root := volume.ObjectID(client.ObjectReferenceRootID())
	p := referenceAdmissionPrincipal(t, s)
	restore := referenceAdmissionLink(a, b)
	defer restore()
	if !s.parallelMutationCandidate(a, p, root) {
		t.Fatal("missing private positive control")
	}
	if s.parallelMutationCandidate(a, quotaPrincipal(t, s), root) || s.parallelMutationCandidate(a, p, volume.ObjectID{42}) {
		t.Fatal("external or user object entered clone exception")
	}
	a.mu.Lock()
	d := a.description
	finite := d
	finite.Policy.Limits.Unlimited = false
	finite.Policy.Limits.Absolute = 1 << 20
	a.setDescription(finite)
	a.mu.Unlock()
	if s.parallelMutationCandidate(a, p, root) {
		t.Fatal("finite clone quota bypassed inherited usage")
	}
	a.mu.Lock()
	physical := d
	physical.Policy.Limits.Accounting = "physical"
	a.setDescription(physical)
	a.mu.Unlock()
	if s.parallelMutationCandidate(a, p, root) {
		t.Fatal("physical quota entered logical-only exception")
	}
	a.mu.Lock()
	a.setDescription(d)
	a.mu.Unlock()
}

func TestReferenceSharedAdmissionStillUsesPhysicalGuaranteeAdmission(t *testing.T) {
	s, a, b, va, _ := parallelAdmissionFixture(t, false, "logical", 0)
	p := referenceAdmissionPrincipal(t, s)
	root := volume.ObjectID(client.ObjectReferenceRootID())
	old := []byte("old holders")
	if _, err := a.Put(context.Background(), p, root, old, parallelOpts()); err != nil {
		t.Fatal(err)
	}
	restore := referenceAdmissionLink(a, b)
	defer restore()
	a.usage.mu.Lock()
	a.usage.valid = false
	a.usage.mu.Unlock()
	// Model another bucket's remaining guarantee using the engine's exact
	// admission contract. A physical-only ticket must never bypass this callback.
	protected := va.Stats().AdmissionFreePhysical
	actual := s.quotaAdmission(va, client.ID(va.Identity().VolumeID))
	called := false
	if err := va.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		reserve, err := actual(change)
		if err != nil {
			return reserve, err
		}
		s.parallelQuota.mu.Lock()
		ticket := s.parallelQuota.slots[change.AdmissionTag]
		s.parallelQuota.mu.Unlock()
		if ticket == nil || ticket.kind != mutationPhysicalOnlyQuota {
			return 0, errors.New("physical-only mutation bypassed quota ticket")
		}
		called = true
		return max(reserve, protected), nil
	}); err != nil {
		t.Fatal(err)
	}
	before := va.IOStats()
	_, err := a.CAS(context.Background(), p, root, 0, old, bytes.Repeat([]byte{'x'}, 128<<10), volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())})
	// Existing range-capacity recovery can turn engine ENOSPC into a 503
	// handoff retry. Neither result may publish bytes or consume the guarantee.
	if (!errors.Is(err, volume.ErrFull) && statusOf(err) != 503) || !called {
		t.Fatal("reference consumed reserved physical space", called, err)
	}
	assertParallelReservationsEmpty(t, s, a)
	got, _, err := a.Get(context.Background(), p, root)
	if err != nil || !bytes.Equal(got, old) {
		t.Fatal("rejected reference changed bytes", len(got), err)
	}
	if va.IOStats().SyncOps != before.SyncOps {
		t.Fatal("507 path started Sync")
	}
}
