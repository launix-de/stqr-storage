// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func controlAdmissionFixture(t *testing.T) (*Server, controlClaim, []byte) {
	t.Helper()
	f := newControlLedgerFixture(t, 1, controlTestBase())
	s := &Server{volumes: map[string]*managedVolume{}}
	s.cfg.Node.ID = (client.ID{1}).String()
	s.memory.physical = 128 << 20
	s.memory.pool = memorybudget.New(16 << 20)
	s.control = &controlRuntime{server: s, ledger: f.ledger}
	t.Cleanup(s.control.closeAdmission)
	claim := controlJoinProposal().Claim
	claim.FrozenBuckets = []client.ID{{15: 47}}
	wire, err := marshalControlClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	return s, claim, wire
}
func admissionEventually(t *testing.T, test func() bool) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for !test() {
		if time.Now().After(end) {
			t.Fatal("admission barrier not reached")
		}
		time.Sleep(time.Millisecond)
	}
}
func admissionResult(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("control reserve blocked")
		return nil
	}
}
func admissionReserve(s *Server, c controlClaim, w []byte) <-chan error {
	done := make(chan error, 1)
	go func() { _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); done <- err }()
	return done
}

func TestControlAdmissionJournalHandoffReleasesPoolAndPreservesScope(t *testing.T) {
	s, c, _ := controlAdmissionFixture(t)
	// Make the semantic bucket stripe collide with the native journal key.
	// Holding that semantic W over Append would recurse into the SAME mutex.
	index := uint16(stripelock.Object(controlLogKey.Bucket, controlLogKey.Object))
	bucket := client.ID{13: 1, 14: byte(index >> 8), 15: byte(index)}
	c.FrozenBuckets = []client.ID{bucket}
	w, err := marshalControlClaim(c)
	if err != nil {
		t.Fatal(err)
	}
	j := s.control.ledger.journal
	j.mu.Lock()
	done := admissionReserve(s, c, w)
	admissionEventually(t, func() bool { return s.control.admission.Load() != nil })
	// The actual journal is paused before APPEND. Reserve must not hold any
	// pooled guard across that native I/O (even a colliding journal stripe).
	mask, err := s.controlAdmissionMask(c)
	if err != nil {
		j.mu.Unlock()
		t.Fatal(err)
	}
	acquired := make(chan struct{})
	go func() { g := stripelock.Acquire(mask); g.Close(); close(acquired) }()
	select {
	case <-acquired:
	case <-time.After(5 * time.Second):
		j.mu.Unlock()
		t.Fatal("pooled guard retained across journal")
	}
	if !s.bucketFrozen(volume.ID(c.FrozenBuckets[0])) {
		j.mu.Unlock()
		t.Fatal("RAM fence missing before journal")
	}
	if s.bucketFrozen(volume.ID{15: 48}) || s.quotaControlBusy(client.ID{15: 48}) {
		j.mu.Unlock()
		t.Fatal("unrelated scope fenced")
	}
	j.mu.Unlock()
	if err := admissionResult(t, done); err != nil {
		t.Fatal(err)
	}
	if s.control.admission.Load() != nil {
		t.Fatal("durable slot did not take ownership")
	}
	if !s.bucketFrozen(volume.ID(c.FrozenBuckets[0])) {
		t.Fatal("handoff opened a gap")
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used != 0 {
		t.Fatal("transient credit leaked", used)
	}
}

func TestControlAdmissionDrainsPrepareBeforePendingProof(t *testing.T) {
	s, c, w := controlAdmissionFixture(t)
	v, err := volume.NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	s.volumes["data"] = &managedVolume{store: v}
	// This is the same identity R admission a native PREPARE phase holds.
	var mask stripelock.Set
	mask.Add(stripelock.Identity(c.FrozenBuckets[0][:]), false)
	phase := stripelock.Acquire(mask)
	done := admissionReserve(s, c, w)
	// The control planner has entered reserve but cannot install its fence
	// until this phase closes. Publish a real pending replica in that interval.
	admissionEventually(t, func() bool {
		if s.opMu.TryLock() {
			s.opMu.Unlock()
			return false
		}
		return true
	})
	if s.control.admission.Load() != nil {
		phase.Close()
		t.Fatal("fence published without draining old phase")
	}
	h, err := v.OpenGuarded(true, phase)
	if err != nil {
		phase.Close()
		t.Fatal(err)
	}
	key := volume.Key{Bucket: volume.ID(c.FrozenBuckets[0]), Object: volume.ObjectID{31: 91}}
	// Native PREPARE takes object/request W as well; close the admission-only
	// fixture guard first and use a complete mask while reserve is blocked on it.
	h.Close()
	// Extend nonblockingly while holding the same bucket R, just as callers
	// resolve the complete mask before native entry.
	request := volume.ID{15: 92}
	var native stripelock.Set
	native.Add(stripelock.Object(key.Bucket, key.Object), true)
	native.Add(stripelock.Identity(request[:]), true)
	if !phase.TryExtend(native) {
		phase.Close()
		t.Fatal("fixture stripe collision")
	}
	h, err = v.OpenGuarded(true, phase)
	if err != nil {
		phase.Close()
		t.Fatal(err)
	}
	_, err = h.PrepareMutation(1, key, 0, 1, bytes.NewReader([]byte("x")), nil, volume.Options{RequestID: request}, volume.ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}})
	h.Close()
	phase.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := admissionResult(t, done); statusOf(err) != 503 {
		t.Fatal("pending PREPARE was not fenced", err)
	}
	if s.control.admission.Load() != nil || s.control.ledger.slot != nil {
		t.Fatal("definite pending rejection retained a new promise")
	}
	// An account-only promise does not change this object's placement/quota.
	// Its already certified PREPARE is allowed to finish after actor revocation.
	c.FrozenBuckets = nil
	w, _ = marshalControlClaim(c)
	if _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); err != nil {
		t.Fatal("account-only claim drained unrelated PREPARE", err)
	}

}

func TestControlAdmissionUnknownJournalRetainsUntilRecovery(t *testing.T) {
	s, c, w := controlAdmissionFixture(t)
	failure := &volume.PublicationError{Cause: errors.New("uncertain test I/O")}
	s.control.ledger.journal.failed = failure
	_, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator)
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if s.control.admission.Load() == nil || !s.bucketFrozen(volume.ID(c.FrozenBuckets[0])) {
		t.Fatal("unknown execution lost admission fence")
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used == 0 {
		t.Fatal("retained fence uncharged")
	}
	other := c
	other.Round.Attempt++
	otherWire, _ := marshalControlClaim(other)
	if _, err := s.control.execute(client.PeerControlReserve, otherWire, other.Round.Initiator); !errors.Is(err, errControlConflict) {
		t.Fatal("overwrote uncertain fence", err)
	}
	s.control.closeAdmission()
	used, _ = s.memoryBudgetPool().Usage()
	if used != 0 {
		t.Fatal("close leaked retained fence credit", used)
	}
}

func TestControlAdmissionDefiniteConflictReleasesMemory(t *testing.T) {
	s, c, _ := controlAdmissionFixture(t)
	c.Base.Generation++
	c.Round.Generation++
	w, _ := marshalControlClaim(c)
	if _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); !errors.Is(err, errControlConflict) {
		t.Fatal(err)
	}
	if s.control.admission.Load() != nil {
		t.Fatal("definite validation rejection retained fence")
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used != 0 {
		t.Fatal("rejected fence leaked memory", used)
	}
}

func TestControlAdmissionGlobalAndAccountOnly(t *testing.T) {
	for _, global := range []bool{false, true} {
		t.Run(map[bool]string{false: "account-only", true: "global"}[global], func(t *testing.T) {
			s, c, _ := controlAdmissionFixture(t)
			c.FrozenBuckets = nil
			c.GlobalBarrier = global
			w, _ := marshalControlClaim(c)
			if _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); err != nil {
				t.Fatal(err)
			}
			if s.bucketFrozen(volume.ID{15: 77}) != global || s.quotaControlBusy(client.ID{15: 77}) != global {
				t.Fatal("global/data scope mismatch")
			}
		})
	}
}

func TestControlAdmissionPrefixOwnerAndBudget(t *testing.T) {
	s, c, w := controlAdmissionFixture(t)
	owner := (volume.ID{15: 59}).String()
	domain := userQuotaDomain(owner)
	s.accounts.Store(&accountsIndex{image: accountsImage{Users: []account{{ID: owner}}}, byQuotaDomain: map[client.ID]int{domain: 0}})
	c.FrozenBuckets = []client.ID{domain}
	mask, err := s.controlAdmissionMask(c)
	if err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	actor, _ := parseID(owner)
	if !guard.Covers(stripelock.Identity(actor[:]), true) {
		guard.Close()
		t.Fatal("synthetic domain did not fence actual owner")
	}
	guard.Close()
	s.quotaPolicies.Store(&quotaPolicyImage{prefixDomains: map[client.ID]client.ID{{15: 47}: domain}})
	w, _ = marshalControlClaim(c)
	if _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); err != nil {
		t.Fatal(err)
	}
	if !s.bucketFrozen(volume.ID{15: 47}) || s.bucketFrozen(volume.ID{15: 48}) {
		t.Fatal("owner-domain fence lost precise prefix membership")
	}
	s2, c2, w2 := controlAdmissionFixture(t)
	s2.memory.pool.SetLimit(1)
	if _, err := s2.control.execute(client.PeerControlReserve, w2, c2.Round.Initiator); statusOf(err) != 503 {
		t.Fatal("unbudgeted descriptor admitted", err)
	}
	if s2.control.admission.Load() != nil || s2.control.ledger.slot != nil {
		t.Fatal("memory rejection changed state")
	}
}

func TestControlAdmissionFollowupQuotaFloors(t *testing.T) {
	s, _, _ := controlAdmissionFixture(t)
	f, err := s.control.prepareFollowupAdmission(controlClaim{GlobalBarrier: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.control.publishFollowupAdmission(f, nil); err == nil {
		t.Fatal("published without inventory W")
	}
	guard := stripelock.Acquire(f.mask)
	if err := s.control.publishFollowupAdmission(f, guard); err != nil {
		guard.Close()
		t.Fatal(err)
	}
	guard.Close()
	if !s.bucketFrozen(volume.ID{15: 63}) || !s.quotaControlBusy(client.ID{15: 63}) {
		t.Fatal("native floor follow-up did not fence writes")
	}
	// Dropping a failed installation draft cannot accidentally discard its
	// published uncertain fence. Retry reuses exactly the charged descriptor.
	s.control.discardFollowupAdmission(f)
	again, err := s.control.prepareFollowupAdmission(controlClaim{GlobalBarrier: true})
	if err != nil || again != f {
		t.Fatal("follow-up retry lost prior uncertainty", err)
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used == 0 {
		t.Fatal("follow-up not charged")
	}
	s.control.clearFollowupAdmission(f)
	if s.bucketFrozen(volume.ID{15: 63}) {
		t.Fatal("successful floor installation left global freeze")
	}
	used, _ = s.memoryBudgetPool().Usage()
	if used != 0 {
		t.Fatal("follow-up leaked credit", used)
	}
}

func TestControlAdmissionFollowupDoesNotHideLaterDurableSlot(t *testing.T) {
	s, c, w := controlAdmissionFixture(t)
	f, err := s.control.prepareFollowupAdmission(controlClaim{FrozenBuckets: []client.ID{{15: 88}}})
	if err != nil {
		t.Fatal(err)
	}
	g := stripelock.Acquire(f.mask)
	err = s.control.publishFollowupAdmission(f, g)
	g.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.control.execute(client.PeerControlReserve, w, c.Round.Initiator); err != nil {
		t.Fatal(err)
	}
	if !s.bucketFrozen(volume.ID(c.FrozenBuckets[0])) || !s.quotaControlBusy(c.FrozenBuckets[0]) {
		t.Fatal("old follow-up snapshot hid new durable fence")
	}
	if !s.bucketFrozen(volume.ID{15: 88}) {
		t.Fatal("reserve handoff discarded follow-up")
	}
}
