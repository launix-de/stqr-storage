// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"testing"
	"time"
)

func TestSystemPrepareRejectsNewGlobalChangeWithoutReserveBarrier(t *testing.T) {
	for _, kind := range []uint16{controlMembership, controlShutdown} {
		proposal := controlJoinProposal()
		proposal.Kind = kind
		if kind == controlShutdown {
			proposal.NextMembership = nil
			proposal.Claim.Required = proposal.Claim.Required[:1]
		} else {
			// A pure join leaves authority intact. Reverse the fixture to
			// exercise removal of an existing owner from the two-node base.
			base := &proposal.Claim.Base.Membership
			base.Members, proposal.NextMembership.Members = proposal.NextMembership.Members, base.Members
		}
		fixture := newControlLedgerFixture(t, 1, proposal.Claim.Base)
		// A syntactically valid old wire claim is not sufficient evidence of a
		// global drain. Rejection must occur before reading any image/volume.
		if _, err := proposal.decision(); err != nil {
			t.Fatal("invalid negative-control fixture", err)
		}
		_, err := (&Server{}).prepareSystemImage(fixture.ledger, proposal)
		if statusOf(err) != 409 {
			t.Fatal("missing global RESERVE barrier accepted", kind, err)
		}
	}
}

func TestForceExclusionWhileJournalLocked(t *testing.T) {
	l := &controlLedger{}
	s := &Server{control: &controlRuntime{ledger: l}}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, exclusion := range []*controlExclusion{nil, {}, nil} {
		l.slot = &controlSlot{Claim: controlClaim{GlobalBarrier: true, Exclusion: exclusion}}
		l.publishControlActivity()
		done := make(chan bool, 1)
		go func() { done <- s.forceFrozen() }()
		select {
		case frozen := <-done:
			if frozen != (exclusion != nil) {
				t.Fatalf("exclusion=%v frozen=%t", exclusion, frozen)
			}
		case <-time.After(time.Second):
			t.Fatal("object admission waited for the journal mutex")
		}
	}
}
