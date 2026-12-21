// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"

	"testing"
)

func TestLegacyClaimRequiresRecoveryBeforeAdmission(t *testing.T) {
	f := newControlLedgerFixture(t, 1, controlTestBase())
	c := controlJoinProposal().Claim
	c.FrozenBuckets = []client.ID{{9}}
	wire, err := marshalControlClaim(c)
	if err != errControlConflict {
		t.Fatal("legacy claim encoded", err)
	}
	r := &controlRuntime{ledger: f.ledger}
	if err = r.reserveAdmission(c, wire); err != errControlConflict {
		t.Fatal("new freeze accepted", err)
	}
	if err = f.ledger.reserve(c); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
	r.ledger = f.ledger
	if err = r.recoverLegacyClaims(); err != errControlConflict {
		t.Fatal("ignored unresolved reservation", err)
	}
	if _, err = f.ledger.abortClaim(c); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
	r.ledger = f.ledger
	if err = r.recoverLegacyClaims(); err != nil {
		t.Fatal("aborted claim revived", err)
	}
}

func TestControlPlacementClaimKeepsWritesLiveAfterReplay(t *testing.T) {
	f := newControlLedgerFixture(t, 1, controlTestBase())
	id := client.ID{9}
	claim, err := f.ledger.beginRequestWithExclusion(controlAdministration, []client.ID{{1}}, nil, []client.ID{id})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := marshalControlClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeControlClaim(wire)
	if err != nil || !equalControlClaim(claim, decoded) {
		t.Fatal("lost placement scope", err)
	}
	if err = f.ledger.reserve(decoded); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
	s := &Server{control: &controlRuntime{ledger: f.ledger}}
	if !s.blocksPlacement(f.ledger.slot.Claim, id) || s.controlBusy(id, s.controlClaimWrites) || s.quotaControlBusy(id) {
		t.Fatal("placement and data admission must be independent")
	}
}
