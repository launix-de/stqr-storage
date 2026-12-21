// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"

	"testing"
)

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
