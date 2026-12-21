// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"slices"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestJoinAdmissionSurvivesReplay(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	writer, coordinator := a, b
	if a.node.cfg.Node.ID > b.node.cfg.Node.ID {
		writer, coordinator = b, a
	}
	addTestVolume(t, writer.node, "writer", "hdd", 16<<20)
	awaitReplicaDestinations(t, a.node, 1)
	created := createQuotaBucket(t, a.node, "live", "physical", 0, 1<<20)
	id := created.ID()
	actor := quotaPrincipal(t, a.node)

	// Pause an actual RESERVE on the current owner. The new participant
	// has not yet joined and the old map is still authoritative.
	c := coordinator.node.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	l := coordinator.node.control.ledger
	l.mu.Lock()
	ids := membershipIDs(l.current.Membership)
	l.mu.Unlock()
	ids = append(ids, client.NewRequestID())
	slices.SortFunc(ids, func(a, b client.ID) int { return bytes.Compare(a[:], b[:]) })
	claim, err := l.beginRequest(controlMembership, ids)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := marshalControlClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writer.node.control.execute(client.PeerControlReserve, wire, claim.Round.Initiator); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if i > 0 {
			writer = restartDaemonTestNode(t, writer)
		}
		s := writer.node
		if activity := s.control.ledger.activity.Load(); activity == nil || !activity.Busy || activity.Round != claim.Round {
			t.Fatalf("missing durable join at step %d", i)
		}
		if s.controlBusy(client.ID(id), s.controlClaimWrites) || s.quotaControlBusy(client.ID(id)) {
			t.Fatalf("join blocked unrelated writer at step %d", i)
		}
		bucket, err := s.Bucket(id)
		if err != nil {
			t.Fatal(err)
		}
		key := volume.ObjectID{1}
		data := bytes.Repeat([]byte{7}, 4096<<i)
		if _, err := bucket.Put(s.ctx, actor, key, data, parallelOpts()); err != nil {
			t.Fatal("growing PUT", err)
		}
		if _, err := bucket.Append(s.ctx, actor, key, []byte("tail"), parallelOpts()); err != nil {
			t.Fatal("APPEND", err)
		}
		if got, _, err := bucket.Get(s.ctx, actor, key); err != nil || !bytes.Equal(got, append(data, "tail"...)) {
			t.Fatal("write lost", len(got), err)
		}
	}
}

func TestJoinAdmissionRejectsUnfencedDeparture(t *testing.T) {
	f := newControlLedgerFixture(t, 1, controlTestBase())
	p := controlJoinProposal()
	// A proposal cannot use the advertised join to replace a current member.
	p.NextMembership.Members = p.NextMembership.Members[1:]
	if _, err := new(Server).prepareSystemImage(f.ledger, p); statusOf(err) != 409 {
		t.Fatalf("unfenced departure: %v", err)
	}
	for _, kind := range []uint16{controlMembership, controlShutdown} {
		ledger := newControlLedgerFixture(t, 1, controlTestBase()).ledger
		claim, err := ledger.beginRequest(kind, []client.ID{{1}})
		if err != nil || !claim.GlobalBarrier {
			t.Fatalf("missing barrier for %d: %v", kind, err)
		}
	}
}

func TestJoinAdmissionPreservesCredits(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addTestVolume(t, a.node, "primary", "hdd", 16<<20)
	bucket := createQuotaBucket(t, a.node, "limited", "physical", 0, 1<<20)
	id := client.ID(bucket.ID())
	old := findQuota(a.node.currentSystem.Load(), id)
	third := addReplicaThirdNode(t, a)
	next := findQuota(third.node.currentSystem.Load(), id)
	if old == nil || next == nil || old.Epoch != next.Epoch || len(next.Nodes) != 3 {
		t.Fatalf("credit allocation changed: %+v -> %+v", old, next)
	}
	for _, n := range old.Nodes {
		if !slices.Contains(next.Nodes, n) {
			t.Fatal("changed live balance", n)
		}
	}
	third.node.fulfillQuotaDemand(quotaDemand{bucket: bucket.ID(), activation: true, growth: 4096})
	var total uint64
	for _, n := range []*daemonTestNode{third, a, b} {
		value, err := n.node.quotaAllowance(id)
		if err != nil || n == third && value < 4096 {
			t.Fatal("credit transfer after join", value, err)
		}
		total += value
	}
	if total != old.Limit {
		t.Fatal("credit conservation", total, old.Limit)
	}
}
