// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math"
	"sync"
	"testing"
	"time"
)

func setUsageTestOwner(t *testing.T, s *Server, b *Bucket, owner string) {
	t.Helper()
	d := b.Describe()
	d.PrefixOwnerID = owner
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
}
func usageTestIO(s *Server) volume.IOStats {
	var out volume.IOStats
	for _, v := range s.quotaVolumes() {
		n := v.IOStats()
		out.ReadOps += n.ReadOps
		out.ReadBytes += n.ReadBytes
		out.ViewReadOps += n.ViewReadOps
		out.ViewReadBytes += n.ViewReadBytes
		out.SyncOps += n.SyncOps
	}
	return out
}
func TestUserQuotaUsageCacheOnlyAndMetadataRestamp(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "account-usage", "hdd", 8<<20)
	owner := volume.ID{15: 61}.String()
	b, _ := createProtocolBucket(t, s, "owned-usage")
	if _, err := b.Put(context.Background(), userPrincipal(t, s), volume.ObjectID{31: 1}, []byte("committed"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	setUsageTestOwner(t, s, b, owner)
	b.usage.mu.Lock()
	b.usage.valid = false
	b.usage.mu.Unlock()
	before := usageTestIO(s)
	if _, err := s.userQuotaUsage(owner); statusOf(err) != 503 {
		t.Fatal("cold runtime usage must fail closed", err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("cold runtime accounting scanned media", before, after)
	}
	if n, err := b.primeLogicalUsage(); err != nil || n != 9 {
		t.Fatal(n, err)
	}
	before = usageTestIO(s)
	for range 100 {
		if n, err := s.userQuotaUsage(owner); err != nil || n != 9 {
			t.Fatal(n, err)
		}
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("hot accounting performed storage IO", before, after)
	}
	d := b.Describe()
	d.Name = "renamed-owned-usage"
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	before = usageTestIO(s)
	if n, err := s.userQuotaUsage(owner); err != nil || n != 9 {
		t.Fatal("metadata-only revision invalidated known logical count", n, err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("metadata restamp performed census", before, after)
	}
	view := &systemView{placement: s.placement.Load(), descriptions: s.bucketSnapshots()}
	before = usageTestIO(s)
	if n, err := s.plannedUserQuotaUsage(view, owner); err != nil || n != 9 {
		t.Fatal("unchanged administrative cut", n, err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("unchanged administrative cut repeated a census", before, after)
	}
	b.usage.mu.Lock()
	b.usage.bytes = math.MaxUint64
	b.usage.mu.Unlock()
	c, _ := createProtocolBucket(t, s, "owned-overflow")
	setUsageTestOwner(t, s, c, owner)
	if err := c.seedFreshUserQuotaUsage(); err != nil {
		t.Fatal(err)
	}
	c.usage.mu.Lock()
	c.usage.bytes = 1
	c.usage.mu.Unlock()
	if _, err := s.userQuotaUsage(owner); err == nil {
		t.Fatal("account total overflow accepted")
	}
}
func TestUserQuotaUsageInheritedNamespace(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "inherited-account", "hdd", 8<<20)
	parent, _ := createProtocolBucket(t, s, "usage-source")
	child, _ := createProtocolBucket(t, s, "usage-child")
	id := volume.ObjectID{31: 19}
	if _, err := parent.Put(context.Background(), userPrincipal(t, s), id, []byte("inherited"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(parent.ID()))
	e.ID(client.ID(child.ID()))
	if _, status, reply := adminBucketMessage(t, s, client.BucketClone, e.B); status != 200 {
		t.Fatal(status, reply)
	}
	owner := userPrincipal(t, s).User.ID
	setUsageTestOwner(t, s, child, owner)
	if n, err := child.primeLogicalUsage(); err != nil || n != 9 {
		t.Fatal(n, err)
	}
	if records, _, err := s.cowPhysicalPage(context.Background(), child.ID(), nil, 1); err != nil || len(records) != 0 {
		t.Fatal("test must count inherited, not physical duplicate", records, err)
	}
	before := usageTestIO(s)
	if n, err := s.userQuotaUsage(owner); err != nil || n != 9 {
		t.Fatal(n, err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("inherited runtime accounting scanned", before, after)
	}
	s.storageWarming.Store(true)
	child.usage.mu.Lock()
	child.usage.valid = false
	child.usage.mu.Unlock()
	if err := s.primeUserQuotaUsage(); err != nil {
		t.Fatal("explicit startup prime", err)
	}
	s.storageWarming.Store(false)
	if n, err := s.userQuotaUsage(owner); err != nil || n != 9 {
		t.Fatal("startup failed to populate inherited count", n, err)
	}
}
func TestUserQuotaUsageStageRequiresRoundAndScope(t *testing.T) {
	id := volume.ID{15: 71}
	round := client.RoundID{Initiator: client.ID{15: 1}, Attempt: 1}
	owner := volume.ID{15: 72}.String()
	d := BucketDescription{Schema: 3, ID: id.String(), Name: "staged", State: BucketActive, Revision: 2, PrefixOwnerID: owner, Policy: BucketPolicy{StorageStrategy: "hdd"}}
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}, control: &controlRuntime{ledger: &controlLedger{slot: &controlSlot{Claim: controlClaim{Round: round, FrozenBuckets: []client.ID{client.ID(id)}}}}}}
	b := &Bucket{server: s, description: d}
	s.bucketsByID[id] = b
	view := &systemView{descriptions: []BucketDescription{d}}
	if err := s.stageUserQuotaUsage(round, view, d, 17); err != nil {
		t.Fatal(err)
	}
	s.currentSystem.Store(view)
	wrong := round
	wrong.Attempt++
	s.promoteUserQuotaUsage(wrong, view)
	if b.usage.valid {
		t.Fatal("different round promoted unconfirmed bytes")
	}
	s.promoteUserQuotaUsage(round, view)
	if !b.usage.valid || b.usage.bytes != 17 {
		t.Fatal("same round/cut did not promote", b.usage.valid, b.usage.bytes)
	}
	// Same scope after an aborted round is insufficient: the old map belongs to
	// the discarded slot, not to the following round.
	b.usage.valid = false
	s.control.ledger.slot = &controlSlot{Claim: controlClaim{Round: round, FrozenBuckets: []client.ID{client.ID(id)}}}
	if err := s.stageUserQuotaUsage(round, view, d, 2); err != nil {
		t.Fatal(err)
	}
	s.control.ledger.slot = &controlSlot{Claim: controlClaim{Round: wrong, FrozenBuckets: []client.ID{client.ID(id)}}}
	s.promoteUserQuotaUsage(wrong, view)
	if b.usage.valid {
		t.Fatal("aborted old stage survived into a later round")
	}
	s.control.ledger.slot = &controlSlot{Claim: controlClaim{Round: round, FrozenBuckets: []client.ID{client.ID(id)}}}
	if err := s.stageUserQuotaUsage(round, view, d, 2); err != nil {
		t.Fatal(err)
	}
	b.description.Policy.StorageStrategy = "ssd"
	s.promoteUserQuotaUsage(round, view)
	if b.usage.valid {
		t.Fatal("changed logical scope promoted old count")
	}
}

func TestUserQuotaUsageFreshCreationPromotionAndMissingProof(t *testing.T) {
	id := volume.ID{15: 81}
	owner := volume.ID{15: 82}.String()
	round := client.RoundID{Initiator: client.ID{15: 1}, Attempt: 3}
	d := BucketDescription{Schema: 3, ID: id.String(), Name: "fresh-stage", State: BucketActive, Revision: 1, PrefixOwnerID: owner, Policy: BucketPolicy{StorageStrategy: "hdd"}}
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}, control: &controlRuntime{ledger: &controlLedger{slot: &controlSlot{Claim: controlClaim{Round: round}}}}}
	view := &systemView{descriptions: []BucketDescription{d}}
	if _, err := s.plannedUserQuotaUsage(view, owner); statusOf(err) != 503 {
		t.Fatal("unknown missing namespace counted as zero", err)
	}
	d.Receipts = []BucketReceipt{{Opcode: client.BucketCreateInGroup, Status: 201, Actor: owner}}
	view.descriptions = []BucketDescription{d}
	if n, err := s.plannedUserQuotaUsage(view, owner); err != nil || n != 0 {
		t.Fatal("proven fresh creation not staged", n, err)
	}
	if _, ok := s.control.ledger.slot.userQuotaUsage[id]; !ok {
		t.Fatal("new bucket had no stage before instance existed")
	}
	b := &Bucket{server: s, description: d}
	s.bucketsByID[id] = b
	s.currentSystem.Store(view)
	s.promoteUserQuotaUsage(round, view)
	if !b.usage.valid || b.usage.bytes != 0 || !b.usage.scopeKnown {
		t.Fatal("new namespace did not receive proven zero cut", b.usage.valid, b.usage.bytes, b.usage.scopeKnown)
	}
	// A matching ID whose old tombstone survives is not a fresh namespace.
	b.description.DeletionComplete = true
	if _, err := s.plannedUserQuotaUsage(view, owner); statusOf(err) != 503 {
		t.Fatal("known deleted namespace guessed empty", err)
	}
}

func TestUserQuotaUsageStageRejectsMissingWriteFence(t *testing.T) {
	id := volume.ID{15: 91}
	round := client.RoundID{Initiator: client.ID{15: 1}, Attempt: 4}
	d := BucketDescription{Schema: 3, ID: id.String(), State: BucketActive, Policy: BucketPolicy{StorageStrategy: "hdd"}}
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}, control: &controlRuntime{ledger: &controlLedger{slot: &controlSlot{Claim: controlClaim{Round: round, GlobalBarrier: true}}}}}
	s.bucketsByID[id] = &Bucket{server: s, description: d}
	view := &systemView{descriptions: []BucketDescription{d}}
	if err := s.stageUserQuotaUsage(round, view, d, 100); err == nil {
		t.Fatal("placement barrier without data write freeze certified a count")
	}
	if len(s.control.ledger.slot.userQuotaUsage) != 0 {
		t.Fatal("unfenced count was staged")
	}
}

func TestUserQuotaLogicalScopeIgnoresReplicaOnlyChanges(t *testing.T) {
	local, remote := client.ID{15: 1}, client.ID{15: 2}
	id := client.ID{15: 3}
	s := &Server{controller: &clusterController{}, control: &controlRuntime{ledger: &controlLedger{node: local}}}
	d := BucketDescription{ID: id.String(), Policy: BucketPolicy{StorageStrategy: "hdd"}}
	makeMap := func(primaryNode client.ID, replicas int, revision uint64) *placementImage {
		locations := []client.Location{{Node: primaryNode, Volume: client.ID{15: 4}, Role: 0}}
		if replicas != 0 {
			locations = append(locations, client.Location{Node: remote, Volume: client.ID{15: 5}, Role: 1})
		}
		p, err := buildPlacement([]client.MapPatch{{Bucket: id, Membership: 1, Generation: 1, Revision: revision, ToEnd: true, Entries: []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, Locations: locations}}, Addresses: []client.NodeAddress{{Node: local, Addresses: []string{"http://local:7419"}}, {Node: remote, Addresses: []string{"http://remote:7419"}}}}})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, err := s.logicalUsageScope(d, makeMap(local, 0, 1), [32]byte{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.logicalUsageScope(d, makeMap(local, 1, 2), [32]byte{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("replica copy or global revision changed primary logical ownership")
	}
	unrelated := volumeRecoveryOrigin{Complete: true, Target: local, Before: client.MapPatch{Bucket: client.ID{15: 88}}}
	unchanged, e := s.logicalUsageScope(d, makeMap(local, 0, 1), [32]byte{}, []volumeRecoveryOrigin{unrelated})
	if e != nil || unchanged != a {
		t.Fatal("unrelated recovery invalidated local logical count", e)
	}
	unrelated.Before.Bucket = id
	changed, e := s.logicalUsageScope(d, makeMap(local, 0, 1), [32]byte{}, []volumeRecoveryOrigin{unrelated})
	if e != nil || changed == a {
		t.Fatal("relevant recovery origin was ignored", e)
	}

	c, err := s.logicalUsageScope(d, makeMap(remote, 1, 3), [32]byte{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a == c {
		t.Fatal("primary moved away but old local usage remained certified")
	}
}

func TestUserQuotaHandoffCutsApplyExactNetWithoutCensus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		start   uint64
		changes []int64
		valid   bool
		want    uint64
	}{
		{"outgoing", 9, []int64{-4}, true, 5},
		{"incoming", 9, []int64{4}, true, 13},
		{"ownership-ABA-changed-size", 9, []int64{-9, 7}, true, 7},
		{"underflow", 1, []int64{-2}, false, 1},
		{"overflow", math.MaxUint64, []int64{1}, false, math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, remote, id := client.ID{15: 1}, client.ID{15: 2}, client.ID{15: 3}
			s := &Server{controller: &clusterController{}, control: &controlRuntime{ledger: &controlLedger{node: local}}, bucketsByID: map[volume.ID]*Bucket{}}
			d := BucketDescription{Schema: 3, ID: id.String(), Name: "handoff", State: BucketActive, Revision: 1, PrefixOwnerID: volume.ID{15: 9}.String(), Policy: BucketPolicy{StorageStrategy: "hdd"}}
			b := &Bucket{server: s, description: d}
			s.bucketsByID[volume.ID(id)] = b
			p, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: local, Volume: client.ID{15: 4}}}}}, Addresses: []client.NodeAddress{{Node: local, Addresses: []string{"http://local:7419"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			s.placement.Store(p)
			scope, err := b.currentLogicalUsageScope()
			if err != nil {
				t.Fatal(err)
			}
			b.usage.valid, b.usage.scopeKnown, b.usage.scope, b.usage.bytes = true, true, scope, tc.start
			var cuts []userQuotaHandoffCut
			for i, n := range tc.changes {
				source, target := remote, local
				if n < 0 {
					source, target = local, remote
					n = -n
				}
				cuts = append(cuts, userQuotaHandoffCut{Plan: rangePlan{Before: client.MapPatch{Bucket: id}, After: client.MapPatch{Bucket: id}, Source: source, Target: target}, LogicalUsed: uint64(n), Sequence: uint64(20 - i)})
			}
			// The ABA case deliberately has exactly the same before/after scope. It
			// must still apply both newly causal cuts rather than guess "already done".
			s.applyUserQuotaHandoffCuts(p, p, cuts)
			if b.usage.valid != tc.valid || b.usage.bytes != tc.want {
				t.Fatal("wrong exact net or unsafe arithmetic", b.usage.valid, b.usage.bytes, tc)
			}
			if len(s.volumes) != 0 {
				t.Fatal("fixture must have no media fallback")
			}
		})
	}
}

func quotaReadProofFixture() (volume.ID, volume.ID, volume.ID, []BucketDescription) {
	p, a, b := volume.ID{15: 101}, volume.ID{15: 102}, volume.ID{15: 103}
	l1, l2 := volume.ID{15: 111}.String(), volume.ID{15: 112}.String()
	return p, a, b, []BucketDescription{
		{Schema: 3, ID: p.String(), State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: a.String(), Link: l1, Direction: "child"}, {Bucket: b.String(), Link: l2, Direction: "child"}}},
		{Schema: 3, ID: a.String(), State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: p.String(), Link: l1, Direction: "parent"}}},
		{Schema: 3, ID: b.String(), State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: p.String(), Link: l2, Direction: "parent"}}},
	}
}
func TestUserQuotaLogicalReadProofIgnoresNewDescendants(t *testing.T) {
	p, a, b, rows := quotaReadProofFixture()
	before := buildCowTopology(rows)
	if before.err != nil {
		t.Fatal(before.err)
	}
	next := make([]BucketDescription, len(rows))
	for i, d := range rows {
		next[i] = cloneBucketDescription(d)
	}
	c := volume.ID{15: 104}
	link := volume.ID{15: 113}.String()
	next[0].ClonePeers = append(next[0].ClonePeers, BucketClonePeer{Bucket: c.String(), Link: link, Direction: "child"})
	next = append(next, BucketDescription{Schema: 3, ID: c.String(), State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: p.String(), Link: link, Direction: "parent"}}})
	after := buildCowTopology(next)
	if after.err != nil {
		t.Fatal(after.err)
	}
	for _, id := range []volume.ID{p, a, b} {
		x, _ := before.logicalReadProof(id)
		y, _ := after.logicalReadProof(id)
		if x != y {
			t.Fatal("new descendant invalidated unchanged ancestor/sibling read view", id)
		}
	}
	oldWhole, _ := before.proof(a)
	newWhole, _ := after.proof(a)
	if oldWhole == newWhole {
		t.Fatal("negative oracle requires old whole-component proof to differ")
	}
	// A token change in the READ parent is a new sharing cut even with the same IDs.
	changed := make([]BucketDescription, len(rows))
	for i, d := range rows {
		changed[i] = cloneBucketDescription(d)
	}
	changed[0].ClonePeers[0].Link = link
	changed[1].ClonePeers[0].Link = link
	token := buildCowTopology(changed)
	if token.err != nil {
		t.Fatal(token.err)
	}
	x, _ := before.logicalReadProof(a)
	y, _ := token.logicalReadProof(a)
	if x == y {
		t.Fatal("parent sharing token change was ignored")
	}
	x, _ = before.logicalReadProof(b)
	y, _ = token.logicalReadProof(b)
	if x != y {
		t.Fatal("sibling parent token changed unrelated read scope")
	}
}
func TestUserQuotaLegacyLogicalReadProofStaysConservative(t *testing.T) {
	p, a, b, rows := quotaReadProofFixture()
	rows = rows[:2]
	rows[0].ClonePeers = rows[0].ClonePeers[:1]
	rows[0].ClonePeers[0].Direction = ""
	rows[1].ClonePeers[0].Direction = ""
	before := buildCowTopology(rows)
	if before.err != nil {
		t.Fatal(before.err)
	}
	read, _ := before.logicalReadProof(p)
	whole, _ := before.proof(p)
	if read != whole {
		t.Fatal("legacy component lost whole-graph proof")
	}
	link := volume.ID{15: 114}.String()
	rows[1].ClonePeers = append(rows[1].ClonePeers, BucketClonePeer{Bucket: b.String(), Link: link})
	rows = append(rows, BucketDescription{Schema: 2, ID: b.String(), State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: a.String(), Link: link}}})
	after := buildCowTopology(rows)
	if after.err != nil {
		t.Fatal(after.err)
	}
	next, _ := after.logicalReadProof(p)
	if next == read {
		t.Fatal("legacy unknown direction was treated as ignorable descendant")
	}
}
func TestUserQuotaPreservedCOWViewsRestampKnownScalarsOnly(t *testing.T) {
	p, a, b, rows := quotaReadProofFixture()
	owner := volume.ID{15: 120}.String()
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}}
	for _, d := range rows {
		d.PrefixOwnerID = owner
		d.Policy.StorageStrategy = "hdd"
		d.Revision = 1
		id, _ := bucketID(d.ID)
		s.bucketsByID[id] = &Bucket{server: s, description: d}
	}
	for _, id := range []volume.ID{p, a, b} {
		obj := s.bucketsByID[id]
		scope, err := obj.currentLogicalUsageScope()
		if err != nil {
			t.Fatal(err)
		}
		obj.usage.valid, obj.usage.scopeKnown, obj.usage.scope, obj.usage.bytes = true, true, scope, 17
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	cuts := s.captureKnownUserQuotaViews()
	if len(cuts) != 3 {
		t.Fatal("known views not captured", len(cuts))
	}
	// P->A becomes P->B->A. The caller's administrative preservation proof
	// guarantees the surviving A bytes stayed unchanged during this edge rewrite.
	for _, id := range []volume.ID{p, a, b} {
		obj := s.bucketsByID[id]
		d := obj.Describe()
		d.Revision++
		switch id {
		case p:
			d.ClonePeers = d.ClonePeers[1:]
		case a:
			d.ClonePeers = []BucketClonePeer{{Bucket: b.String(), Link: volume.ID{15: 121}.String(), Direction: "parent"}}
		case b:
			d.ClonePeers = append(d.ClonePeers, BucketClonePeer{Bucket: a.String(), Link: volume.ID{15: 121}.String(), Direction: "child"})
		}
		obj.mu.Lock()
		obj.setDescription(d)
		obj.mu.Unlock()
	}
	if _, err := s.bucketsByID[a].observedCOWLogicalUsage(); statusOf(err) != 503 {
		t.Fatal("changed ancestry must require explicit preservation proof", err)
	}
	s.restampPreservedUserQuotaViews(cuts)
	for _, id := range []volume.ID{p, a, b} {
		if n, err := s.bucketsByID[id].observedCOWLogicalUsage(); err != nil || n != 17 {
			t.Fatal("preserved scalar lost", id, n, err)
		}
	}
	// Cold state and a concurrently changed scalar never acquire a fabricated cut.
	obj := s.bucketsByID[a]
	cuts = s.captureKnownUserQuotaViews()
	obj.usage.mu.Lock()
	obj.usage.valid = false
	obj.usage.mu.Unlock()
	s.restampPreservedUserQuotaViews(cuts)
	if obj.usage.valid {
		t.Fatal("unknown scalar rearmed")
	}
}

func TestUserQuotaUsageUnlimitedStartupDoesNotCensus(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "unlimited-warm", "hdd", 8<<20)
	actor := prefixTestUser(t, s, "unlimited-warm", -1)
	b := prefixCreate(t, s, actor, "unlimited-warm-data")
	if _, err := b.Put(context.Background(), actor, volume.ObjectID{31: 1}, []byte("keep existing bytes"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b.usage.mu.Lock()
	b.usage.valid = false
	b.usage.mu.Unlock()
	before := usageTestIO(s)
	s.storageWarming.Store(true)
	if err := s.primeUserQuotaUsage(); err != nil {
		t.Fatal(err)
	}
	s.storageWarming.Store(false)
	if after := usageTestIO(s); after != before {
		t.Fatal("unlimited admission triggered unnecessary startup inventory", before, after)
	}
	if b.usage.valid {
		t.Fatal("skipped unlimited usage was fabricated as known")
	}
	if _, err := s.userQuotaUsage(actor.User.ID); statusOf(err) != 503 {
		t.Fatal("unavailable unlimited usage reported as zero", err)
	}
	// Unlimited account admission does not remove a member's own absolute
	// logical quota: that bucket still needs a startup proof.
	d := b.Describe()
	d.Policy.Limits.Unlimited = false
	d.Policy.Limits.Accounting = "logical"
	d.Policy.Limits.Absolute = 100
	d.Policy.Version++
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	if err := s.primeUserQuotaUsage(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.userQuotaUsage(actor.User.ID); err != nil || n != uint64(len("keep existing bytes")) {
		t.Fatal("finite bucket quota skipped for unlimited account", n, err)
	}
}

func TestUserQuotaUsageNoPrefixStartupNeedsNoAccountStore(t *testing.T) {
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}}
	if err := s.primeUserQuotaUsage(); err != nil {
		t.Fatal("empty prefix index must not require an account/volume census", err)
	}
}

func TestUserQuotaDeletingNamespaceLeavesLogicalMembership(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "deleting-account-usage", "hdd", 8<<20)
	owner := volume.ID{15: 62}.String()
	live, _ := createProtocolBucket(t, s, "live-account-member")
	deleting, _ := createProtocolBucket(t, s, "deleting-account-member")
	for _, b := range []*Bucket{live, deleting} {
		if _, err := b.Put(context.Background(), userPrincipal(t, s), volume.ObjectID{31: 1}, []byte("retained"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
		setUsageTestOwner(t, s, b, owner)
		if n, err := b.primeLogicalUsage(); err != nil || n != 8 {
			t.Fatal(n, err)
		}
	}
	cuts := s.captureKnownUserQuotaViews()
	d := deleting.Describe()
	d.State = BucketDeleting
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	deleting.usage.mu.Lock()
	deleting.usage.valid = false
	deleting.usage.mu.Unlock()
	before := usageTestIO(s)
	if n, err := s.userQuotaUsage(owner); err != nil || n != 8 {
		t.Fatal("deleting namespace still charged to active account", n, err)
	}
	if members := userQuotaMembers([]BucketDescription{live.Describe(), deleting.Describe()}, owner); len(members) != 1 || members[0].ID != live.Describe().ID {
		t.Fatal("prospective membership includes deleting namespace", members)
	}
	s.restampPreservedUserQuotaViews(cuts)
	deleting.usage.mu.Lock()
	rearmed := deleting.usage.valid
	deleting.usage.mu.Unlock()
	if rearmed {
		t.Fatal("survivor restamp rearmed deleting account namespace")
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("deleting membership observation scanned storage", before, after)
	}
}

func TestUserQuotaUnlimitedCOWHandoffDoesNotCertifyPhysicalDelta(t *testing.T) {
	for _, kind := range []string{"primary", "promotion", "replica", "same-node"} {
		t.Run(kind, func(t *testing.T) {
			local, remote := client.ID{15: 1}, client.ID{15: 2}
			_, child, _, rows := quotaReadProofFixture()
			s := &Server{controller: &clusterController{}, control: &controlRuntime{ledger: &controlLedger{node: local}}, bucketsByID: map[volume.ID]*Bucket{}}
			for _, d := range rows {
				id, _ := bucketID(d.ID)
				d.PrefixOwnerID = volume.ID{15: 9}.String()
				s.bucketsByID[id] = &Bucket{server: s, description: d}
			}
			b := s.bucketsByID[child]
			p, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: client.ID(child), ToEnd: true, Entries: []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: local, Volume: client.ID{15: 4}}}}}, Addresses: []client.NodeAddress{{Node: local, Addresses: []string{"http://local:7419"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			s.placement.Store(p)
			scope, err := b.currentLogicalUsageScope()
			if err != nil {
				t.Fatal(err)
			}
			b.usage.valid, b.usage.scopeKnown, b.usage.scope, b.usage.bytes = true, true, scope, 9
			plan := rangePlan{Before: client.MapPatch{Bucket: client.ID(child)}, After: client.MapPatch{Bucket: client.ID(child)}, Source: local, Target: remote}
			switch kind {
			case "promotion":
				plan.ReplicaPromote = true
			case "replica":
				plan.ReplicaAdd = true
			case "same-node":
				plan.Target = local
			}
			s.applyUserQuotaHandoffCuts(p, p, []userQuotaHandoffCut{{Plan: plan, LogicalUsed: 2, Sequence: 1}})
			wantValid := kind == "replica" || kind == "same-node"
			if b.usage.valid != wantValid || b.usage.bytes != 9 {
				t.Fatal("physical READY misrepresented inherited logical usage", kind, b.usage.valid, b.usage.bytes)
			}
		})
	}
}

func TestUserQuotaOfflineAncestorDoesNotBlockPhysicalStartup(t *testing.T) {
	first, second := startAutomaticDaemonPair(t, false)
	av := addTestVolume(t, first.node, "bootstrap-local", "hdd", 16<<20)
	bv := addTestVolume(t, second.node, "bootstrap-remote", "hdd", 16<<20)
	owner := prefixTestUser(t, first.node, "bootstrap-cold", 10)
	child := prefixCreate(t, first.node, owner, "bootstrap-cold-child")
	parent, _ := createProtocolBucket(t, first.node, "bootstrap-ancestor")
	healthy, _ := createProtocolBucket(t, first.node, "bootstrap-unrelated")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	nodes := map[client.ID]*daemonTestNode{first.node.control.ledger.node: first, second.node.control.ledger.node: second}
	pin := func(bucket *Bucket, target *daemonTestNode, vid string) {
		t.Helper()
		patch, _ := first.node.routingPatch(bucket.ID(), volume.ObjectID{})
		if patch.Entries[0].Locations[0].Node == target.node.control.ledger.node {
			return
		}
		id, err := parseID(vid)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := planRangeMove(patch, patch.Entries[0], target.node.control.ledger.node, id, uint8(volume.HDD), 0)
		if err != nil {
			t.Fatal(err)
		}
		if err = nodes[plan.Source].node.scopes.move(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	pin(parent, second, bv.VolumeID)
	pin(child, first, av.VolumeID)
	pin(healthy, first, av.VolumeID)
	c := quotaTestDial(t, ctx, first, parent)
	if _, err := c.Put(ctx, client.ObjectID{1}, []byte("123456"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	e := client.Encoder{}
	e.ID(client.ID(parent.ID()))
	e.ID(client.ID(child.ID()))
	if _, err := first.node.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, first.node)); err != nil {
		t.Fatal(err)
	}
	childID, healthyID := child.ID(), healthy.ID()
	first.close()
	second.close()
	first = restartDaemonTestNode(t, first)
	if first.node.storageWarming.Load() {
		t.Fatal("remote ancestry still gates physical readiness")
	}
	localChild, err := first.node.Bucket(childID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = first.node.userQuotaUsage(owner.User.ID); statusOf(err) != 503 {
		t.Fatal("offline ancestor was guessed empty", err)
	}
	unrelated, err := first.node.Bucket(healthyID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = unrelated.Put(ctx, userPrincipal(t, first.node), volume.ObjectID{2}, []byte("healthy"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("unrelated namespace blocked by cold remote quota", err)
	}
	if _, err = localChild.Put(ctx, owner, volume.ObjectID{2}, []byte("x"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); statusOf(err) != 503 {
		t.Fatal("unknown affected account growth must retry", err)
	}
	second = restartDaemonTestNode(t, second)
	deadline := time.Now().Add(12 * time.Second)
	for {
		n, err := first.node.userQuotaUsage(owner.User.ID)
		if err == nil && n == 6 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("validated returning peer did not bootstrap exact inherited usage", n, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	err = retryQuotaCall(func() error {
		_, e := localChild.Put(ctx, owner, volume.ObjectID{2}, bytes.Repeat([]byte{'x'}, 5), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
		return e
	})
	if !errors.Is(err, volume.ErrFull) {
		t.Fatal("recovered inherited usage failed to enforce quota", err)
	}
}

func TestUserQuotaBootstrapReleasesUsageLockAndRejectsChangedScope(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "bootstrap-scope", "hdd", 8<<20)
	owner := prefixTestUser(t, s, "bootstrap-scope", 100)
	parent, _ := createProtocolBucket(t, s, "bootstrap-scope-parent")
	child := prefixCreate(t, s, owner, "bootstrap-scope-child")
	if _, err := parent.Put(context.Background(), userPrincipal(t, s), volume.ObjectID{1}, []byte("inherited"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(parent.ID()))
	e.ID(client.ID(child.ID()))
	if _, err := s.executeBucketCopy(context.Background(), client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, s)); err != nil {
		t.Fatal(err)
	}
	// Let the clone's initial bootstrap finish before deliberately making its
	// scalar cold; otherwise that startup worker could consume this test's cut.
	s.userQuotaBootstrap.mu.Lock()
	initialBootstrap := s.userQuotaBootstrap.done
	s.userQuotaBootstrap.mu.Unlock()
	if initialBootstrap != nil {
		select {
		case <-initialBootstrap:
		case <-time.After(3 * time.Second):
			t.Fatal("initial account bootstrap did not finish")
		}
	}
	child.usage.mu.Lock()
	child.usage.valid = false
	child.usage.mu.Unlock()
	vols := parent.allVolumes()
	if len(vols) == 0 {
		t.Fatal("no source volume")
	}
	// Idle handles no longer retain a native mutex. Pause an actual native
	// publication callback instead; indexed ScanObjects still needs this metadata
	// cut, while ordinary lock-free Stat/PinRead are intentionally not asserted.
	store := vols[0]
	actual := s.quotaAdmission(store, client.ID(store.Identity().VolumeID))
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	if err := store.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		protected, err := actual(change)
		if err == nil {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		return protected, err
	}, func(snapshot volume.StorageSnapshot) {
		s.publishQuotaUsageSnapshot(store.Identity().VolumeID, snapshot)
	}); err != nil {
		t.Fatal(err)
	}
	nativeDone := make(chan error, 1)
	go func() {
		h, err := store.Open(true)
		if err == nil {
			_, err = h.Put(volume.Key{Bucket: volume.ID{0xe7}, Object: volume.ObjectID{0x9a}}, []byte("metadata IO barrier"), volume.Options{Accepted: true})
			h.Close()
		}
		nativeDone <- err
		close(nativeDone)
	}()
	defer func() {
		unblock()
		select {
		case <-nativeDone:
		case <-time.After(3 * time.Second):
			t.Error("native barrier cleanup blocked")
		}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("native metadata publication did not reach callback")
	}
	done := make(chan error, 1)
	go func() { _, err := child.primeLogicalUsage(); done <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		if child.usage.mu.TryLock() {
			active := child.usage.bootstrapActive
			child.usage.mu.Unlock()
			if active {
				break
			}
		}
		if time.Now().After(deadline) {
			unblock()
			<-done
			t.Fatal("cold metadata IO retained account usage mutex")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := s.userQuotaUsage(owner.User.ID); statusOf(err) != 503 {
		t.Fatal("active cold cut exposed a guessed value", err)
	}
	// This is the actual runtime publication used by catalog updates. Its new
	// revision invalidates the captured cut even though record bytes are intact.
	d := child.Describe()
	d.Revision++
	d.Name = "changed-during-cold-capture"
	child.mu.Lock()
	child.setDescription(d)
	child.mu.Unlock()
	unblock()
	if err := <-nativeDone; err != nil {
		t.Fatal("native barrier publication", err)
	}
	if err := <-done; statusOf(err) != 503 {
		t.Fatal("stale cold cut was published", err)
	}
	child.usage.mu.Lock()
	valid, active := child.usage.valid, child.usage.bootstrapActive
	child.usage.mu.Unlock()
	if valid || active {
		t.Fatal("stale proof remained ready or bootstrap leaked", valid, active)
	}
}

func TestUserQuotaPendingBootstrapWakesOnlyAfterPublisherDrains(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "bootstrap-drain", "hdd", 8<<20)
	owner := prefixTestUser(t, s, "bootstrap-drain", 100)
	b := prefixCreate(t, s, owner, "bootstrap-drain-data")
	if _, err := b.Put(context.Background(), owner, volume.ObjectID{1}, []byte("sixsix"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	b.usage.mu.Lock()
	b.usage.valid = false
	b.usage.activeAdmissions = 1
	b.usage.mu.Unlock()
	wait := func() {
		t.Helper()
		s.userQuotaBootstrap.mu.Lock()
		done := s.userQuotaBootstrap.done
		s.userQuotaBootstrap.mu.Unlock()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("bootstrap did not settle")
		}
	}
	s.requestUserQuotaBootstrap()
	wait()
	b.usage.mu.Lock()
	pending := b.usage.bootstrapPending
	b.usage.activeAdmissions = 0
	b.usage.mu.Unlock()
	if !pending {
		t.Fatal("active publisher lost its bootstrap wake")
	}
	b.wakePendingUserQuotaBootstrap()
	wait()
	if n, err := s.userQuotaUsage(owner.User.ID); err != nil || n != 6 {
		t.Fatal("last publisher did not recover exact usage", n, err)
	}
}

func TestCloneUsageRequiresMatchingPrimaryPartitions(t *testing.T) {
	a := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{1}}}}
	b := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{1}, Volume: client.ID{2}}}}
	if !sameClonePrimaries([]client.RangeEntry{a}, []client.RangeEntry{b}) {
		t.Fatal("different disks on the same primary should share the cut")
	}
	for _, bad := range []client.RangeEntry{{}, {OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{2}}}}, {State: 4, Locations: b.Locations}, {PrefixBits: 1, Locations: b.Locations}} {
		if sameClonePrimaries([]client.RangeEntry{a}, []client.RangeEntry{bad}) {
			t.Fatal("accepted inconsistent cut", bad)
		}
	}
}

func TestFreshCloneUsesWarmInheritedCountWithoutStorage(t *testing.T) {
	local, src, dst, link := client.ID{1}, client.ID{2}, client.ID{3}, client.ID{4}
	s := &Server{controller: &clusterController{}, control: &controlRuntime{ledger: &controlLedger{node: local, slot: &controlSlot{Claim: controlClaim{FrozenBuckets: []client.ID{src, dst}}}}}, bucketsByID: make(map[volume.ID]*Bucket)}
	var patches []client.MapPatch
	for _, id := range []client.ID{src, dst} {
		s.bucketsByID[volume.ID(id)] = &Bucket{server: s, description: BucketDescription{ID: id.String(), State: BucketActive, Revision: 1}}
		patches = append(patches, client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: local}}}}, Addresses: []client.NodeAddress{{Node: local, Addresses: []string{"http://local:7419"}}}})
	}
	placement, err := buildPlacement(patches)
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(placement)
	parent, child := s.bucketsByID[volume.ID(src)], s.bucketsByID[volume.ID(dst)]
	parent.description.ClonePeers = []BucketClonePeer{{Direction: "parent", Bucket: client.ID{5}.String(), Link: client.ID{6}.String()}}
	parent.usage = bucketUsage{valid: true, placement: placement, generation: 1, bytes: 12345}
	d := child.Describe()
	d.ClonePeers = []BucketClonePeer{{Direction: "parent", Bucket: src.String(), Link: link.String()}}
	d.Receipts = []BucketReceipt{{ID: link.String(), Opcode: client.BucketClone, Status: 200}}
	view := &systemView{placement: placement, descriptions: []BucketDescription{d}}
	if n, err := child.plannedLogicalUsage(view); err != nil || n != 12345 {
		t.Fatal(n, err)
	}
	s.control.ledger.slot = nil
	if child.cloneUsageSource(view, d) != nil {
		t.Fatal("reused a clone receipt outside its round")
	}
}
