// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math"
	"path/filepath"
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
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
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
	if n, err := b.logicalUsage(); err != nil || n != 9 {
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

	before = usageTestIO(s)
	if n, err := s.userQuotaCommittedAndPending(owner); err != nil || n != 9 {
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
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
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
	if n, err := child.logicalUsage(); err != nil || n != 9 {
		t.Fatal(n, err)
	}
	if records, _, err := s.cowPhysicalSlice(context.Background(), child.ID(), nil, 1, client.RangeEntry{}); err != nil || len(records) != 0 {
		t.Fatal("test must count inherited, not physical duplicate", records, err)
	}
	before := usageTestIO(s)
	if n, err := s.userQuotaUsage(owner); err != nil || n != 9 {
		t.Fatal(n, err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("inherited runtime accounting scanned", before, after)
	}
	child.usage.mu.Lock()
	child.usage.invalidate()
	child.usage.mu.Unlock()
	if _, err := s.userQuotaUsage(owner); statusOf(err) != 503 {
		t.Fatal("unknown inheritance must not count as zero", err)
	}
	if usageTestIO(s) != before {
		t.Fatal("unknown count triggered storage IO")
	}
}

func TestQuotaCutRequiresActiveRound(t *testing.T) {
	actor := client.ID{1}
	claim := controlClaim{Round: client.RoundID{Initiator: actor, Attempt: 1}}
	s := &Server{control: &controlRuntime{ledger: &controlLedger{node: actor, slot: &controlSlot{Claim: claim}}}}
	request := quotaCutRequest{Claim: claim}
	request.Claim.Round.Attempt++
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.quotaCut(body, actor, nil); !errors.Is(err, errControlConflict) {
		t.Fatal("wrong round", err)
	}
	request.Claim = claim
	body, err = json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.quotaCut(body, client.ID{2}, nil); !errors.Is(err, client.ErrProtocol) {
		t.Fatal("wrong initiator", err)
	}
	s.control.ledger.slot = nil
	if _, err = s.quotaCut(body, actor, nil); !errors.Is(err, errControlConflict) {
		t.Fatal("retired round", err)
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
	for _, id := range []volume.ID{p, b} {
		if n, err := s.bucketsByID[id].observedCOWLogicalUsage(); err != nil || n != 17 {
			t.Fatal("unaffected scalar lost", id, n, err)
		}
	}
}

func TestUserQuotaUsageUnlimitedStartupDoesNotCensus(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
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
	if _, err := b.logicalUsage(); statusOf(err) != 503 {
		t.Fatal("warming usage", err)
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
	if _, err := b.logicalUsage(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.userQuotaUsage(actor.User.ID); err != nil || n != uint64(len("keep existing bytes")) {
		t.Fatal("finite bucket quota skipped for unlimited account", n, err)
	}
}

func TestUserQuotaUsageNoPrefixStartupNeedsNoAccountStore(t *testing.T) {
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}}
	if n, err := s.userQuotaUsage("unowned"); err != nil || n != 0 {
		t.Fatal("empty prefix index must not require an account/volume census", err)
	}
}

func TestUserQuotaDeletingNamespaceLeavesLogicalMembership(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
	addTestVolume(t, s, "deleting-account-usage", "hdd", 8<<20)
	owner := volume.ID{15: 62}.String()
	live, _ := createProtocolBucket(t, s, "live-account-member")
	deleting, _ := createProtocolBucket(t, s, "deleting-account-member")
	for _, b := range []*Bucket{live, deleting} {
		if _, err := b.Put(context.Background(), userPrincipal(t, s), volume.ObjectID{31: 1}, []byte("retained"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
		setUsageTestOwner(t, s, b, owner)
		if n, err := b.logicalUsage(); err != nil || n != 8 {
			t.Fatal(n, err)
		}
	}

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
	addReplicaDataVolume(t, second.node, "bootstrap-remote", "hdd", 16<<20)
	reviewWaitDest(t, first.node, 1)
	owner := prefixTestUser(t, first.node, "bootstrap-cold", 10)
	child := prefixCreate(t, first.node, owner, "bootstrap-cold-child")
	parent, _ := createProtocolBucket(t, first.node, "bootstrap-ancestor")
	local := addReplicaDataVolume(t, first.node, "bootstrap-local", "hdd", 16<<20)
	group := volume.ID(client.NewRequestID())
	restrictPlacement(t, first.node, group, 0, first.node, local)
	healthy := replicaTestBucket(t, first.node, group, "bootstrap-unrelated")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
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
	if _, err = localChild.clusterUsageMode(ctx, owner, "logical", true); err == nil {
		t.Fatal("offline owner was guessed empty")
	}
	unrelated, err := first.node.Bucket(healthyID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = unrelated.Put(ctx, userPrincipal(t, first.node), volume.ObjectID{2}, []byte("healthy"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("unrelated namespace blocked by cold remote quota", err)
	}
	var redirect *objectRedirect
	if _, err = localChild.Put(ctx, owner, volume.ObjectID{2}, []byte("x"), parallelOpts()); !errors.As(err, &redirect) || redirect.status() != 301 || redirect.patch.Entries[0].Locations[0].Node != second.node.scopes.node {
		t.Fatal("unowned growth should redirect or retry", err)
	}
	second = restartDaemonTestNode(t, second)
	localChild, err = second.node.Bucket(childID)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(12 * time.Second)
	for {
		n, err := second.node.userQuotaUsage(owner.User.ID)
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

func TestUserQuotaColdInheritanceAvoidsBusyVolume(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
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
	go func() { _, err := child.logicalUsage(); done <- err }()
	select {
	case err := <-done:
		if statusOf(err) != 503 {
			t.Fatal("cold inheritance", err)
		}
	case <-time.After(time.Second):
		t.Fatal("logical usage waited for a volume scan")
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
	if _, err := child.logicalUsage(); statusOf(err) != 503 {
		t.Fatal("stale cold cut was published", err)
	}
	child.usage.mu.Lock()
	valid := child.usage.valid
	child.usage.mu.Unlock()
	if valid {
		t.Fatal("stale proof remained ready")
	}
}

func TestUserQuotaCountersWaitForPublisher(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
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
	if _, err := b.logicalUsage(); statusOf(err) != 503 {
		t.Fatal("unsettled publisher", err)
	}
	b.usage.mu.Lock()
	b.usage.activeAdmissions = 0
	b.usage.mu.Unlock()
	if _, err := b.logicalUsage(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.userQuotaUsage(owner.User.ID); err != nil || n != 6 {
		t.Fatal("last publisher did not recover exact usage", n, err)
	}
}

func TestCloneUsageRequiresMatchingPrimaryPartitions(t *testing.T) {
	a := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{1}}}}
	b := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{1}, Volume: client.ID{2}}}}
	if alignedPrimaries([]client.RangeEntry{a}, []client.RangeEntry{b}) || !alignedPrimaries([]client.RangeEntry{b}, []client.RangeEntry{b}) {
		t.Fatal("clone requires matching primary volumes")
	}
	for _, bad := range []client.RangeEntry{{}, {OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{2}}}}, {State: 4, Locations: b.Locations}, {PrefixBits: 1, Locations: b.Locations}} {
		if alignedPrimaries([]client.RangeEntry{a}, []client.RangeEntry{bad}) {
			t.Fatal("accepted inconsistent cut", bad)
		}
	}
}

func TestUserQuotaColdSiblingGrowth(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
	addTestVolume(t, s, "prefix", "hdd", 16<<20)
	owner := prefixTestUser(t, s, "prefix", 10)
	home := prefixCreate(t, s, owner, "prefix-home")
	data := prefixCreate(t, s, owner, "prefix-data")
	put := func(b *Bucket, value string) error {
		_, err := b.Put(context.Background(), owner, volume.ObjectID{1}, []byte(value), parallelOpts())
		return err
	}
	if err := put(home, "123456789"); err != nil {
		t.Fatal(err)
	}
	for _, b := range []*Bucket{home, data} {
		b.usage.mu.Lock()
		b.usage.invalidate()
		b.usage.mu.Unlock()
	}
	if err := put(data, "x"); err != nil {
		t.Fatal(err)
	}
	if err := put(data, "xy"); !errors.Is(err, volume.ErrFull) {
		t.Fatalf("sibling bytes missing from budget: %v", err)
	}
}
