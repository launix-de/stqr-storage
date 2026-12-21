// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

func quotaTestDial(t *testing.T, ctx context.Context, n *daemonTestNode, b *Bucket) *client.Client {
	t.Helper()
	a := n.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, n.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "quota-test")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestUserQuotaCOWLogicalPrefixCut(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "logical-prefix", "hdd", 16<<20)
	parent, _ := createProtocolBucket(t, s, "logical-prefix-parent")
	child, _ := createProtocolBucket(t, s, "logical-prefix-child")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	actor := userPrincipal(t, s)
	for id, data := range map[volume.ObjectID]string{{}: "zero", {0x40}: "outside-low", {0x80}: "inherited", {0x81}: "ancestor-shadow", {0x82}: "ancestor-deleted", {0xc0}: "outside-high"} {
		if _, err := parent.Put(ctx, actor, id, []byte(data), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	e := client.Encoder{}
	e.ID(client.ID(parent.ID()))
	e.ID(client.ID(child.ID()))
	if _, err := s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := child.Put(ctx, actor, volume.ObjectID{0x81}, []byte("own"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if err := child.Delete(ctx, actor, volume.ObjectID{0x82}, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	got, err := s.cowLogicalPrefixUsage(ctx, child.ID(), client.ObjectID{0x80}, 2)
	if err != nil || got != uint64(len("inherited")+len("own")) {
		t.Fatal(got, err)
	}
	got, err = s.cowLogicalPrefixUsage(ctx, child.ID(), client.ObjectID{}, 256)
	if err != nil || got != 4 {
		t.Fatal("zero inclusive", got, err)
	}
	got, err = s.cowLogicalPrefixUsage(ctx, child.ID(), client.ObjectID{0xff}, 8)
	if err != nil || got != 0 {
		t.Fatal("empty end-prefix", got, err)
	}
	// Reading a logical cut must not materialize inherited objects into the child.
	for _, v := range child.allVolumes() {
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.RecordInfo(volume.Key{Bucket: child.ID(), Object: volume.ObjectID{0x80}})
		h.Close()
		if err == nil {
			t.Fatal("logical measurement copied inherited data")
		}
	}
}

// The promoted child has no physical copy of its inherited object on either
// replica. Its ownership credit must nevertheless move with the visible view.
func TestUserQuotaCOWReplicaPromotionLogicalCut(t *testing.T) {
	for _, promote := range []bool{false, true} {
		name := "prefix-move"
		if promote {
			name = "replica-promotion"
		}
		t.Run(name, func(t *testing.T) {
			first, second := startAutomaticDaemonPair(t, false)
			for _, n := range []*daemonTestNode{first, second} {
				addReplicaDataVolume(t, n.node, "logical-promotion", "hdd", 16<<20)
			}
			reviewWaitDest(t, first.node, 2)
			group := volume.ID(client.NewRequestID())
			policy := storagePolicy(DefaultBucketPolicy())
			if promote {
				policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
			}
			centralPGRequest(t, first.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
			parent := replicaTestBucket(t, first.node, group, "logical-parent")
			child := replicaTestBucket(t, first.node, group, "logical-child")
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			c := quotaTestDial(t, ctx, first, parent)
			if _, err := c.Put(ctx, client.ObjectID{0x81}, []byte("inherited-quota"), client.PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			c.Close()
			e := client.Encoder{}
			e.ID(client.ID(parent.ID()))
			e.ID(client.ID(child.ID()))
			if _, err := first.node.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, first.node)); err != nil {
				t.Fatal(err)
			}
			own := quotaTestDial(t, ctx, first, child)
			if _, err := own.Put(ctx, client.ObjectID{0x83}, []byte("own"), client.PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			own.Close()
			for _, n := range []*daemonTestNode{first, second} {
				local, err := n.node.Bucket(child.ID())
				if err != nil {
					t.Fatal(err)
				}
				setUsageTestOwner(t, n.node, local, userPrincipal(t, first.node).User.ID)
				// This leaf isolates READY accounting; finite quota activation itself
				// is covered by the ALL/capability quota tests. Install its exact
				// committed domain fact on both real handoff participants.
				view := *n.node.currentSystem.Load()
				view.manifest.Quotas = append(append([]quotaAllocation(nil), view.manifest.Quotas...), quotaAllocation{Bucket: userQuotaDomain(userPrincipal(t, first.node).User.ID), Accounting: userQuotaAccounting, Limit: 1 << 20})
				n.node.currentSystem.Store(&view)
			}
			before, ok := first.node.routingPatch(child.ID(), volume.ObjectID{0x81})
			if !ok {
				t.Fatal("missing child map")
			}
			entry := before.Entries[0]
			from, to := first, second
			if entry.Locations[0].Node != first.node.control.ledger.node {
				from, to = second, first
			}
			var p rangePlan
			if promote {
				next := entry
				next.OwnerEpoch++
				next.Locations = append([]client.Location(nil), entry.Locations...)
				next.Locations[0], next.Locations[1] = next.Locations[1], next.Locations[0]
				next.Locations[0].Role, next.Locations[1].Role = 0, 1
				after := before
				after.Entries = []client.RangeEntry{next}
				p = rangePlan{Attempt: client.NewRequestID(), Before: before, After: after, Moving: entry, Source: entry.Locations[0].Node, Target: entry.Locations[1].Node, Volume: volume.ID(entry.Locations[1].Volume), ReplicaPromote: true}
			} else {
				_, right, err := client.SplitRange(entry)
				if err != nil {
					t.Fatal(err)
				}
				var dst volume.ID
				for _, v := range to.node.quotaVolumes() {
					if v.Identity().Class == volume.HDD {
						dst = v.Identity().VolumeID
						break
					}
				}
				p, err = planRangeMove(before, right, to.node.control.ledger.node, dst, uint8(volume.HDD), 0)
				if err != nil {
					t.Fatal(err)
				}
			}
			if !promote {
				r := from.node.scopes
				if err := r.reserve(p); err != nil {
					t.Fatal(err)
				}
				if err := r.sendHistory(ctx, p.Target, p.id()); err != nil {
					t.Fatal(err)
				}
				if _, err := r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
					t.Fatal(err)
				}
				if err := r.fence(p.id()); err != nil {
					t.Fatal(err)
				}
				metadata, err := from.node.cowCaptureLocal(ctx, child.ID(), volume.ObjectID{0x83}, true)
				if err != nil || metadata == nil || metadata.Info.Length != 3 {
					t.Fatal("fenced metadata", metadata, err)
				}
				metadata.close()
				if snap, err := from.node.cowCaptureLocal(ctx, child.ID(), volume.ObjectID{0x83}, false); statusOf(err) != 503 {
					snap.close()
					t.Fatal("payload bypassed fence", err)
				}
				g, err := from.node.cowTopology()
				if err != nil {
					t.Fatal(err)
				}
				proof, err := g.proof(child.ID())
				if err != nil {
					t.Fatal(err)
				}
				local, _ := from.node.Bucket(child.ID())
				restore := context.WithValue(ctx, cowRestoreKey{}, cowRestore{info: volume.Info{Length: 3}, source: parent.ID(), proof: proof})
				_, err = local.mutate(restore, principal{cowInternal: true}, volume.ObjectID{0x84}, cowRestoreOpcode, 0, 3, bytes.NewReader([]byte("bad")), nil, volume.Options{RequestID: volume.ID(client.NewRequestID())})
				if statusOf(err) != 503 {
					t.Fatal("new materialization bypassed fence", err)
				}
			}
			if err := from.node.scopes.move(ctx, p); err != nil {
				t.Fatal(err)
			}
			snap, err := from.node.cowCaptureLocal(ctx, child.ID(), volume.ObjectID{0x83}, true)
			redirect, ok := err.(*objectRedirect)
			if snap != nil || !ok || redirect.status() != 301 || redirect.patch.Entries[0].Locations[0].Node != p.Target {
				snap.close()
				t.Fatal("OLD must redirect metadata to the committed owner", err)
			}
			for _, n := range []*daemonTestNode{first, second} {
				n.node.scopes.mu.Lock()
				tx := n.node.scopes.txns[p.id()]
				used := tx.logicalUsed
				n.node.scopes.mu.Unlock()
				if used != uint64(len("inherited-quota")+3) {
					t.Fatalf("promotion charged own-record lengths: %d", used)
				}
				local, _ := n.node.Bucket(child.ID())
				for _, v := range local.allVolumes() {
					h, err := v.Open(false)
					if err != nil {
						t.Fatal(err)
					}
					_, err = h.RecordInfo(volume.Key{Bucket: child.ID(), Object: volume.ObjectID{0x81}})
					h.Close()
					if err == nil {
						t.Fatal("promotion materialized ancestor payload")
					}
				}
			}

		})
	}
}

func TestUserQuotaRangeCausalUsagePublication(t *testing.T) {
	parent := activeIndexPlan(t)
	child, err := planRangeMove(parent.After, parent.After.Entries[0], parent.Source, volume.ID(parent.Before.Entries[0].Locations[0].Volume), uint8(volume.HDD), 0)
	if err != nil {
		t.Fatal(err)
	}
	makeTxn := func(p rangePlan, seq uint64) *rangeTxn {
		return &rangeTxn{plan: p, decision: &rangeCommit{ID: p.id(), LogicalUsed: 9}, commitProof: client.Proof{RecordSequence: seq}}
	}
	s := &Server{control: &controlRuntime{ledger: &controlLedger{node: parent.Source}}}
	s.currentSystem.Store(&systemView{patches: []client.MapPatch{parent.Before}})
	initial, err := buildPlacement([]client.MapPatch{parent.Before})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(initial)
	c, p := makeTxn(child, 20), makeTxn(parent, 21)
	r := &rangeManager{server: s, node: parent.Source, txns: map[[32]byte]*rangeTxn{child.id(): c}, order: [][32]byte{child.id()}}
	if err := r.rebuildLocked(); err != nil {
		t.Fatal(err)
	}
	if c.usageApplied {
		t.Fatal("unapplied lower journal sequence was treated as covered")
	}
	r.txns[parent.id()] = p
	r.order = append(r.order, parent.id())
	// Invalid output must not consume the cut before publication succeeds.
	saved := p.plan.After.Entries
	p.plan.After.Entries = []client.RangeEntry{{PrefixBits: 257}}
	if err := r.rebuildLocked(); err == nil {
		t.Fatal("invalid placement published")
	}
	if c.usageApplied || p.usageApplied {
		t.Fatal("failed rebuild consumed usage cut")
	}
	p.plan.After.Entries = saved
	if err := r.rebuildLocked(); err != nil {
		t.Fatal(err)
	}
	if !c.usageApplied || !p.usageApplied {
		t.Fatal("causal parent did not publish both cuts")
	}
	if err := r.rebuildLocked(); err != nil {
		t.Fatal(err)
	}
	if !c.usageApplied || !p.usageApplied {
		t.Fatal("repeat rebuild lost applied cut")
	}
	// A process restart rebuilds reflected journal cuts while scalars are cold.
	c.usageApplied, p.usageApplied = false, false
	if err := r.rebuildLocked(); err != nil {
		t.Fatal(err)
	}
	if !c.usageApplied || !p.usageApplied {
		t.Fatal("startup failed to mark reflected cuts")
	}
}

func TestUserQuotaLogicalHandoffFiniteDomainGate(t *testing.T) {
	owner := client.ID{9}.String()
	bucket := volume.ID{7}
	d := BucketDescription{ID: bucket.String(), PrefixOwnerID: owner, State: BucketActive, ClonePeers: []BucketClonePeer{{Bucket: "deliberately-invalid-topology"}}}
	s := &Server{bucketsByID: map[volume.ID]*Bucket{}}
	b := &Bucket{server: s, description: d}
	s.bucketsByID[bucket] = b
	p := rangePlan{Before: client.MapPatch{Bucket: client.ID(bucket)}, Source: client.ID{1}, Target: client.ID{2}}
	checkPhysical := func(label string) {
		t.Helper()
		n, err := (&rangeManager{server: s}).handoffLogicalUsage(context.Background(), p, 41)
		if err != nil || n != 41 {
			t.Fatal(label, n, err)
		}
	}
	s.currentSystem.Store(&systemView{})
	checkPhysical("unlimited/missing user domain must retain legacy READY")
	s.currentSystem.Store(&systemView{manifest: systemManifest{Quotas: []quotaAllocation{{Bucket: client.ID(bucket), Accounting: "logical", Limit: 99}}}})
	checkPhysical("legacy finite bucket quota must not change READY semantics")
	finite := &systemView{manifest: systemManifest{Quotas: []quotaAllocation{{Bucket: userQuotaDomain(owner), Accounting: userQuotaAccounting, Limit: 99}}}}
	s.currentSystem.Store(finite)
	if !s.requiresUserQuotaLogicalHandoff(d) {
		t.Fatal("committed finite user domain ignored")
	}
	if _, err := (&rangeManager{server: s}).handoffLogicalUsage(context.Background(), p, 41); err == nil {
		t.Fatal("finite domain failed to enter logical topology path")
	}
	b.description.State = BucketDeleting
	checkPhysical("deleting namespace no longer contributes account logical usage")
	b.description.State = BucketActive
	b.description.DeletionComplete = true
	if s.requiresUserQuotaLogicalHandoff(b.description) {
		t.Fatal("deleted namespace requests logical topology")
	}
	if _, err := (&rangeManager{server: s}).handoffLogicalUsage(context.Background(), p, 41); err != ErrBucketNotFound {
		t.Fatal("deleted namespace must remain unavailable", err)
	}
}
