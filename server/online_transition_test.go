// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestOnlineTransitionRAM(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	for _, n := range []*daemonTestNode{source, target} {
		if _, err := n.node.AddVolume(newID(), AddVolumeRequest{Name: "ram", Source: 2, Class: "ram", SizeBytes: 4 << 20}); err != nil {
			t.Fatal(err)
		}
	}
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	policy.StorageStrategy = "ram"
	set := func(rev uint64, n *daemonTestNode) {
		centralPGRequest(t, source.node, group, rev, PlacementMask{Nodes: []PlacementNode{{NodeID: n.node.scopes.node.String(), Mode: VolumesAll}}, Storage: &policy})
	}
	set(0, source)
	b := replicaTestBucket(t, source.node, group, "online-ram")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	c := quotaTestDial(t, ctx, source, b)
	defer c.Close()
	k := client.ObjectID{17}
	if _, err := c.Put(ctx, k, []byte("before"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	set(1, target)
	p := publishedMove(t, source.node, b)
	r := source.node.scopes
	if err := r.reserve(p); err != nil {
		t.Fatal(err)
	}
	if _, err := r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
		t.Fatal(err)
	}
	if err := r.stageTestPage(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, k, client.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.preparePlacementDiff(ctx, p); err != nil {
		t.Fatal(err)
	}
	// Deliberately do not deliver COMMIT. The redirected request must
	// finish the release using the matching RAM process and its READY.
	req := client.AppendOptions{RequestID: client.NewRequestID(), Accepted: true}
	if _, err := c.Append(ctx, k, []byte("new"), req); err != nil {
		t.Fatal(err)
	}
	if err := r.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Append(ctx, k, []byte("new"), req); err != nil {
		t.Fatal(err)
	}
	data, _, err := c.Get(ctx, k)
	if err != nil || string(data) != "new" {
		t.Fatal(string(data), err)
	}
}

func TestOnlineTransitionSplitPromotion(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	for _, n := range []*daemonTestNode{a, b} {
		addReplicaDataVolume(t, n.node, "split-promotion", "hdd", 16<<20)
	}
	reviewWaitDest(t, a.node, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	parent := centralBucket(t, a.node, group, "prefix-parent", 1<<20)
	child := centralBucket(t, a.node, group, "prefix-child", 1<<20)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := quotaTestDial(t, ctx, a, parent)
	for _, id := range []byte{0x01, 0x80, 0x99} {
		if _, err := c.Put(ctx, client.ObjectID{id}, []byte("inherited"), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()
	if err := referenceAdminClone(t, a.node, parent, child); err != nil {
		t.Fatal(err)
	}
	own := quotaTestDial(t, ctx, a, child)
	defer own.Close()
	before, ok := a.node.routingPatch(child.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing placement")
	}
	from, to := a, b
	if before.Entries[0].Locations[0].Node != a.node.scopes.node {
		from, to = b, a
	}
	policy = storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 1, PlacementMask{Storage: &policy, Nodes: []PlacementNode{{NodeID: to.node.scopes.node.String(), Mode: VolumesAll}}})
	p := publishedMove(t, from.node, child)
	if !p.ReplicaPromote {
		t.Fatal("missing promotion")
	}
	// Restrict both journal participants to the upper half to exercise
	// an existing split independently of solver balancing heuristics.
	for _, patch := range []*client.MapPatch{&p.Before, &p.After} {
		_, right, err := client.SplitRange(patch.Entries[0])
		if err != nil {
			t.Fatal(err)
		}
		patch.Begin = right.Start
		patch.Entries = []client.RangeEntry{right}
	}
	p.Moving = p.Before.Entries[0]
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []*rangeManager{from.node.scopes, to.node.scopes} {
		r.mu.Lock()
		_, err := r.persist(rangeReserved, rangeEvent{ID: p.id(), Plan: mustRangeWire(p)})
		r.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := own.Put(ctx, client.ObjectID{0x99}, []byte("own"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := own.Put(ctx, client.ObjectID{0x90}, []byte("delete"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := own.Delete(ctx, client.ObjectID{0x90}, client.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	r := from.node.scopes
	decision, err := r.preparePlacementDiff(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if decision.LogicalUsed != 12 {
		t.Fatalf("promoted %d bytes, want 12", decision.LogicalUsed)
	}
	for _, node := range []*daemonTestNode{from, to} {
		j := node.node.scopes.journal
		cold := &controlJournal{store: j.store, node: j.node, cluster: j.cluster}
		restored := &rangeManager{node: client.ID(j.node), txns: map[[32]byte]*rangeTxn{}}
		if err := cold.replay(restored.replay); err != nil {
			t.Fatal(err)
		}
		tx := restored.txns[p.id()]
		if tx == nil || tx.fenced || !tx.released() || tx.cut.Used != 12 || tx.logicalUsed != 12 {
			t.Fatalf("missing promotion credit after replay: %+v", tx)
		}
	}
}

func TestOnlineTransitionStagedReplica(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	for _, n := range []*daemonTestNode{a, b} {
		addTestVolume(t, n.node, "replica", "hdd", 16<<20)
	}
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, a.node, group, "online-replica")
	_, primary, bucket := replicaPlacementNodes(t, a.node, b.node, bucket)
	target := b.node
	if target == primary {
		target = a.node
	}
	awaitReplicaDestinations(t, primary, 2)
	awaitReplicaDestinations(t, target, 2)
	actor := userPrincipal(t, a.node)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	k := volume.ObjectID{8}
	if _, err := bucket.Put(ctx, actor, k, []byte("before"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, a.node, group, 1, PlacementMask{NodeSelection: "all", Storage: &policy})
	p, _ := releaseReplicaPrefix(t, ctx, primary, bucket)
	r := primary.scopes
	if err := r.stageTestPage(ctx, p); err != nil {
		t.Fatal(err)
	}
	// The page is on the wire, but OLD has not released it. A delete
	// and an independent append must finish without waiting for the worker.
	if err := bucket.Delete(ctx, actor, k, parallelOpts()); err != nil {
		t.Fatal(err)
	}
	req := parallelOpts()
	other := volume.ObjectID{25}
	first, err := bucket.Append(ctx, actor, other, []byte("late"), req)
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	tx := r.txns[p.id()]
	r.mu.Unlock()
	if err := r.transferPage(ctx, p, tx, r.sourceVolumes(p)[0], nil, &keyCut{Through: p.lastKey()}); err != nil {
		t.Fatal(err)
	}
	if err := r.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	if got, err := bucket.Append(ctx, actor, other, []byte("late"), req); err != nil || got != first {
		t.Fatal("append retry", got, err)
	}
	follower, err := target.Bucket(bucket.ID())
	if err != nil {
		t.Fatal(err)
	}
	for _, copy := range []*Bucket{bucket, follower} {
		data, _, err := copy.Get(ctx, actor, other)
		if err != nil || string(data) != "late" {
			t.Fatal("stale follower", string(data), err)
		}
		if _, _, err := copy.Get(ctx, actor, k); !errors.Is(err, volume.ErrNotFound) {
			t.Fatal("staged object resurrected", err)
		}
	}
}
