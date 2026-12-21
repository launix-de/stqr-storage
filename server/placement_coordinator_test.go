// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacementCOWCombinedDemand(t *testing.T) {
	a, b, c := client.ID{1}, client.ID{2}, client.ID{3}
	shapes := []placementShape{{bucket: a, copies: 1}, {bucket: b, copies: 1}, {bucket: c, copies: 1}}
	node := client.ID{9}
	entry := client.RangeEntry{Locations: []client.Location{{Node: node}}}
	rows := []client.RangeEntry{entry, entry, entry}
	required := []bool{false, true, false}
	bucket := BucketDescription{Policy: DefaultBucketPolicy(), ClonePeers: []BucketClonePeer{{}}}
	topo := &cowTopologySnapshot{proofs: map[volume.ID][32]byte{{1}: {1}, {2}: {1}, {3}: {2}}}
	families := groupPlacementRanges(shapes, rows, required, map[client.ID]BucketDescription{a: bucket, b: bucket, c: bucket}, topo)
	if len(families) != 2 || len(families[0]) != 2 || !required[0] || shapes[1].bucket != c {
		t.Fatal(families, required)
	}
	var work placementWorkload
	remote := map[rangeMetricKey]placementMeasurement{
		{bucket: a}: {cost: 123, read: 4, write: 6, growth: 1, retained: map[volume.ID]uint64{{1}: 123}},
		{bucket: b}: {cost: 0, read: 8, write: 3, growth: 2, retained: map[volume.ID]uint64{}},
	}
	r := new(rangeManager)
	m, ok := r.familyMeasurement(families[0], nil, &work, remote)
	if !ok || work.Read != 12 || work.Write != 9 || m.growth != 3 || m.cost != 123 || m.retained[volume.ID{1}] != 123 {
		t.Fatal(work, m)
	}
	delete(remote, rangeMetricKey{bucket: b})
	if _, ok = r.familyMeasurement(families[0], nil, &work, remote); ok {
		t.Fatal("missing owner counted as empty")
	}
}

func TestPlacementCoordinatorRemoteOwner(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s, p := a.node, b.node
	if s.scopes.node.String() > p.scopes.node.String() {
		s, p = p, s
	}
	addReplicaDataVolume(t, s, "source", "hdd", 8<<20)
	dst := addReplicaDataVolume(t, p, "target", "hdd", 8<<20)
	ssd := addReplicaDataVolume(t, s, "ssd", "ssd", 16<<20)
	awaitReplicaDestinations(t, s, 3)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	bucket := replicaTestBucket(t, a.node, group, "coordinator-remote")
	before, ok := s.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing map")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if before.Entries[0].Locations[0].Node == s.scopes.node {
		move, err := planRangeMove(before, before.Entries[0], p.scopes.node, dst.Identity().VolumeID, uint8(volume.HDD), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.scopes.move(ctx, move); err != nil {
			t.Fatal(err)
		}
	}
	storage.StorageStrategy = "ssd"
	centralPGRequest(t, a.node, group, 1, PlacementMask{NodeSelection: "all", Storage: &storage})
	for _, node := range []*Server{s, p} {
		catalog, _, _, err := node.scopes.preparePGCatalog(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		node.scopes.replacePGCatalog(catalog)
		defer node.scopes.replacePGCatalog(nil)
	}
	m, err := p.scopes.coordinatedTargets(p.scopes.pgCatalog.Load(), group.String())
	if err != nil {
		t.Fatal(err)
	}
	if len(m.targets) != 1 || m.targets[0].locations[0].Volume != client.ID(ssd.Identity().VolumeID) {
		t.Fatalf("unexpected targets %+v", m)
	}
	if _, ok := p.scopes.pgCatalog.Load().plans.Load(group.String()); ok {
		t.Fatal("owner ran solver")
	}
	if _, ok := s.scopes.pgCatalog.Load().plans.Load(group.String()); !ok {
		t.Fatal("no coordinator decision")
	}
	plan, ok := p.scopes.nextPlacementTarget(m)
	if !ok || plan.Target != s.scopes.node {
		t.Fatal(plan)
	}
	if err := p.scopes.move(ctx, plan); err != nil {
		t.Fatal(err)
	}
}

func TestPlacementCOWDifferentPrimariesShareOneDemand(t *testing.T) {
	a, b := client.ID{1}, client.ID{2}
	rows := []client.RangeEntry{
		{Locations: []client.Location{{Node: a, Volume: client.ID{3}}, {Node: b, Volume: client.ID{4}, Role: 1}}},
		{Locations: []client.Location{{Node: b, Volume: client.ID{4}}, {Node: a, Volume: client.ID{3}, Role: 1}}},
	}
	shapes := []placementShape{{bucket: a, copies: 2}, {bucket: b, copies: 2}}
	bucket := BucketDescription{Policy: DefaultBucketPolicy(), ClonePeers: []BucketClonePeer{{}}}
	topo := &cowTopologySnapshot{proofs: map[volume.ID][32]byte{{1}: {1}, {2}: {1}}}
	required := []bool{false, false}
	families := groupPlacementRanges(shapes, rows, required, map[client.ID]BucketDescription{a: bucket, b: bucket}, topo)
	if len(families) != 1 || len(families[0]) != 2 || !required[0] {
		t.Fatal("different primaries split identical storage", families, required)
	}
	rows[1].Locations[1].Volume = client.ID{5}
	if sameStorageCopies(rows[0].Locations, rows[1].Locations) {
		t.Fatal("different replica treated as present")
	}
}
