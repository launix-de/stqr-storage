// SPDX-License-Identifier: GPL-3.0-only
package server

import (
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
	families := planCOWComponents(shapes, rows, required, []int{2, 1})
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
	dst := addReplicaDataVolume(t, p, "target", "hdd", 8<<20)
	ssd := addReplicaDataVolume(t, s, "ssd", "ssd", 16<<20)
	awaitReplicaDestinations(t, s, 2)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{Nodes: []PlacementNode{whitelistReplicaMask(p, dst)}, Storage: &storage})
	bucket := replicaTestBucket(t, a.node, group, "coordinator-remote")
	before, ok := s.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok || before.Entries[0].Locations[0].Node != p.scopes.node {
		t.Fatal("missing peer placement")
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
	next, ok := p.currentSystem.Load().next.lookup(client.ID(bucket.ID()), client.ObjectID{})
	if !ok || next.Locations[0].Volume != client.ID(ssd.Identity().VolumeID) {
		t.Fatal(next)
	}
	if _, ok := p.scopes.pgCatalog.Load().plans.Load(group.String()); ok {
		t.Fatal("owner ran solver")
	}
	if local, ok := s.currentSystem.Load().next.lookup(client.ID(bucket.ID()), client.ObjectID{}); !ok || !sameRangeAuthority(local, next) {
		t.Fatal("different NEXT on participants", local, next)
	}
	if err := p.scopes.advanceGroup(p.scopes.pgCatalog.Load(), group.String()); err != nil && err != errControlConflict {
		t.Fatal(err)
	}
	for _, node := range []*Server{s, p} {
		if _, ok := node.scopes.pgCatalog.Load().plans.Load(group.String()); ok {
			t.Fatal("worker solved published generation again")
		}
	}
	after, ok := p.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok || after.Entries[0].Locations[0].Node != s.scopes.node {
		t.Fatal("peer failed to execute NEXT", after)
	}
}

func TestPlacementCOWDifferentPrimariesShareOneDemand(t *testing.T) {
	a, b := client.ID{1}, client.ID{2}
	rows := []client.RangeEntry{
		{Locations: []client.Location{{Node: a, Volume: client.ID{3}}, {Node: b, Volume: client.ID{4}, Role: 1}}},
		{Locations: []client.Location{{Node: b, Volume: client.ID{4}}, {Node: a, Volume: client.ID{3}, Role: 1}}},
	}
	shapes := []placementShape{{bucket: a, copies: 2}, {bucket: b, copies: 2}}
	required := []bool{false, false}
	families := planCOWComponents(shapes, rows, required, []int{2})
	if len(families) != 1 || len(families[0]) != 2 || !required[0] {
		t.Fatal("different primaries split identical storage", families, required)
	}
	rows[1].Locations[1].Volume = client.ID{5}
	if sameStorageCopies(rows[0].Locations, rows[1].Locations) {
		t.Fatal("different replica treated as present")
	}
}
