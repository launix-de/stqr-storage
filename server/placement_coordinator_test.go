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

func TestImmutablePlacementProgress(t *testing.T) {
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
	cur := p.currentSystem.Load().placement
	nextImage := p.currentSystem.Load().next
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
	id := client.ID(bucket.ID())
	if p.currentSystem.Load().placement != cur || p.currentSystem.Load().next != nextImage || p.placement.Load().progress[id] == nil {
		t.Fatal("move must affect routing progress only")
	}
	if old, _ := cur.lookup(id, client.ObjectID{}); old.Locations[0].Node != p.scopes.node {
		t.Fatal("CUR changed during handoff")
	}
	// A catalog checkpoint unrelated to this group cannot advance CUR.
	p.controller.mu.Lock()
	_, _, err := p.controller.change(p.ctx, nil, nil)
	p.controller.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := p.currentSystem.Load()
	current, ok := checkpoint.placement.lookup(id, client.ObjectID{})
	target, planned := checkpoint.next.lookup(id, client.ObjectID{})
	if !ok || !planned || current.Locations[0].Node != p.scopes.node || !sameRangeAuthority(target, next) {
		t.Fatal("checkpoint promoted or discarded pending placement", current, target)
	}
	// A participant restart must preserve both the coordinator and the routing cut.
	if got := s.currentSystem.Load().manifest.Coordinators[group.String()]; got != p.scopes.node {
		t.Fatal("lost coordinator", got)
	}
	restarted := restartDaemonTestNode(t, b)
	if row, ok := restarted.node.routingPatch(volume.ID(id), volume.ObjectID{}); !ok || row.Entries[0].Locations[0].Node != s.scopes.node {
		t.Fatal("lost move on restart", row)
	}
	if got := restarted.node.currentSystem.Load().manifest.Coordinators[group.String()]; got != p.scopes.node {
		t.Fatal("coordinator changed on restart", got)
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

func TestScopedOffersAndLoadForwarding(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, a.node, "first", "hdd", 32<<20)
	addReplicaDataVolume(t, b.node, "second", "hdd", 32<<20)
	awaitReplicaDestinations(t, a.node, 2)
	awaitReplicaDestinations(t, b.node, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, a.node, group, "offer")
	d := bucket.storageDescription()
	first, second := a.node, b.node
	if first.scopes.node.String() > second.scopes.node.String() {
		first, second = second, first
	}
	members, err := first.scopes.placementMembers(d)
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range []*Server{second, first} {
		c, _, _, err := s.scopes.preparePGCatalog(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		s.scopes.replacePGCatalog(c)
		if err = s.scopes.advanceGroup(c, group.String()); err != nil {
			t.Fatal(err)
		}
		if _, ok := c.plans.Load(group.String()); !ok {
			t.Fatalf("observer %d did not solve", i)
		}
	}
	// Hold both answers until both real peer RPCs have completed.
	type offerResult struct {
		owner   client.ID
		release func()
		err     error
	}
	for attempt := 0; attempt < 10; attempt++ {
		start := make(chan struct{})
		answers := make(chan offerResult, 2)
		for _, s := range []*Server{first, second} {
			go func() {
				<-start
				owner, release, err := s.scopes.offerPlanning(s.ctx, s.currentSystem.Load(), d, members)
				answers <- offerResult{owner, release, err}
			}()
		}
		close(start)
		x, y := <-answers, <-answers
		if x.err != nil || y.err != nil || x.owner != y.owner {
			t.Fatal("concurrent offers", x.owner, y.owner, x.err, y.err)
		}
		x.release()
		y.release()
	}
	// Two contenders registered before either can finish its peer query.
	lo := &planningOffer{view: first.currentSystem.Load(), preferred: first.scopes.node}
	hi := &planningOffer{view: second.currentSystem.Load(), preferred: second.scopes.node}
	first.scopes.offers.Store(group.String(), lo)
	second.scopes.offers.Store(group.String(), hi)
	if second.scopes.considerOffer(group.String(), hi.view, first.scopes.node) != first.scopes.node || first.scopes.considerOffer(group.String(), lo.view, second.scopes.node) != first.scopes.node {
		t.Fatal("competing offers diverged")
	}
	first.scopes.offers.Delete(group.String())
	second.scopes.offers.Delete(group.String())
	// A later lower ID must respect the already active higher ID.
	owner, end, err := second.scopes.offerPlanning(second.ctx, second.currentSystem.Load(), d, members)
	if err != nil || owner != second.scopes.node {
		t.Fatal(owner, err)
	}
	defer end()
	for i, reason := range []uint8{loadStorage, loadNetwork} {
		now := time.Unix(100+int64(i)*100, 0)
		for n := 0; n <= 3; n++ {
			first.ioPriority.recordDelay(bucket.ID(), reason, dashboardRateInterval)
			first.sampleLoad(now.Add(time.Duration(n) * dashboardRateInterval))
			if _, ok := first.scopes.loads.Load(group.String()); ok != (n == 3) {
				t.Fatal("unexpected trigger", n, reason)
			}
		}
		c, _, _, err := first.scopes.preparePGCatalog(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		first.scopes.replacePGCatalog(c)
		if err = first.scopes.advanceGroup(c, group.String()); err != nil {
			t.Fatal(err)
		}
		load, ok := second.scopes.loads.LoadAndDelete(group.String())
		if !ok || load.(*loadTrigger).reasons != reason {
			t.Fatal("lost load reason", reason)
		}
		if _, ok := c.plans.Load(group.String()); ok {
			t.Fatal("second solve during bound round")
		}
		if _, ok := first.scopes.loads.Load(group.String()); ok {
			t.Fatal("acknowledged load left queued")
		}
	}
}
