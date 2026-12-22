// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacementMeasuredWriteSplit(t *testing.T) {
	id := client.ID{1}
	row := client.RangeEntry{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: client.ID{2}, Volume: client.ID{3}}}}
	image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{row}, Addresses: []client.NodeAddress{{Node: client.ID{2}, Addresses: []string{"http://node:7419"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	x := placementShape{bucket: id, copies: 1}
	trigger := uint8(0)
	if _, _, ok := loadCandidates(trigger, x, row); ok {
		t.Fatal("network delay triggered disk split")
	}
	trigger = loadStorage
	left, right, ok := loadCandidates(trigger, x, row)
	if !ok {
		t.Fatal("missing candidate")
	}
	a, b := placementShape{id, left.Start, 1, 1}, placementShape{id, right.Start, 1, 1}
	now := time.Now()
	m := newRangeMetric(now.Add(-3 * time.Second))
	m.active.Store(now.UnixNano())
	m.halves[0].write.Add(300)
	m.halves[1].write.Add(600)
	m.halves[1].read.Add(60)
	m.sample(now, 7*24*time.Hour)
	r := &rangeManager{}
	r.metrics.Store(rangeMetricKey{bucket: id}, m)
	measurements := map[rangeMetricKey]placementMeasurement{}
	for _, child := range []placementShape{a, b} {
		read, write := r.measuredWorkload(child, image)
		if child == a && (read != 0 || write != 100) || child == b && (read != 20 || write != 200) {
			t.Fatal(read, write)
		}
		measurements[rangeMetricKey{id, child.start, 1}] = placementMeasurement{cost: 1000, read: read, write: write}
	}
	if !r.canStripeWrites(a, b, image, measurements) {
		t.Fatal("measured writes ignored")
	}
	measurements[rangeMetricKey{id, b.start, 1}] = placementMeasurement{cost: 1000}
	if r.canStripeWrites(a, b, image, measurements) {
		t.Fatal("single hot key triggered split")
	}
}

func TestPlacementSameDiskIsNotWriteHeadroom(t *testing.T) {
	node := client.ID{1}
	d := []placementDemand{{Copies: 1}, {Copies: 1}}
	disks := []placementResource{{Node: node, Capacity: 10000, Free: 8000}, {Node: node, Capacity: 10000, Free: 10000}}
	options := []placementOption{{Volume: 0, Existing: true, Held: 1000}, {Volume: 1, Allocate: 1000, Move: 1000}, {Range: 1, Volume: 0, Existing: true, Held: 1000}, {Range: 1, Volume: 1, Allocate: 1000, Move: 1000}}
	in := improvementInput(d, options)
	in.Weights = &placementScore{Move: 1, Traffic: 1}
	for i := range in.Work {
		in.Work[i] = placementWorkload{Physical: 1000, Write: 1 << 20}
	}
	for _, shared := range []bool{false, true} {
		plan := placementSolution{Assignments: [][]int{{0}, {2}}, Order: []int{0, 1}}
		if shared {
			in.Media = placementMedia(client.ID{2}, []rangeDestination{{node: node}, {node: node}})
		}
		result := improvePlacement(context.Background(), d, disks, options, nil, &plan, in, placementImproveBudget, 17)
		if (result.Accepted > 0) == shared {
			t.Fatal(shared, result, plan)
		}
		assertImprovementValid(t, d, disks, options, nil, plan)
	}
}

func TestPlacementWriteSplitAfterDwell(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s := a.node
	addReplicaDataVolume(t, s, "source", "hdd", 32<<20)
	addReplicaDataVolume(t, b.node, "peer", "hdd", 32<<20)
	awaitReplicaDestinations(t, s, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, s, group, "split-after-dwell")
	id := client.ID(bucket.ID())
	image := s.currentSystem.Load().placement
	row, _ := image.lookup(id, client.ObjectID{})
	now := time.Now()
	catalog, _, _, err := s.scopes.preparePGCatalog(now)
	if err != nil {
		t.Fatal(err)
	}
	s.scopes.replacePGCatalog(catalog)
	defer s.scopes.replacePGCatalog(nil)
	// Establish a baseline and a completed idle interval on both destinations.
	for _, snap := range catalog.snapshots {
		for i := 1; i <= 2; i++ {
			snap.Sequence += 100
			snap.CapturedUnixNS = uint64(now.Add(time.Duration(i) * dashboardRateInterval).UnixNano())
			if snap.Node == s.scopes.node {
				s.statistics.observe(snap, nil)
			} else {
				s.statistics.observePeer(snap)
			}
		}
	}
	measurements := map[rangeMetricKey]placementMeasurement{}
	for _, x := range []rangeMetricKey{{bucket: id}, {bucket: id, bits: 1}, {bucket: id, start: client.ObjectID{128}, bits: 1}} {
		measurements[x] = placementMeasurement{load: loadStorage, cost: 1 << 20, write: 30 << 20, retained: map[volume.ID]uint64{volume.ID(row.Locations[0].Volume): 1 << 20}}
	}
	for _, elapsed := range []time.Duration{0, placementBalanceDwell} {
		plan := s.scopes.planTargets(image, group.String(), []BucketDescription{bucket.Describe()}, now.Add(elapsed), measurements, nil, s.placementGroups.Load())
		if plan == nil || plan.pending != 0 {
			t.Fatal(plan)
		}
		if !plan.refine {
			t.Fatal("proposal changed with admission time", plan)
		}
		admitted := s.scopes.admitPlacement(group.String(), now.Add(elapsed), plan)
		if elapsed == 0 {
			if admitted {
				t.Fatal("unconfirmed split", plan)
			}
		} else if !admitted || len(plan.targets) != 1 || plan.targets[0].shape.bits != 1 || !slices.Equal(plan.targets[0].locations, row.Locations) {
			t.Fatal("split changed owners", plan)
		}
	}
}

// A pending replication policy must survive a generation with unchanged
// authority. No load event is necessary to make the same budget decision.
func TestPlacementOversizePolicyCopy(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s := a.node
	addReplicaDataVolume(t, s, "source", "hdd", 32<<20)
	addReplicaDataVolume(t, b.node, "peer", "hdd", 32<<20)
	awaitReplicaDestinations(t, s, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, s, group, "bounded-policy")
	d := bucket.Describe()
	desired := d.Policy
	desired.Version++
	desired.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	d.DesiredPolicy = &desired
	image := s.placement.Load()
	id := client.ID(bucket.ID())
	row, _ := image.lookup(id, client.ObjectID{})
	now := time.Now()
	catalog, _, _, err := s.scopes.preparePGCatalog(now)
	if err != nil {
		t.Fatal(err)
	}
	s.scopes.replacePGCatalog(catalog)
	defer s.scopes.replacePGCatalog(nil)
	for _, snap := range catalog.snapshots {
		for i := 1; i <= 2; i++ {
			snap.Sequence += 100
			snap.CapturedUnixNS = uint64(now.Add(time.Duration(i) * dashboardRateInterval).UnixNano())
			snap.NetReadBytes += 3 << 20
			snap.NetWriteBytes += 3 << 20
			if snap.Node == s.scopes.node {
				s.statistics.observe(snap, nil)
			} else {
				s.statistics.observePeer(snap)
			}
		}
	}
	now = time.Now()
	for _, n := range []uint64{12 << 20, 8 << 20, 12 << 20} {
		metrics := map[rangeMetricKey]placementMeasurement{{bucket: id}: {cost: n, retained: map[volume.ID]uint64{volume.ID(row.Locations[0].Volume): n}}}
		plan := s.scopes.planTargets(image, group.String(), []BucketDescription{d}, now, metrics, nil, s.placementGroups.Load())
		if plan == nil || len(plan.targets) != 1 || plan.pending != 0 {
			t.Fatal("missing policy work", plan)
		}
		if n > 10<<20 {
			if !plan.refine || plan.seconds != 0 || !slices.Equal(plan.targets[0].locations, row.Locations) {
				t.Fatal("oversized copy admitted", plan)
			}
		} else if plan.refine || len(plan.targets[0].locations) != 2 || plan.seconds > 10 {
			t.Fatal("small copy rejected", plan)
		}
		s.scopes.loads.Store(group.String(), &loadTrigger{bucket: id, reasons: loadQuiet})
	}
}
