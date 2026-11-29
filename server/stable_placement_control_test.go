// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestHealthyPlacementKeepsAuthorityBeforeOptionalDwell(t *testing.T) {
	r, v, _, patch, d := placementInventoryFixture(t)
	s := r.server
	s.cfg.Node.ID = r.node.String()
	s.scopes = r
	patch.Entries[0].Locations[0].Class = uint8(volume.HDD)
	image, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	start := time.Now()
	before := v.IOStats()
	for i := 0; i < 12; i++ {
		snap := client.StatsSnapshot{Node: r.node, BootID: s.boot, Sequence: uint64(i + 1), CapturedUnixNS: uint64(start.Add(time.Duration(i) * 3 * time.Second).UnixNano()), Volumes: []client.VolumeStats{{ID: client.ID(v.Identity().VolumeID), Class: uint8(volume.HDD), State: 1, CapacityPhysical: 32 << 20, AdmissionFreePhysical: 28 << 20, IO: client.IOStats{PhysicalReadBytes: uint64(i) * 1000000}}}}
		if i > 0 {
			s.statistics.observe(snap, nil)
		} // includes initially unknown telemetry
		if i == 8 {
			s.statistics.mu.Lock()
			s.statistics.received = time.Now().Add(-time.Hour)
			s.statistics.mu.Unlock()
		}
		r.pgCatalog.Store(&pgRebuildCatalog{captured: time.Now(), snapshots: []client.StatsSnapshot{snap}, seen: map[client.ID]time.Time{r.node: time.Now()}})
		if i == 4 {
			r.balanceRestUntil = time.Now().Add(time.Hour)
		}
		m := r.buildPlacementTargets("", []BucketDescription{d})
		if m == nil || m.pending != 0 {
			t.Fatalf("HEALTHY_PLACEMENT_PENDING frame%d: %+v", i, m)
		}
		if i >= 4 && (len(m.targets) != 0 || m.improvement.Attempts != 0) {
			t.Fatal("rest compiled an optional graph", i, m)
		}
		if p, ok := r.nextPlacementTarget(m); ok {
			t.Fatal("healthy map emits movement", p)
		}
		if s.placement.Load() != image || len(r.txns) != 0 || len(r.pgStates) != 0 {
			t.Fatal("healthy/no-op advanced map or round")
		}
	}
	after := v.IOStats()
	if testStorageReadBytes(before) != testStorageReadBytes(after) || before.WriteBytes != after.WriteBytes {
		t.Fatal("quiet target compiler performed storage I/O")
	}
}

func TestPlacementRequiredRankingDoesNotSpendExtraCopies(t *testing.T) {
	const mb = uint64(1 << 20)
	d := []placementDemand{{Copies: 1}, {Copies: 1}}
	v := []placementResource{{Node: client.ID{1}, Capacity: 100 * mb, Free: 90 * mb}, {Node: client.ID{2}, Capacity: 100 * mb, Free: 90 * mb}, {Node: client.ID{3}, Capacity: 100 * mb, Free: 90 * mb}}
	// First range already MUST move. The second is healthy and frozen, even if
	// moving it would improve the advisory score.
	o := []placementOption{{Range: 0, Volume: 0, Move: mb, Allocate: mb}, {Range: 0, Volume: 1, Move: mb, Allocate: mb}, {Range: 0, Volume: 2, Move: 2 * mb, Allocate: mb}, {Range: 1, Volume: 0, Existing: true}, {Range: 1, Volume: 1, Move: mb, Allocate: mb}}
	x := placementSolution{Assignments: [][]int{{0}, {3}}, Order: []int{0, 1}}
	in := placementImproveInput{Work: []placementWorkload{{Physical: float64(mb), Read: float64(10 * mb)}, {Physical: float64(mb), Read: float64(10 * mb)}}, BackgroundRead: []float64{float64(60 * mb), float64(10 * mb), 0}, Held: make([]uint64, len(o)), Network: []uint64{mb, mb, 2 * mb, 0, mb}, Horizon: 30, Movable: []bool{true, false}, LimitMoves: true, CopyBudget: placementAmount{lo: mb}, NetworkBudget: placementAmount{lo: mb}}
	result := improvePlacement(context.Background(), d, v, o, nil, &x, in, placementImproveBudget, 19)
	if x.Assignments[0][0] != 1 || x.Assignments[1][0] != 3 || result.Accepted == 0 {
		t.Fatal("weekly ranking missed bounded required improvement", x, result)
	}
	var copy, network uint64
	for _, ids := range x.Assignments {
		for _, id := range ids {
			copy += o[id].Move
			network += in.Network[id]
		}
	}
	if copy > mb || network > mb {
		t.Fatal("ranking enlarged mandatory budget", copy, network)
	}
	// Preserve integer bounds above2^53; a rounded float budget must not admit
	// even one extra byte. The cheapest baseline remains available.
	o[0].Move = 1 << 53
	o[1].Move = (1 << 53) + 1
	o[2].Move = (1 << 53) + 2
	in.CopyBudget = placementAmount{lo: 1 << 53}
	in.Network = []uint64{0, 0, 0, 0, 0}
	in.NetworkBudget = placementAmount{}
	x.Assignments = [][]int{{0}, {3}}
	improvePlacement(context.Background(), d, v, o, nil, &x, in, placementImproveBudget, 19)
	if x.Assignments[0][0] != 0 {
		t.Fatal("rounded copy budget admitted an extra byte", x)
	}
}

func TestPlacementBackgroundUnknownAndKnownZero(t *testing.T) {
	node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
	s := &Server{}
	r := &rangeManager{server: s}
	snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1, CapturedUnixNS: uint64(time.Now().UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
	r.pgCatalog.Store(&pgRebuildCatalog{snapshots: []client.StatsSnapshot{snap}})
	dest := []rangeDestination{{node: node, volume: client.VolumeStats{ID: disk}}}
	if _, _, known := r.placementBackgroundKnown(dest); known {
		t.Fatal("missing frame became idle")
	}
	s.statistics.observe(snap, nil)
	snap.Sequence++
	snap.CapturedUnixNS += uint64(3 * time.Second)
	s.statistics.observe(snap, nil)
	read, write, known := r.placementBackgroundKnown(dest)
	if !known || read[0] != 0 || write[0] != 0 {
		t.Fatal("measured zero lost", known, read, write)
	}
	s.statistics.mu.Lock()
	s.statistics.received = time.Now().Add(-time.Minute)
	s.statistics.mu.Unlock()
	if _, _, known := r.placementBackgroundKnown(dest); known {
		t.Fatal("stale frame became idle")
	}
}

func TestPlacementMetadataSeedIsStable(t *testing.T) {
	shapes := []placementShape{{bucket: client.ID{1}, copies: 1}}
	entries := []client.RangeEntry{{OwnerEpoch: 1, PolicyVersion: 2, Locations: []client.Location{{Node: client.ID{2}, Volume: client.ID{3}}}}}
	descriptions := map[client.ID]BucketDescription{{1}: {Revision: 4}}
	before := placementTargetSeed("pg", 7, shapes, entries, descriptions)
	for i := 0; i < 100; i++ {
		if seed := placementTargetSeed("pg", 7, shapes, entries, descriptions); seed != before {
			t.Fatal("query changes seed")
		}
	}
	entries[0].OwnerEpoch++
	if seed := placementTargetSeed("pg", 7, shapes, entries, descriptions); seed == before {
		t.Fatal("map metadata not included")
	}
}

func TestUnboundPlacementRequiresRealPhysicalRepair(t *testing.T) {
	r, v, _, p, d := placementInventoryFixture(t)
	entry := p.Entries[0]
	entry.Locations[0].Volume = client.ID{}
	id := client.ID(v.Identity().VolumeID)
	if r.placementRequired(d, entry, 1, map[client.ID]bool{id: true}, nil) {
		t.Fatal("healthy cohort requires repair")
	}
	for _, reason := range []string{"draining volume", "draining node", "class excluded", "mask excluded"} {
		if !r.placementRequired(d, entry, 1, map[client.ID]bool{}, nil) {
			t.Fatal("unbound physical exclusion declared healthy", reason)
		}
	}
	if !r.placementRequired(d, entry, 1, map[client.ID]bool{id: true}, map[client.ID]bool{id: true}) {
		t.Fatal("unbound pressure ignored")
	}
	// A registered scope can prove exact absence. Excluding an unrelated empty
	// source must not authorize a healthy cohort migration.
	empty := d
	empty.ID = (volume.ID{77}).String()
	if r.placementRequired(empty, entry, 1, map[client.ID]bool{}, nil) {
		t.Fatal("known empty unrelated store manufactured a repair")
	}
	// A nonempty parent is not proof about an unobserved child range.
	entry.PrefixBits = 255
	if !r.placementRequired(d, entry, 1, map[client.ID]bool{}, nil) {
		t.Fatal("unknown child accounting declared healthy")
	}
}

func TestPlacementMissingTelemetryResetsOptionalDwell(t *testing.T) {
	r, _, _, _, d := placementInventoryFixture(t)
	r.server.scopes = r
	r.balanceGroups = map[string]*placementBalanceGate{"": {since: time.Now().Add(-placementBalanceDwell), active: true}}
	r.buildPlacementTargets("", []BucketDescription{d})
	gate := r.balanceGroups[""]
	if gate.active || !gate.since.IsZero() {
		t.Fatal("unknown interval retained optional admission", gate)
	}
}
