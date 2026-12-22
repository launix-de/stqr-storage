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
		if p, ok := r.inspectSolverDiff(m); ok {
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
	in := placementImproveInput{Work: []placementWorkload{{Physical: float64(mb), Read: float64(10 * mb)}, {Physical: float64(mb), Read: float64(10 * mb)}}, BackgroundRead: []float64{float64(60 * mb), float64(10 * mb), 0}, Network: []uint64{mb, mb, 2 * mb, 0, mb}, Horizon: 30, Movable: []bool{true, false}, LimitMoves: true, CopyBudget: placementAmount{lo: mb}, NetworkBudget: placementAmount{lo: mb}}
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
	s, b, first, second := membershipFixture(t)
	r, d := s.scopes, b.Describe()
	entry := s.placement.Load().bucketEntries(client.ID(b.ID()))[0]
	if entry.Locations[0].Volume != (client.ID{}) {
		t.Fatal("expected recovered read cohort")
	}
	id, pin := client.ID(first.Identity().VolumeID), client.ID(second.Identity().VolumeID)
	eligible := map[client.ID]bool{id: true, pin: true}
	if origin := s.currentSystem.Load().recoveryOrigin(client.ID(b.ID()), entry); origin == nil || origin.WriteVolume == nil || *origin.WriteVolume != pin {
		t.Fatal("missing recovery write pin")
	}
	if r.placementRequired(d, entry, 1, eligible, nil) {
		t.Fatal("healthy cohort requires repair")
	}
	for _, volumeID := range []client.ID{id, pin} {
		if !r.placementRequired(d, entry, 1, map[client.ID]bool{id: volumeID != id, pin: volumeID != pin}, nil) {
			t.Fatal("excluded cohort disk declared healthy", volumeID)
		}
		if !r.placementRequired(d, entry, 1, eligible, map[client.ID]uint64{volumeID: 1}) {
			t.Fatal("pressure ignored", volumeID)
		}
	}
	// Unrelated disks cannot trigger movement. Conversely, zero by itself
	// proves nothing without the exact bucket and range recovery binding.
	if r.placementRequired(d, entry, 1, eligible, map[client.ID]uint64{{77}: 1}) {
		t.Fatal("unrelated pressure manufactured a repair")
	}
	unknown := d
	unknown.ID = (volume.ID{77}).String()
	if !r.placementRequired(unknown, entry, 1, eligible, nil) {
		t.Fatal("no recovery origin for bucket")
	}
	entry.PrefixBits = 255
	if !r.placementRequired(d, entry, 1, eligible, nil) {
		t.Fatal("parent binding used as proof for unknown child")
	}
}

func TestPlacementMissingTelemetryResetsOptionalDwell(t *testing.T) {
	r, _, _, _, d := placementInventoryFixture(t)
	r.server.scopes = r
	r.balanceGroups = map[string]*placementBalanceGate{"": {since: time.Now().Add(-placementBalanceDwell), active: true}}
	plan := r.buildPlacementTargets("", []BucketDescription{d})
	r.admitPlacement("", time.Now(), plan)
	gate := r.balanceGroups[""]
	if gate.active || !gate.since.IsZero() {
		t.Fatal("unknown interval retained optional admission", gate)
	}
}

func TestUnboundCURSurvivesProgressBeforePromotion(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "data", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "upgrade")
	id := client.ID(b.ID())
	cur := *s.currentSystem.Load()
	// The range journal has pinned the imported row, but the coordinator
	// has not promoted NEXT. A user creation must still carry the old CUR.
	cur.next = cur.placement
	cur.patches = append([]client.MapPatch(nil), cur.patches...)
	for i, p := range cur.patches {
		if p.Bucket == id {
			rows := cur.placement.bucketEntries(id)
			rows[0].Locations[0].Volume = client.ID{}
			cur.patches[i].Entries = rows
		}
	}
	var err error
	cur.placement, err = buildPlacement(cur.patches)
	if err != nil {
		t.Fatal(err)
	}
	s.currentSystem.Store(&cur)
	proposed := cur
	proposed.manifest.Sequence++
	proposed.manifest.ScopeGenerations = scopeGenerations(&cur, proposed.manifest, proposed.descriptions)
	var proposal controlProposal
	proposal.Claim.Base.Sequence = cur.manifest.Sequence
	if err := s.validatePublishedPlacement(&proposed, proposal); err != nil {
		t.Fatal(err)
	}
	// The decision is visible to routing but cleanup has not finished.
	// Installation must preserve it and reject an unproven change.
	node := cur.next.bucketEntries(id)[0].Locations[0].Node
	plan := rangePlan{Source: node, Before: client.MapPatch{Bucket: id, Entries: cur.placement.bucketEntries(id)[:1]}, After: client.MapPatch{Bucket: id, Entries: cur.next.bucketEntries(id)[:1]}}
	txn := &rangeTxn{plan: plan, decision: &rangeCommit{}, usageApplied: true}
	r := rangeManager{server: s, node: node, order: [][32]byte{{1}}, txns: map[[32]byte]*rangeTxn{{1}: txn}}
	pub, err := r.preparePublishedGenerationLocked(&proposed)
	if err != nil {
		t.Fatal(err)
	}
	if got := pub.image.bucketEntries(id)[0]; !sameRangeAuthority(got, plan.After.Entries[0]) {
		t.Fatal("installation lost handoff progress")
	}
	txn.decision = nil
	if _, err := r.preparePublishedGenerationLocked(&proposed); err != errControlConflict {
		t.Fatal("accepted unproven routing change", err)
	}
	// The same proposal after promotion would roll back authority.
	promoted := cur
	promoted.placement = cur.next
	s.currentSystem.Store(&promoted)
	if err := s.validatePublishedPlacement(&proposed, proposal); err == nil {
		t.Fatal("accepted a return to the unbound owner after promotion")
	}
}
