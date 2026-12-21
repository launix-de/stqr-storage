package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

func TestPGRebuildHistoryOutOfOrder(t *testing.T) {
	parent := rangeWireFixture(t)
	before := parent.After
	before.Begin = parent.Moving.Start
	before.Entries = []client.RangeEntry{parent.After.Entries[1]}
	child, err := planRangeMove(before, before.Entries[0], client.ID{1}, volume.ID{4}, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, reverse := range []bool{false, true} {
		name := "parent-first"
		if reverse {
			name = "child-first"
		}
		t.Run(name, func(t *testing.T) {
			s := &Server{}
			patches := []client.MapPatch{parent.Before}
			image, err := buildPlacement(patches)
			if err != nil {
				t.Fatal(err)
			}
			s.currentSystem.Store(&systemView{patches: patches, placement: image})
			s.placement.Store(image)
			r := &rangeManager{server: s, node: client.ID{9}, txns: map[[32]byte]*rangeTxn{}}
			for _, p := range []rangePlan{parent, child} {
				c := &rangeCommit{ID: p.id(), Digest: [32]byte{1}, Source: client.Proof{Node: p.Source, RecordSequence: 1, Digest: [32]byte{2}}, Target: client.Proof{Node: p.Target, RecordSequence: 2, Digest: [32]byte{3}}}
				txn := &rangeTxn{plan: p, decision: c}
				if !r.validCommit(txn, *c, true) {
					t.Fatal("invalid observed fixture")
				}
				r.txns[p.id()] = txn
			}
			r.order = [][32]byte{parent.id(), child.id()}
			if reverse {
				r.order = [][32]byte{child.id(), parent.id()}
			}
			for i := 0; i < 2; i++ {
				if err := r.rebuildLocked(); err != nil {
					t.Fatal(err)
				}
			}
			got, ok := s.placement.Load().lookup(parent.Before.Bucket, client.ObjectID(parent.Moving.Start))
			if !ok || got.OwnerEpoch != child.After.Entries[0].OwnerEpoch || got.Locations[0].Node != (client.ID{1}) {
				t.Fatalf("valid child commit lost after replay twice: owner=%s epoch=%d; expected owner=%s epoch=%d", got.Locations[0].Node, got.OwnerEpoch, client.ID{1}, child.After.Entries[0].OwnerEpoch)
			}
		})
	}
}

// Manual worker fixtures inspect only committed NEXT rows.
func (r *rangeManager) planNext() (rangePlan, bool) {
	for _, d := range r.server.bucketSnapshots() {
		if p, ok := r.fixturePlacementStep(d); ok {
			return p, true
		}
	}
	return rangePlan{}, false
}
func (r *rangeManager) fixturePlacementStep(d BucketDescription) (rangePlan, bool) {
	id := client.ID(newVolumeID(d.ID))
	for _, row := range r.server.currentSystem.Load().next.bucketEntries(id) {
		before, ok := r.server.routingPatch(volume.ID(id), volume.ObjectID(row.Start))
		if ok && before.Entries[0].Locations[0].Node == r.node {
			return r.diffPlacementTarget(placementTarget{description: d, shape: placementShape{id, row.Start, row.PrefixBits, len(row.Locations)}, locations: row.Locations}, before)
		}
	}
	return rangePlan{}, false
}
func (r *rangeManager) inspectSolverDiff(m *placementTargetMap) (rangePlan, bool) {
	for _, t := range m.targets {
		before, known := r.server.routingPatch(volume.ID(t.shape.bucket), volume.ObjectID(t.shape.start))
		if known && before.Entries[0].Locations[0].Node == r.node {
			if p, ok := r.diffPlacementTarget(t, before); ok {
				return p, true
			}
		}
	}
	return rangePlan{}, false
}

// Local projection used for capacity admission and single-node fixtures.
// Rebuild workers obtain their executable decisions from coordinatedTargets.
func (r *rangeManager) buildPlacementTargets(group string, descriptions []BucketDescription) *placementTargetMap {
	return r.buildPlacementTargetsAt(group, descriptions, time.Now())
}
func (r *rangeManager) buildPlacementTargetsAt(group string, descriptions []BucketDescription, now time.Time, fresh ...bool) *placementTargetMap {
	return r.planTargets(r.server.placement.Load(), group, descriptions, now, nil, nil, r.server.placementGroups.Load(), fresh...)
}
