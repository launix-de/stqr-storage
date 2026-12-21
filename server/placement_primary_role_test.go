// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"reflect"
	"testing"
	"time"
)

func TestPlacementPrimaryRoleCountGapRetainsCopiesAndSettles(t *testing.T) {
	owner, a, b := client.ID{1}, client.ID{2}, client.ID{3}

	image := &placementImage{primaries: map[client.ID]uint64{owner: 3, a: 0, b: 0}}

	entry := client.RangeEntry{Locations: []client.Location{{Node: owner, Volume: client.ID{11}, Role: 0}, {Node: b, Volume: client.ID{13}, Role: 1}, {Node: a, Volume: client.ID{12}, Role: 1}}}

	original := append([]client.Location(nil), entry.Locations...)
	for i := 0; i < 20; i++ {
		target, ok := improvedRole(image, entry)
		if !ok || target.locations[0].Node != a {
			t.Fatal("count-gap ranking depends on query cadence/order", target, ok)
		}
		if len(target.locations) != 3 || target.locations[0].Volume != (client.ID{12}) {
			t.Fatal("invented payload destination", target)
		}
		if !reflect.DeepEqual(entry.Locations, original) {
			t.Fatal("modified immutable placement")
		}
	}
	// Counts change only with accepted authority publication, never a query.
	image.primaries = map[client.ID]uint64{owner: 2, a: 1, b: 0}
	target, ok := improvedRole(image, entry)
	if !ok || target.locations[0].Node != b {
		t.Fatal("did not choose remaining underrepresented replica", target, ok)
	}
	for _, counts := range []map[client.ID]uint64{{owner: 1, a: 1, b: 1}, {owner: 2, a: 1, b: 1}, {owner: 0, a: 2, b: 2}} {
		image.primaries = counts
		if target, ok := improvedRole(image, entry); ok {
			t.Fatal("tie or gap<=1 moved incumbent", target)
		}
	}
	// Even a large owner gap cannot create a new copy or a replica for an
	// ordinary single-owner map.
	image.primaries = map[client.ID]uint64{owner: 100}
	entry.Locations = entry.Locations[:1]
	if _, ok := improvedRole(image, entry); ok {
		t.Fatal("role balancing creates replicas")
	}
}

// Exercise the same bounded optimizer as a rebuild with no copy budget.
func improvedRole(image *placementImage, entry client.RangeEntry) (placementTarget, bool) {
	n := len(entry.Locations)
	inputs := placementImproveInput{Work: []placementWorkload{{Replicated: n > 1, Primary: entry.Locations[0].Node}}, PrimaryLoads: map[client.ID]float64{}, Network: make([]uint64, n), Held: make([]uint64, n)}
	for node, count := range image.primaries {
		inputs.PrimaryLoads[node] = float64(count) * (1 << 20)
	}
	demands := []placementDemand{{Copies: n}}
	var resources []placementResource
	var options []placementOption
	for i, loc := range entry.Locations {
		resources = append(resources, placementResource{Node: loc.Node, Capacity: 8 << 20, Free: 4 << 20})
		options = append(options, placementOption{Volume: i, Existing: true, Current: i == 0})
	}
	x := solvePlacement(demands, resources, options, nil)
	improvePlacement(context.Background(), demands, resources, options, nil, &x, inputs, 100*time.Millisecond, 1)
	var target placementTarget
	for _, i := range x.Assignments[0] {
		target.locations = append(target.locations, entry.Locations[i])
	}
	return target, target.locations[0].Node != entry.Locations[0].Node
}
