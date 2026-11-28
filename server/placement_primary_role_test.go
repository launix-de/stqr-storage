// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"reflect"
	"testing"
)

func TestPlacementPrimaryRoleCountGapRetainsCopiesAndSettles(t *testing.T) {
	owner, a, b := client.ID{1}, client.ID{2}, client.ID{3}
	bucket := client.ID{9}
	image := &placementImage{primaries: map[client.ID]uint64{owner: 3, a: 0, b: 0}}
	shapes := []placementShape{{bucket: bucket, copies: 3}}
	entry := client.RangeEntry{Locations: []client.Location{{Node: owner, Volume: client.ID{11}, Role: 0}, {Node: b, Volume: client.ID{13}, Role: 1}, {Node: a, Volume: client.ID{12}, Role: 1}}}
	descriptions := map[client.ID]BucketDescription{bucket: {ID: bucket.String()}}
	original := append([]client.Location(nil), entry.Locations...)
	for i := 0; i < 20; i++ {
		target, ok := placementPrimaryRoleTarget(image, shapes, []client.RangeEntry{entry}, descriptions)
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
	target, ok := placementPrimaryRoleTarget(image, shapes, []client.RangeEntry{entry}, descriptions)
	if !ok || target.locations[0].Node != b {
		t.Fatal("did not choose remaining underrepresented replica", target, ok)
	}
	for _, counts := range []map[client.ID]uint64{{owner: 1, a: 1, b: 1}, {owner: 2, a: 1, b: 1}, {owner: 0, a: 2, b: 2}} {
		image.primaries = counts
		if target, ok := placementPrimaryRoleTarget(image, shapes, []client.RangeEntry{entry}, descriptions); ok {
			t.Fatal("tie or gap<=1 moved incumbent", target)
		}
	}
	// Even a large owner gap cannot create a new copy or a replica for an
	// ordinary single-owner map.
	image.primaries = map[client.ID]uint64{owner: 100}
	entry.Locations = entry.Locations[:1]
	if _, ok := placementPrimaryRoleTarget(image, shapes, []client.RangeEntry{entry}, descriptions); ok {
		t.Fatal("role balancing creates replicas")
	}
}
