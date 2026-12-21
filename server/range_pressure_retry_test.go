// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

func TestCapacityRetriesDoNotRescanPendingOrActiveHandoff(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "retry-pressure-source", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "retry-pressure")
	addReplicaDataVolume(t, target.node, "retry-pressure-target", "hdd", 32<<20)
	reviewWaitDest(t, source.node, 2)
	for i := 0; i < 256; i++ {
		id := volume.ObjectID{byte(i)}
		if _, err := b.Put(context.Background(), userPrincipal(t, source.node), id, []byte("x"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.CheckpointThrough(src.Stats().Generation); err != nil {
		t.Fatal(err)
	}
	src.SetCacheLimits(1, 4096)
	id := volume.ObjectID{0x40, 1}
	r := source.node.scopes
	if !r.requestSpace(b.ID(), id, 64<<10, src.Identity().VolumeID) {
		t.Fatal("no capacity wait")
	}
	check := func(name string) {
		t.Helper()
		before := testStorageReadBytes(src.IOStats())
		for i := 0; i < 100; i++ {
			if !r.requestSpace(b.ID(), id, 64<<10, src.Identity().VolumeID) {
				t.Fatal(name, "lost pending wait")
			}
		}
		if reads := testStorageReadBytes(src.IOStats()) - before; reads != 0 {
			t.Errorf("%s retries reread %d index bytes", name, reads)
		}
	}
	check("queued")
	plan, ok := publishedPressure(t, source, target, b, id, 64<<10)
	if !ok {
		t.Fatal("missing queued plan")
	}
	if err := r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	check("active")
}

// Exercise the same notification, coordinator and immutable map publication
// used by the workers. No destination is selected in the fixture.
func publishedPressure(t *testing.T, source, target *daemonTestNode, b *Bucket, id volume.ObjectID, needed uint64) (rangePlan, bool) {
	t.Helper()
	r := source.node.scopes
	if !r.requestSpace(b.ID(), id, needed) {
		t.Fatal("owner rejected pressure")
	}
	group := b.Describe().Policy.PlacementGroup
	coord := source
	if target.node.scopes.node.String() < r.node.String() {
		coord = target
	}
	advance := func(n *daemonTestNode) {
		scopes := n.node.scopes
		c, _, _, err := scopes.preparePGCatalog(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		scopes.replacePGCatalog(c)
		if err = scopes.advanceGroup(c, group, true); err != nil {
			t.Fatal(err)
		}
	}
	if coord != source {
		advance(source)
	}
	advance(coord)
	before, ok := source.node.routingPatch(b.ID(), id)
	if !ok {
		t.Fatal("no current placement")
	}
	row, ok := source.node.currentSystem.Load().next.lookup(client.ID(b.ID()), client.ObjectID(id))
	if !ok {
		return rangePlan{}, false
	}
	return r.diffPlacementTarget(placementTarget{description: b.Describe(), shape: placementShape{client.ID(b.ID()), row.Start, row.PrefixBits, len(row.Locations)}, locations: row.Locations}, before)
}
