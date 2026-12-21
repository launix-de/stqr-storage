// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPressureDuringReplicaAddition(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s := a.node
	r := s.scopes
	disk := addReplicaDataVolume(t, s, "full", "hdd", 16<<20)
	addReplicaDataVolume(t, b.node, "replica", "hdd", 16<<20)
	awaitReplicaDestinations(t, s, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, 0, PlacementMask{Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesAll}}, Storage: &policy})
	bucket := replicaTestBucket(t, s, group, "blocked")
	alt := addReplicaDataVolume(t, s, "relief", "hdd", 32<<20)
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, s, group, 1, PlacementMask{NodeSelection: "all", Storage: &policy})
	p := publishedMove(t, s, bucket)
	if !p.ReplicaAdd {
		t.Fatal("expected replica addition")
	}
	if err := r.reserve(p); err != nil {
		t.Fatal(err)
	}
	r.needRebuild.Store(false)
	r.allGroups.Store(false)
	if !r.requestSpace(bucket.ID(), volume.ObjectID{1}, 64<<10, disk.Identity().VolumeID) || !r.needRebuild.Load() || r.allGroups.Load() {
		t.Fatal("pressure during move did not latch its scope")
	}
	if err := r.move(s.ctx, p); err != nil {
		t.Fatal(err)
	}
	publishGroup(t, s, group)
	cur := s.currentSystem.Load()
	id := client.ID(bucket.ID())
	row, _ := cur.placement.lookup(id, client.ObjectID{})
	if len(row.Locations) != 2 || row.Locations[0].Volume != client.ID(disk.Identity().VolumeID) || len(cur.next.bucketEntries(id)) != 0 {
		t.Fatal("expected unchanged primary after promotion", row)
	}
	ds := []BucketDescription{bucket.Describe()}
	if !r.hasPressure(ds) {
		t.Fatal("promotion lost pressure")
	}
	publishGroup(t, s, group)
	goal, ok := s.currentSystem.Load().next.lookup(id, client.ObjectID{})
	if !ok || len(goal.Locations) != 2 {
		t.Fatal("no relief", goal)
	}
	for _, loc := range goal.Locations {
		if loc.Node == r.node && loc.Volume != client.ID(alt.Identity().VolumeID) {
			t.Fatal("still on full disk", loc)
		}
	}
	if r.hasPressure(ds) {
		t.Fatal("consumed pressure remained queued")
	}
}

func TestPressureFrameDoesNotEvict(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	disk := addReplicaDataVolume(t, a.node, "source", "hdd", 16<<20)
	addReplicaDataVolume(t, b.node, "peer", "hdd", 16<<20)
	awaitReplicaDestinations(t, a.node, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, a.node, group, "frames")
	patch, _ := a.node.routingPatch(bucket.ID(), volume.ObjectID{})
	row := patch.Entries[0]
	row.Locations = []client.Location{{Node: a.node.scopes.node, Volume: client.ID(disk.Identity().VolumeID), Class: uint8(volume.HDD)}}
	patch.Entries = nil
	for i := 0; i < 256; i++ {
		row.Start[0] = byte(i)
		row.PrefixBits = 8
		patch.Entries = append(patch.Entries, row)
	}
	image, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	a.node.placement.Store(image)
	b.node.placement.Store(image)
	for i := 0; i < 256; i++ {
		if !a.node.scopes.requestSpace(bucket.ID(), volume.ObjectID{byte(i)}, uint64(i+1)) {
			t.Fatal(i)
		}
	}
	ds := []BucketDescription{bucket.Describe()}
	if err := a.node.scopes.forwardPressure(a.node.ctx, b.node.scopes.node, ds); err != nil {
		t.Fatal(err)
	}
	old, hints := b.node.scopes.pendingPressure(ds, image)
	if len(hints) != 256 || a.node.scopes.hasPressure(ds) {
		t.Fatal("wire frame lost demand", len(hints))
	}
	for _, h := range hints {
		if h.needed != uint64(h.object[0])+1 {
			t.Fatal("incorrect hint", h)
		}
	}
	newer := hints[0]
	newer.needed++
	b.node.scopes.queuePressure(newer)
	b.node.scopes.consumePressure(old)
	_, hints = b.node.scopes.pendingPressure(ds, image)
	if len(hints) != 1 || hints[0].needed != newer.needed {
		t.Fatal("in-flight solve discarded newer failure", hints)
	}
}
