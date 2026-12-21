// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestLegacyDeletingLeafScansOnlyItsDelta(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "legacy-leaf", "hdd", 32<<20)
	parent, _ := createProtocolBucket(t, s, "legacy-leaf-parent")
	leaf, _ := createProtocolBucket(t, s, "legacy-leaf-copy")
	ctx := context.Background()
	actor := userPrincipal(t, s)
	for i := byte(1); i <= 70; i++ {
		if _, err := parent.Put(ctx, actor, volume.ObjectID{i}, []byte{i}, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	if err := referenceAdminClone(t, s, parent, leaf); err != nil {
		t.Fatal(err)
	}
	leafOnly := volume.ObjectID{31: 99}
	if _, err := leaf.Put(ctx, actor, leafOnly, []byte("leaf value"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	p, d := parent.Describe(), leaf.Describe()
	// Legacy links predate both direction and generation metadata.
	p.COWGeneration, d.COWGeneration = 0, 0
	p.ClonePeers[0].Generation, d.ClonePeers[0].Generation = 0, 0
	p.ClonePeers[0].Direction = ""
	d.ClonePeers[0].Direction = ""
	d.State = BucketDeleting
	if err := s.buckets.saveBatch([]BucketDescription{p, d}); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.cowLegacyDeletingLeaf(leaf.Describe()); !ok || got != parent.ID() {
		t.Fatal("legacy leaf not classified", got, ok)
	}
	got, _, err := parent.Get(ctx, actor, leafOnly)
	if err != nil || string(got) != "leaf value" {
		t.Fatal("legacy parent did not inherit leaf delta", string(got), err)
	}
	// The old generic detach would yield after 32 of the parent's 70 records.
	// This leaf has only one physical delta and can finish in one step.
	done, err := s.cowDetachStep(ctx, leaf.ID())
	if err != nil || !done {
		t.Fatal("legacy leaf did not detach from its own delta", done, err)
	}
	if len(parent.Describe().ClonePeers) != 0 || len(leaf.Describe().ClonePeers) != 0 {
		t.Fatal("legacy edge remains")
	}
	got, _, err = parent.Get(ctx, actor, leafOnly)
	if err != nil || string(got) != "leaf value" {
		t.Fatal("inherited value lost after detach", string(got), err)
	}
	for i := byte(1); i <= 70; i++ {
		got, _, err := parent.Get(ctx, actor, volume.ObjectID{i})
		if err != nil || len(got) != 1 || got[0] != i {
			t.Fatal("parent data changed", i, got, err)
		}
	}
}
