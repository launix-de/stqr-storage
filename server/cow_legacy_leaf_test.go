// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestLegacyDeletingLeafScansOnlyItsDelta(t *testing.T) {
	s := storageTestServer(t)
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

	got, _, err := parent.Get(ctx, actor, leafOnly)
	if err != nil || string(got) != "leaf value" {
		t.Fatal("legacy parent did not inherit leaf delta", string(got), err)
	}
	if _, err = s.unlinkClone(leaf.Describe()); err == nil {
		t.Fatal("ambiguous legacy edge discarded without preservation")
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
