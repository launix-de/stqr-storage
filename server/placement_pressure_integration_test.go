// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacementPressureMovesOnlyAffectedGroup(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	hot := addReplicaDataVolume(t, s, "hot", "hdd", 16<<20)
	cold := addReplicaDataVolume(t, s, "cold", "hdd", 16<<20)
	group, foreign := volume.ID(client.NewRequestID()), volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, 0, PlacementMask{Storage: &storage, Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesWhitelist, Volumes: []string{hot.Identity().VolumeID.String(), cold.Identity().VolumeID.String()}}}})
	b := replicaTestBucket(t, s, group, "movable")
	row, ok := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
	if !ok {
		t.Fatal("missing initial owner")
	}
	if row.Locations[0].Volume == client.ID(cold.Identity().VolumeID) {
		hot, cold = cold, hot
	}
	centralPGRequest(t, s, foreign, 0, PlacementMask{Storage: &storage, Nodes: []PlacementNode{whitelistReplicaMask(s, hot)}})
	fixed := replicaTestBucket(t, s, foreign, "other-pg")
	payload := bytes.Repeat([]byte{0x51}, 1<<20)
	actor := userPrincipal(t, s)
	put := func(bucket *Bucket, key byte) {
		t.Helper()
		if _, err := bucket.Put(context.Background(), actor, volume.ObjectID{key}, payload, parallelOpts()); err != nil {
			t.Fatal(err)
		}
	}
	put(b, 1)
	put(b, 2)
	publishGroup(t, s, group)
	if _, ok := s.scopes.fixturePlacementStep(b.Describe()); ok {
		t.Fatal("healthy owner moved")
	}
	fixedBefore, _ := s.placement.Load().lookup(client.ID(fixed.ID()), client.ObjectID{})
	for i := byte(0); i < 8; i++ {
		put(fixed, i)
	}
	publishGroup(t, s, group)
	if _, ok := s.scopes.fixturePlacementStep(b.Describe()); ok {
		t.Fatal("transient imbalance moved data")
	}
	for i := byte(8); hot.Stats().AdmissionFreePhysical >= hot.Stats().CapacityPhysical/10; i++ {
		if i == 32 {
			t.Fatal("failed to fill volume")
		}
		put(fixed, i)
	}
	publishGroup(t, s, group)
	p := publishedMove(t, s, b)
	if p.Volume != cold.Identity().VolumeID || p.Physical > 3<<20 {
		t.Fatal("expected only the movable bucket", p)
	}
	if err := s.scopes.move(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	for _, object := range []byte{1, 2} {
		data, _, err := b.Get(context.Background(), userPrincipal(t, s), volume.ObjectID{object})
		if err != nil || !bytes.Equal(data, payload) {
			t.Fatal("moved payload", object, err)
		}
	}
	fixedAfter, _ := s.placement.Load().lookup(client.ID(fixed.ID()), client.ObjectID{})
	if !reflect.DeepEqual(fixedBefore, fixedAfter) {
		t.Fatal("other PG changed")
	}
}
