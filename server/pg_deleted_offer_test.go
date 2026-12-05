// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDeletedBucketRetiresUnacceptedPGOffer(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	addReplicaDataVolume(t, s, "source", "hdd", 8<<20)
	target := addReplicaDataVolume(t, s, "target", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, s, "deleted-offer")
	before, ok := s.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing placement")
	}
	p, err := planRangeMove(before, before.Entries[0], s.scopes.node, target.Identity().VolumeID, uint8(volume.HDD), volume.Raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	group, _, _, err := s.pgForPlan(p)
	if err != nil || group == (client.ID{}) {
		t.Fatal("missing placement group", group, err)
	}
	s.shortStopping.Store(true)
	defer s.shortStopping.Store(false)
	r := s.scopes
	r.mu.Lock()
	_, err = r.persist(rangePGOffered, rangeEvent{PGGroup: group, Plan: mustRangeWire(p)})
	r.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if retired, err := r.retireDeletedBucketOffer(p); retired || err != nil {
		t.Fatal("live bucket offer retired", retired, err)
	}
	if selected, ok := r.pendingPGPlan(group.String()); !ok || selected.id() != p.id() {
		t.Fatal("durable offer not selected")
	}
	description := bucket.Describe()
	description.Revision++
	description.State = BucketDeleting
	description.DeletionComplete = true
	s.publishBucket(description)
	if _, err := s.Bucket(bucket.ID()); !errors.Is(err, ErrBucketNotFound) {
		t.Fatal("bucket was not tombstoned", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.move(ctx, p); !errors.Is(err, ErrBucketNotFound) {
		t.Fatal("stale plan did not reproduce rebuild error", err)
	}
	if selected, ok := r.pendingPGPlan(group.String()); !ok || selected.id() != p.id() {
		t.Fatal("stale offer was not retained across the rebuild error")
	}
	retired, err := r.retireDeletedBucketOffer(p)
	if !retired || err != nil {
		t.Fatal("stale offer was not durably retired", retired, err)
	}
	if _, ok := r.pendingPGPlan(group.String()); ok {
		t.Fatal("stale offer still blocks later work")
	}
	if retired, err := r.retireDeletedBucketOffer(p); retired || err != nil {
		t.Fatal("retirement is not idempotent", retired, err)
	}
}
