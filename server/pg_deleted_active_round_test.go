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

func TestDeletedBucketCancelsUnfencedActivePGRound(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	addReplicaDataVolume(t, s, "source", "hdd", 8<<20)
	target := addReplicaDataVolume(t, s, "target", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, s, "deleted-active-pg")
	before, ok := s.routingPatch(bucket.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing placement")
	}
	p, err := planRangeMove(before, before.Entries[0], s.scopes.node, target.Identity().VolumeID, uint8(volume.HDD), 0)
	if err != nil {
		t.Fatal(err)
	}
	r := s.scopes
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = seedPGRound(r, p, true); err != nil {
		t.Fatal(err)
	}
	if err = seedReservedRange(r, p); err != nil {
		t.Fatal(err)
	}
	group, _, _, err := s.pgForPlan(p)
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	if state := r.pgStates[group]; state == nil || state.Active == nil || !state.Active.Started {
		r.mu.Unlock()
		t.Fatal("PG round was not started")
	}
	r.mu.Unlock()
	deletion := client.Encoder{}
	deletion.ID(client.ID(bucket.ID()))
	if _, status, _ := adminBucketMessage(t, s, client.BucketDelete, deletion.B); status != 202 {
		t.Fatalf("bucket deletion status %d", status)
	}
	closed, err := r.cancelDeletedBucketRound(ctx, p)
	if err != nil || !closed {
		t.Fatalf("cancel before deletion: closed=%v err=%v", closed, err)
	}
	for {
		if _, err = s.Bucket(bucket.ID()); errors.Is(err, ErrBucketNotFound) {
			break
		}
		// This fixture disables the automatic generation worker. Drive both phases.
		s.continueReclamation(s.currentSystem.Load().manifest.Sequence)
		if err = r.advanceDeletion(ctx, s.currentSystem.Load(), bucket.Describe()); err != nil && statusOf(err) != 503 {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("bucket was not purged", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	r.mu.Lock()
	state := r.pgStates[group]
	completed, found := r.pgRounds[p.id()]
	txn := r.txns[p.id()]
	r.mu.Unlock()
	if state == nil || state.Active != nil || !found || !completed.Cancelled || txn == nil || !txn.aborted {
		t.Fatal("deleted active PG remained live", state, completed, txn)
	}
}
