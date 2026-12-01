// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

func TestAdminDraftBorrowedAccountingKeepsLiveOwnershipProof(t *testing.T) {
	node := startDaemonTestNode(t, t.TempDir()+"/node.yaml", nil)
	s := node.node
	v := addReplicaDataVolume(t, s, "draft-accounting", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "draft-accounting")
	if _, err := b.Put(context.Background(), userPrincipal(t, s), volume.ObjectID{17}, []byte("owned"), volume.Options{RequestID: volume.ID{19}}); err != nil {
		t.Fatal(err)
	}
	stamp := s.quotaOwnership(v)
	before, err := v.TryUsageSnapshot(stamp)
	if err != nil {
		t.Fatal("live accounting was not warm", err)
	}
	s.opMu.Lock()
	preview, err := s.newAdminPreview()
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	draft := &adminDraft{server: preview}
	defer draft.close()
	private, err := preview.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = private.observedPhysicalUsage(); err != nil {
		t.Fatal("draft cannot observe warm authoritative accounting", err)
	}
	if _, err = private.physicalUsage(); err != nil {
		t.Fatal("draft accounting", err)
	}
	after, err := v.TryUsageSnapshot(stamp)
	if err != nil {
		t.Fatal("draft replaced the borrowed volume's live ownership proof", err)
	}
	if storagePhysical(before.Owned, b.ID()) != storagePhysical(after.Owned, b.ID()) {
		t.Fatal("draft changed live owned accounting")
	}
	if _, err = v.TryUsageSnapshot(preview.quotaOwnership(v)); err != nil {
		t.Fatal("draft cannot observe the borrowed authoritative cut", err)
	}
	changed := stamp
	changed.general = !stamp.general
	if err = v.SetOwnershipFilter(changed, changed.includesRecord); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := v.SetOwnershipFilter(stamp, stamp.includesRecord); err != nil {
			t.Error(err)
		}
	})
	if _, err = private.physicalUsage(); statusOf(err) != 503 {
		t.Fatal("draft accepted a changed live accounting cut", err)
	}
	if _, err = v.TryUsageSnapshot(changed); err != nil {
		t.Fatal("draft restored its obsolete ownership predicate", err)
	}
}

func TestAdminDraftCloseJoinsRegisteredUsageWorkers(t *testing.T) {
	s := testServer(t)
	s.opMu.Lock()
	preview, err := s.newAdminPreview()
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	draft := &adminDraft{server: preview}
	canceled, release, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(release)
	preview.workers.Add(1)
	go func() {
		defer preview.workers.Done()
		<-preview.ctx.Done()
		close(canceled)
		<-release
		close(joined)
	}()
	done := make(chan error, 1)
	go func() { done <- draft.close() }()
	<-canceled
	select {
	case err := <-done:
		t.Fatal("draft released its metadata before its usage worker exited", err)
	case <-time.After(25 * time.Millisecond):
	}
	t.Cleanup(func() {
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Error("draft usage worker did not join")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("draft close did not finish after its worker")
		}
	})
}
