// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

func TestLiveHandoffDelayedCommit(t *testing.T) {
	source, target, _, _, b, p := rangeImportFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := source.node.scopes
	id := p.id()
	digest, proof, err := r.transferSnapshot(ctx, p, true, true)
	if err != nil {
		t.Fatal(err)
	}
	check := func() error {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := target.node.scopes.tryIncoming(b.ID(), volume.ObjectID{1})
		var wait *rangeSnapshotWait
		if !errors.As(err, &wait) {
			t.Fatalf("expected pending handoff, got %v", err)
		}
		return wait.wait(ctx)
	}
	var redirect *objectRedirect
	if err = check(); !errors.As(err, &redirect) || !redirect.temporary {
		t.Fatal("expected temporary return to OLD", err)
	}
	src, err := r.ready(id, digest, true)
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	txn := r.txns[id]
	c := rangeCommit{ID: id, Digest: digest, Source: src, Target: proof, LogicalUsed: txn.logicalUsed, QuotaUsed: txn.quotaUsed}
	r.mu.Unlock()
	if _, err = r.commit(c); err != nil {
		t.Fatal(err)
	}
	if err = check(); err != nil {
		t.Fatal(err)
	}
	if err = target.node.checkObjectOwner(b.ID(), volume.ObjectID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err = target.node.scopes.commit(c); err != nil {
		t.Fatal("late delivery", err)
	}
}
