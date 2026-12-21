// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestLiveHandoffDelayedCommit(t *testing.T) {
	source, target, _, _, b, p := rangeImportFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := source.node.scopes
	id := p.id()
	if err := r.fence(id); err != nil {
		t.Fatal(err)
	}
	digest, proof, err := r.sendSnapshot(ctx, p, true)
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

func TestLiveHandoffSplitsOwnershipInsideOneRange(t *testing.T) {
	source, target, _, probe, b, plan := rangeImportFixture(t)
	second := addReplicaDataVolume(t, source.node, "second-source", "hdd", 8<<20)
	if len(source.node.scopes.sourceVolumes(plan)) != 2 {
		t.Fatal("expected two OLD volumes")
	}
	h, err := second.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{10}}, []byte("old"), volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	admin := source.node.cfg.Auth.BootstrapAdmin
	wire, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	actor := userPrincipal(t, source.node)
	put := func(bucket *Bucket, k byte, value string) {
		t.Helper()
		_, err := bucket.Put(ctx, actor, volume.ObjectID{k}, []byte(value), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
		if err != nil {
			t.Fatal("put", k, err)
		}
	}
	for i := 9; i <= 132; i++ {
		put(b, byte(i), "old")
	}
	appendOptions := client.AppendOptions{Accepted: true, RequestID: client.NewRequestID()}
	appendOnce := func() {
		t.Helper()
		if _, err := wire.Append(ctx, client.ObjectID{10}, []byte("+"), appendOptions); err != nil {
			t.Fatal(err)
		}
	}
	appendOnce()
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	early, late := volume.ObjectID{1}, volume.ObjectID{130}
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe.mu.Lock()
	r := source.node.scopes
	journalHeld := make(chan struct{})
	probe.gate = func() bool {
		select {
		case <-journalHeld:
		default:
			r.journal.mu.Lock()
			close(journalHeld)
		}
		return target.node.keyOwner(b.ID(), volume.ObjectID{132}) != nil
	}
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- source.node.scopes.move(ctx, plan) }()
	select {
	case <-journalHeld:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	func() {
		defer r.journal.mu.Unlock()
		for {
			if r.mu.TryLock() {
				pending := r.txns[plan.id()].pending
				r.mu.Unlock()
				if pending != nil {
					break
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("journal stalled admission")
			case <-time.After(time.Millisecond):
			}
		}
		put(b, 132, "during journal")
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("no independent ownership (policy %+v): %v", b.storageDescription().Policy.Limits, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	check := func(s *Server, key volume.ObjectID) {
		t.Helper()
		var redir *objectRedirect
		if err := s.checkObjectOwner(b.ID(), key); !errors.As(err, &redir) || !redir.temporary {
			t.Fatal("missing temporary redirect", key, err)
		}
	}
	check(source.node, early)
	check(source.node, volume.ObjectID{132})
	check(target.node, late)
	for _, r := range []*rangeManager{source.node.scopes, target.node.scopes} {
		j := r.journal
		cold := &controlJournal{store: j.store, node: j.node, cluster: j.cluster}
		restored := &rangeManager{node: r.node, txns: map[[32]byte]*rangeTxn{}}
		if err := cold.replay(restored.replay); err != nil {
			t.Fatal("replay", err)
		}
		progress := restored.txns[plan.id()].cut
		if !progress.owns(early) || !progress.owns(volume.ObjectID{132}) || progress.owns(late) {
			t.Fatal("replay lost split ownership")
		}
		if err := r.abort(plan); err == nil {
			t.Fatal("allowed rollback after release")
		}
	}
	for _, op := range []struct {
		id    volume.ObjectID
		value string
	}{{early, "written at NEW"}, {late, "written at OLD"}} {
		request, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := wire.Put(request, client.ObjectID(op.id), []byte(op.value), client.PutOptions{Accepted: true})
		if err != nil {
			cancel()
			t.Fatal("wire PUT", op.id, err)
		}
		got, _, err := wire.Get(request, client.ObjectID(op.id))
		cancel()
		if err != nil || string(got) != op.value {
			t.Fatal("wire GET", op.id, err)
		}
	}
	appendOnce()
	lateAppend := client.AppendOptions{Accepted: true, RequestID: client.NewRequestID()}
	appendLate := func() {
		t.Helper()
		if _, err := wire.Append(ctx, client.ObjectID(late), []byte("+"), lateAppend); err != nil {
			t.Fatal(err)
		}
	}
	appendLate()
	if err := wire.Delete(ctx, client.ObjectID{2}, client.DeleteOptions{Accepted: true}); err != nil {
		t.Fatal("delete NEW", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	appendLate()
	for k, want := range map[volume.ObjectID]string{early: "written at NEW", late: "written at OLD+", {132}: "during journal", {10}: "old+"} {
		got, _, err := incoming.Get(ctx, actor, k)
		if err != nil || string(got) != want {
			t.Fatal("lost update", k, len(got), err)
		}
	}
	if _, _, err := incoming.Get(ctx, actor, volume.ObjectID{2}); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("delete resurrected", err)
	}
}

func TestLiveHandoffLocalPinBeforeCommit(t *testing.T) {
	s, old, b, pin := localRangeAccountingFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r := s.scopes
	if err := r.move(ctx, pin); err != nil {
		t.Fatal(err)
	}
	dst := addReplicaDataVolume(t, s, "new-local", "hdd", 8<<20)
	k := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0x90}}
	before, _ := s.routingPatch(b.ID(), k.Object)
	p, err := planRangeMove(before, before.Entries[0], r.node, dst.Identity().VolumeID, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.reserve(p); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.transferSnapshot(ctx, p, true, true); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	tx := r.txns[p.id()]
	released, fenced := tx.released(), tx.fenced || tx.fencing
	r.mu.Unlock()
	if !released || fenced {
		t.Fatal("complete key release must replace the range fence", released, fenced)
	}
	if s.keyOwner(b.ID(), k.Object) == nil {
		t.Fatal("local release missing")
	}
	actor := userPrincipal(t, s)
	if _, err = b.Put(ctx, actor, k.Object, []byte("new"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	for store, want := range map[*volume.Volume]string{old: "canonical", dst: "new"} {
		h, err := store.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := h.Get(k)
		h.Close()
		if err != nil || string(got) != want {
			t.Fatal("wrong volume", string(got), want, err)
		}
	}
	if err = r.move(ctx, p); err != nil {
		t.Fatal("resume", err)
	}
	if got, _, err := b.Get(ctx, actor, k.Object); err != nil || string(got) != "new" {
		t.Fatal("lost local write", err)
	}
}

func TestAheadLastKeyDoesNotCloseSource(t *testing.T) {
	var tx rangeTxn
	end := tx.plan.lastKey()
	tx.cut = &keyCut{Through: volume.ObjectID{1}, Ahead: []volume.ObjectID{end}}
	if !tx.cut.owns(end) || tx.sourceClosed() {
		t.Fatal("out-of-order release skipped earlier keys")
	}
	tx.cut = &keyCut{Through: end}
	if !tx.sourceClosed() {
		t.Fatal("final cursor did not close the source")
	}
}

func TestLiveHandoffFinalReleaseSurvivesDecisionAndReplay(t *testing.T) {
	source, target, _, _, b, p := rangeImportFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, id := source.node.scopes, p.id()
	digest, proof, err := r.transferSnapshot(ctx, p, true, true)
	if err != nil {
		t.Fatal(err)
	}
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	key := volume.ObjectID{1}
	actor := userPrincipal(t, source.node)
	check := func(temporary bool) {
		t.Helper()
		var redirect *objectRedirect
		if err := source.node.checkObjectOwner(b.ID(), key); !errors.As(err, &redirect) || redirect.temporary != temporary || redirect.patch.Entries[0].Locations[0].Node != p.Target {
			t.Fatal("OLD still authoritative or wrong redirect", err, redirect)
		}
		if _, err := incoming.Put(ctx, actor, key, []byte("at NEW"), parallelOpts()); err != nil {
			t.Fatal(err)
		}
	}
	check(true)
	src, err := r.ready(id, digest, true)
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	tx := r.txns[id]
	decision := rangeCommit{ID: id, Digest: digest, Source: src, Target: proof, LogicalUsed: tx.logicalUsed, QuotaUsed: tx.quotaUsed}
	r.mu.Unlock()
	if _, err = r.commit(decision); err != nil {
		t.Fatal(err)
	}
	check(false)
	j := r.journal
	cold := &controlJournal{store: j.store, node: j.node, cluster: j.cluster}
	restored := &rangeManager{node: r.node, txns: map[[32]byte]*rangeTxn{}}
	if err = cold.replay(restored.replay); err != nil {
		t.Fatal(err)
	}
	replayed := restored.txns[id]
	if replayed.fenced || !replayed.released() || replayed.decision == nil {
		t.Fatal("lost release or reintroduced a fence")
	}
	if _, err = target.node.scopes.commit(decision); err != nil {
		t.Fatal(err)
	}
	if got, _, err := incoming.Get(ctx, actor, key); err != nil || string(got) != "at NEW" {
		t.Fatal("commit discarded NEW's write", string(got), err)
	}
}

func TestLiveHandoffCOW(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, source.node, "clone-source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "clone-target", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "parent")
	child, _ := createProtocolBucket(t, source.node, "child")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	actor, key := userPrincipal(t, source.node), volume.ObjectID{1}
	deleted := volume.ObjectID{2}
	for _, id := range []volume.ObjectID{key, deleted} {
		if _, err := b.Put(ctx, actor, id, []byte("original"), parallelOpts()); err != nil {
			t.Fatal(err)
		}
	}
	if err := referenceAdminClone(t, source.node, b, child); err != nil {
		t.Fatal(err)
	}
	late := volume.ObjectID{3}
	if _, err := b.Put(ctx, actor, late, []byte("late"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	before, ok := source.node.routingPatch(b.ID(), key)
	if !ok {
		t.Fatal("missing parent placement")
	}
	p, err := planRangeMove(before, before.Entries[0], target.node.control.ledger.node, dst.Identity().VolumeID, uint8(volume.HDD), 2<<20)
	if err != nil {
		t.Fatal(err)
	}
	r := source.node.scopes
	if err = r.reserve(p); err != nil {
		t.Fatal(err)
	}
	if _, err = r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.transferSnapshot(ctx, p, true, true); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	tx := r.txns[p.id()]
	online := tx.released() && !tx.fenced
	r.mu.Unlock()
	if !online {
		t.Fatal("COW range fenced")
	}
	var e client.Encoder
	e.ID(client.ID(b.ID()))
	e.B = append(e.B, key[:]...)
	e.Bool(true)
	e.Bool(false)
	body, peer, err := target.node.cowObjectCall(ctx, source.node.control.ledger.node, peerCowCapture, e.B)
	if err != nil || peer != p.Target || len(body) == 0 || body[0] != 1 {
		t.Fatal("stale COW capture", peer, body, err)
	}
	check := func() {
		t.Helper()
		if _, _, err := child.Get(ctx, actor, late); !errors.Is(err, volume.ErrNotFound) {
			t.Fatal("moved post-clone key leaked", err)
		}
		for _, id := range []volume.ObjectID{key, deleted} {
			if got, _, err := child.Get(ctx, actor, id); err != nil || string(got) != "original" {
				t.Fatal("clone", id, string(got), err)
			}
		}
	}
	check()
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = incoming.Put(ctx, actor, key, []byte("updated"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if err = incoming.Delete(ctx, actor, deleted, parallelOpts()); err != nil {
		t.Fatal(err)
	}
	check()
	if err = r.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	check()
	if _, _, err := incoming.Get(ctx, actor, deleted); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("parent delete lost", err)
	}
}
