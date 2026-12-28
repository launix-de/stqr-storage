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
	c, err := r.preparePlacementDiff(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	check := func() error { return target.node.checkObjectOwner(b.ID(), volume.ObjectID{1}) }
	if err = check(); err != nil {
		t.Fatal("NEW rejected released key before range decision", err)
	}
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
	source, target, _, probe, b, plan := rangeImportFixture(t, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	actor := userPrincipal(t, source.node)
	admin := source.node.cfg.Auth.BootstrapAdmin
	wire, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	early, late := volume.ObjectID{1}, volume.ObjectID{69}
	r := source.node.scopes
	r.mu.Lock()
	tx := r.txns[plan.id()]
	r.mu.Unlock()
	request := client.AppendOptions{Accepted: true, RequestID: client.NewRequestID()}
	appendDone := make(chan error, 1)
	go func() { _, err := wire.Append(ctx, client.ObjectID{132}, []byte("once"), request); appendDone <- err }()
	for {
		r.mu.Lock()
		_, ok := tx.priority[volume.ObjectID{132}]
		r.mu.Unlock()
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("OLD failed to prioritize append")
		case err := <-appendDone:
			t.Fatal("append completed before transfer", err)
		case <-time.After(time.Millisecond):
		}
	}
	// Pause the next checkpoint after the first page releases the prioritized key.
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe.mu.Lock()
	probe.gate = func() bool { return target.node.keyOwner(b.ID(), volume.ObjectID{132}) != nil }
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- r.move(ctx, plan) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("missing second page", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-appendDone:
		if err != nil {
			t.Fatal(err)
		}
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
	check(target.node, volume.ObjectID{3}) // urgent release did not copy the full page
	check(source.node, volume.ObjectID{132})
	check(target.node, late)
	// CUR still points to OLD. Only NEW may report a failed allocation
	// for a released key, while later keys still belong to OLD.
	if target.node.scopes.requestSpace(b.ID(), late, 64<<10) || source.node.scopes.requestSpace(b.ID(), early, 64<<10) {
		t.Fatal("capacity pressure accepted on a non-owner")
	}
	if !target.node.scopes.requestSpace(b.ID(), early, 64<<10) {
		t.Fatal("released key lost capacity retry before promotion")
	}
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
	if _, err = wire.Put(ctx, client.ObjectID(early), []byte("written at NEW"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if got, _, err := wire.Get(ctx, client.ObjectID(late)); err != nil || len(got) != 32<<10 {
		t.Fatal("late OLD read", len(got), err)
	}
	if err := wire.Delete(ctx, client.ObjectID{2}, client.DeleteOptions{Accepted: true}); err != nil {
		t.Fatal("delete NEW", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err = wire.Append(ctx, client.ObjectID{132}, []byte("once"), request); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[volume.ObjectID]string{early: "written at NEW", {132}: "once"} {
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
	s := startDaemonTestNode(t, t.TempDir()+"/local.yaml", nil, false).node
	old := addReplicaDataVolume(t, s, "old-local", "hdd", 8<<20)
	dst := addReplicaDataVolume(t, s, "new-local", "hdd", 8<<20)
	group := volume.ID(client.NewRequestID())
	restrictPlacement(t, s, group, 0, s, old)
	b := centralBucket(t, s, group, "local", 1<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r := s.scopes
	k := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0x90}}
	_, err := b.Put(ctx, userPrincipal(t, s), k.Object, []byte("canonical"), parallelOpts())
	if err != nil {
		t.Fatal(err)
	}
	restrictPlacement(t, s, group, 1, s, dst)
	p := publishedMove(t, s, b)
	if err = r.reserve(p); err != nil {
		t.Fatal(err)
	}
	if _, err = r.preparePlacementDiff(ctx, p); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	tx := r.txns[p.id()]
	released, fenced := tx.released(), tx.fenced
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
	decision, err := r.preparePlacementDiff(ctx, p)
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
	t.Run("child-first", func(t *testing.T) { liveHandoffCOW(t, false, false) })
	t.Run("parent-first", func(t *testing.T) { liveHandoffCOW(t, true, false) })
}
func TestLiveHandoffCOWRestart(t *testing.T) {
	t.Run("child-first", func(t *testing.T) { liveHandoffCOW(t, false, true) })
	t.Run("parent-first", func(t *testing.T) { liveHandoffCOW(t, true, true) })
}
func liveHandoffCOW(t *testing.T, parentFirst, restart bool) {
	source, target := startAutomaticDaemonPair(t, false)
	old := addReplicaDataVolume(t, source.node, "clone-source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "clone-target", "hdd", 16<<20)
	group := volume.ID(client.NewRequestID())
	awaitReplicaDestinations(t, source.node, 2)
	restrictPlacement(t, source.node, group, 0, source.node, old)
	b := centralBucket(t, source.node, group, "parent", 1<<20)
	child := centralBucket(t, source.node, group, "child", 1<<20)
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
	admin := source.node.cfg.Auth.BootstrapAdmin
	wire, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(child.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	read := func() {
		t.Helper()
		if got, _, e := wire.Get(ctx, client.ObjectID(key)); e != nil || string(got) != "original" {
			t.Fatalf("inherited GET: %q %v", got, e)
		}
	}
	read()
	restrictPlacement(t, source.node, group, 1, target.node, dst)
	first, second := child, b
	if parentFirst {
		first, second = b, child
	}
	r := source.node.scopes
	plan := publishedMove(t, source.node, first)
	if restart {
		if err = r.reserve(plan); err != nil {
			t.Fatal(err)
		}
		if _, err = r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
			t.Fatal(err)
		}
		sibling, e := r.familyMember(ctx, plan, second.ID())
		if e != nil {
			t.Fatal(e)
		}
		for _, part := range []rangePlan{plan, sibling.plan} {
			if err = r.stageTestPage(ctx, part); err != nil {
				t.Fatal(err)
			}
		}
		read()
		target = restartDaemonTestNode(t, target)
		awaitReplicaDestinations(t, source.node, 2)
		awaitReplicaDestinations(t, target.node, 2)
		read()
	}
	if err = retryQuotaCall(func() error { return r.move(ctx, plan) }); err != nil {
		t.Fatal("first move", err)
	}
	read()
	child, err = target.node.Bucket(child.ID())
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	var tx *rangeTxn
	for _, m := range r.activeBucketLocked(second.ID()) {
		tx = m
	}
	online := tx != nil && tx.released() && !tx.fenced
	r.mu.Unlock()
	if !online {
		t.Fatal("missing shared family release")
	}
	p := tx.plan
	snap, err := target.node.cowCaptureLocal(ctx, b.ID(), key, true)
	if err != nil || snap == nil {
		t.Fatal("missing COW capture at NEW", err)
	}
	snap.close()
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
	results := make(chan error, 2)
	go func() { _, e := incoming.Put(ctx, actor, key, []byte("updated"), parallelOpts()); results <- e }()
	go func() { results <- incoming.Delete(ctx, actor, deleted, parallelOpts()) }()
	for range 2 {
		if e := <-results; e != nil {
			t.Fatal(e)
		}
	}
	read()
	check()
	if err = r.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	check()
	if _, _, err := incoming.Get(ctx, actor, deleted); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("parent delete lost", err)
	}
}

func TestLiveHandoffSplitCOWCredits(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, source.node, "source", "hdd", 16<<20)
	parent := createQuotaBucket(t, source.node, "split-parent", "logical", 0, 1<<20)
	child := createQuotaBucket(t, source.node, "split-child", "logical", 0, 1<<20)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	actor := userPrincipal(t, source.node)
	key := volume.ObjectID{1}
	for _, k := range []volume.ObjectID{key, {0xf0}} {
		if _, e := parent.Put(ctx, actor, k, []byte("original"), parallelOpts()); e != nil {
			t.Fatal(e)
		}
	}
	if err := referenceAdminClone(t, source.node, parent, child); err != nil {
		t.Fatal(err)
	}
	addReplicaDataVolume(t, target.node, "dest", "hdd", 16<<20)
	awaitReplicaDestinations(t, source.node, 2)
	awaitReplicaDestinations(t, target.node, 2)
	verifyTotal := func() {
		t.Helper()
		n, e := child.clusterUsageMode(ctx, actor, "logical", true)
		if e != nil || n != 16 {
			t.Fatalf("inherited logical total %d: %v", n, e)
		}
	}
	verifyTotal()
	p, ok := publishedPressure(t, source, target, parent, key, 1<<20)
	if !ok || p.Moving.PrefixBits == 0 || !p.contains(key) || p.contains(volume.ObjectID{0xf0}) {
		t.Fatal("expected split", ok, p.Moving.PrefixBits)
	}
	p, ok = source.node.publishedKeyStep(volume.Key{Bucket: child.ID(), Object: key})
	if !ok || p.Moving.PrefixBits == 0 {
		t.Fatal("child did not share the split")
	}
	var err error
	p.Physical, _, err = source.node.scopes.policyPlacementCost(p.Before, p.Moving, p.Target, p.Volume)
	if err != nil {
		t.Fatal(err)
	}
	r := source.node.scopes
	// Restart with an inherited object on the target but no family release yet.
	if err = r.reserve(p); err != nil {
		t.Fatal(err)
	}
	if _, err = r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
		t.Fatal(err)
	}
	m, err := r.familyMember(ctx, p, parent.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err = r.stageTestPage(ctx, m.plan); err != nil {
		t.Fatal(err)
	}
	target = restartDaemonTestNode(t, target)
	awaitReplicaDestinations(t, source.node, 2)
	awaitReplicaDestinations(t, target.node, 2)
	if err := retryQuotaCall(func() error { return r.move(ctx, p) }); err != nil {
		t.Fatal(err)
	}
	j := r.journal
	cold := &controlJournal{store: j.store, node: j.node, cluster: j.cluster}
	restored := &rangeManager{node: r.node, txns: map[[32]byte]*rangeTxn{}}
	if err := cold.replay(restored.replay); err != nil {
		t.Fatal(err)
	}
	tx := restored.txns[p.id()]
	if tx == nil || tx.decision == nil || tx.decision.LogicalUsed != 8 {
		t.Fatalf("expected 8 inherited bytes after replay: %+v", tx)
	}
	for _, m := range restored.txns {
		if m.plan.Before.Bucket == client.ID(parent.ID()) && m.released() {
			if err := r.move(ctx, m.plan); err != nil {
				t.Fatal(err)
			}
			verifyTotal()
			if err := r.move(ctx, p); err != nil {
				t.Fatal(err)
			}
			verifyTotal()
			return
		}
	}
	t.Fatal("missing common release")
}

func TestHandoffPriorityFIFO(t *testing.T) {
	r := &rangeManager{}
	a, b := &rangeTxn{}, &rangeTxn{}
	ms := []handoffMember{{rangeTxn: a}, {rangeTxn: b}}
	key := func(n int) volume.ObjectID { return volume.ObjectID{1, byte(n >> 8), byte(n)} }
	for i := 0; i < 300; i++ {
		tx := ms[(i+1)%2].rangeTxn
		r.prioritize(tx, key(i))
		r.prioritize(tx, key(i))
	}
	r.prioritize(a, key(0))
	cut := &keyCut{}
	for i := 0; i < 256; i += 4 {
		got := takePriority(ms, cut)
		if len(got) != 4 {
			t.Fatal(i, got)
		}
		for j, k := range got {
			if k != key(i+j) {
				t.Fatal("out of order", i, j, k)
			}
		}
	}
	if len(takePriority(ms, cut)) != 0 || len(cut.Ahead) != 256 {
		t.Fatal("exceeded wire limit")
	}
	cut = &keyCut{Through: key(255)}
	if got := takePriority(ms, cut); len(got) != 4 || got[0] != key(256) {
		t.Fatal("lost waiting key", got)
	}
}
