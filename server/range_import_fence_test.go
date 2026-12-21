// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A real two-node transport/control setup, with only the target data device
// wrapped so a requested persistence barrier can be held or failed precisely.
func rangeImportFixture(t *testing.T, counts ...byte) (*daemonTestNode, *daemonTestNode, *volume.Volume, *cleanupProbeIO, *Bucket, rangePlan) {
	t.Helper()
	source, target := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, source.node, "bulk-source", "hdd", 16<<20)
	old := addReplicaDataVolume(t, target.node, "bulk-target", "hdd", 16<<20)
	identity := old.Identity()
	memory, err := volume.NewMemory(16 << 20)
	if err != nil {
		t.Fatal(err)
	}
	probe := &cleanupProbeIO{VolumeIO: memory}
	dst, err := volume.Format(probe, volume.FormatOptions{ClusterID: identity.ClusterID, NodeID: identity.NodeID, VolumeID: identity.VolumeID, Class: identity.Class})
	if err != nil {
		t.Fatal(err)
	}
	// Wait for the old instance's control writes before closing its device.
	// Keep opMu when quiescent so a new batch cannot retain that instance.
	quiesceDeadline := time.Now().Add(10 * time.Second)
	for {
		target.node.opMu.Lock()
		if target.node.authority.batch == nil && !target.node.authority.dirty.Load() {
			break
		}
		target.node.opMu.Unlock()
		if time.Now().After(quiesceDeadline) {
			t.Fatal("old volume authority did not quiesce")
		}
		time.Sleep(time.Millisecond)
	}
	target.node.mu.Lock()
	managed := *target.node.volumes[identity.VolumeID.String()]
	managed.store = dst
	target.node.volumes[identity.VolumeID.String()] = &managed
	target.node.mu.Unlock()
	delete(target.node.authority.records, identity.VolumeID)
	delete(target.node.authority.staged, identity.VolumeID)
	target.node.dirtyVolumeAuthority()
	if err = old.Close(); err == nil {
		err = target.node.refreshQuotaProtectionLocked()
	}
	target.node.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	// Replacing the complete device is an inventory publication, even when the
	// test preserves its volume ID. Retire cached authority targets that still
	// refer to the closed instance before exercising control operations.
	deadline := time.Now().Add(10 * time.Second)
	for target.node.authority.dirty.Load() {
		if time.Now().After(deadline) {
			t.Fatal("replacement authority did not become ready")
		}
		time.Sleep(time.Millisecond)
	}
	group := volume.ID(client.NewRequestID())
	set := func(rev uint64, n *Server) {
		storage := storagePolicy(DefaultBucketPolicy())
		centralPGRequest(t, source.node, group, rev, PlacementMask{Nodes: []PlacementNode{{NodeID: n.scopes.node.String(), Mode: VolumesAll}}, Storage: &storage})
	}
	awaitReplicaDestinations(t, source.node, 2)
	set(0, source.node)
	id := client.NewRequestID()
	var e client.Encoder
	e.U16(1)
	e.ID(id)
	e.Text("bulk-fence")
	e.ID(client.ID(group))
	e.U8(0)
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(540)
	if _, status, msg := adminBucketMessage(t, source.node, client.BucketCreateInGroup, e.B); status != 201 {
		t.Fatal(status, msg)
	}
	b, err := source.node.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	actor := userPrincipal(t, source.node)
	count := byte(8)
	if len(counts) > 0 {
		count = counts[0]
	}
	for i := byte(1); i <= count; i++ {
		key := volume.ObjectID{i}
		if _, err = b.Put(context.Background(), actor, key, bytes.Repeat([]byte{i}, 32<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	set(1, target.node)
	coord := source.node
	if target.node.scopes.node.String() < coord.scopes.node.String() {
		coord = target.node
	}
	catalog, _, _, err := coord.scopes.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	coord.scopes.replacePGCatalog(catalog)
	if err = coord.scopes.advanceGroup(catalog, group.String()); err != nil {
		t.Fatal(err)
	}
	before, ok := source.node.routingPatch(b.ID(), volume.ObjectID{1})
	if !ok {
		t.Fatal("missing CUR")
	}
	goal, ok := source.node.currentSystem.Load().next.lookup(id, client.ObjectID{1})
	if !ok {
		t.Fatal("missing NEXT")
	}
	plan, ok := source.node.scopes.diffPlacementTarget(placementTarget{description: b.Describe(), shape: placementShape{bucket: id, copies: 1}, locations: goal.Locations}, before)
	if !ok || plan.Volume != identity.VolumeID {
		t.Fatal("missing published transfer")
	}
	r := source.node.scopes
	if err = r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	if _, err = r.call(context.Background(), plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
		t.Fatal(err)
	}
	return source, target, dst, probe, b, plan
}

// Reopen only canonical device bytes, without the process-private accepted
// spill. This is the receiver state available after an unrequested tail is lost.
func rangeImportCrashImage(t *testing.T, probe *cleanupProbeIO) *volume.Volume {
	t.Helper()
	size, err := probe.Size()
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, int(size))
	if n, e := probe.ReadAt(data, 0); n != len(data) || (e != nil && e != io.EOF) {
		t.Fatal("device image", n, e)
	}
	memory, err := volume.NewMemory(size)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = memory.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	reopened, err := volume.Open(memory, volume.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	return reopened
}

// Stop exactly before the first page checkpoint for crash injection.
func (r *rangeManager) stageTestPage(ctx context.Context, p rangePlan) error {
	v := r.sourceVolumes(p)[0]
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	rows, err := p.scanObjects(h, nil, 32)
	h.Close()
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err = r.sendRecord(ctx, p, v, row.Key, row.Info); err != nil {
			return err
		}
	}
	return nil
}

func (r *rangeManager) releaseTestPage(ctx context.Context, p rangePlan) error {
	r.mu.Lock()
	tx := r.txns[p.id()]
	r.mu.Unlock()
	return r.transferPage(ctx, p, tx, r.sourceVolumes(p)[0], nil, &keyCut{Through: p.lastKey()})
}

func TestRangeImportBulkNoSyncAndFinalReadyOutsideAdmission(t *testing.T) {
	source, target, dst, probe, b, plan := rangeImportFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	before := dst.IOStats()
	journalBefore := target.node.scopes.journal.store.IOStats()
	if err := source.node.scopes.stageTestPage(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if diff := dst.IOStats().SyncOps - before.SyncOps; diff != 0 {
		t.Fatalf("bulk issued %d data Sync barriers", diff)
	}
	if diff := target.node.scopes.journal.store.IOStats().SyncOps - journalBefore.SyncOps; diff != 0 {
		t.Fatalf("bulk wrote per-object durable memos: %d barriers", diff)
	}
	cold := rangeImportCrashImage(t, probe)
	coldHandle, err := cold.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	_, coldErr := coldHandle.RecordInfo(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}})
	coldHandle.Close()
	if !errors.Is(coldErr, volume.ErrNotFound) {
		t.Fatal("unfenced bulk unexpectedly present in canonical crash image", coldErr)
	}
	generation := dst.Stats().Generation
	if dst.IsDurableThrough(generation) {
		t.Fatal("negative control: bulk already durable")
	}
	h, err := dst.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}})
	h.Close()
	if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 32<<10)) {
		t.Fatal("accepted import unavailable", err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe.mu.Lock()
	probe.entered = entered
	probe.release = release
	probe.mu.Unlock()
	done := make(chan error, 1)
	go func() { err := source.node.scopes.releaseTestPage(ctx, plan); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("READY never requested durability")
	}
	// A slow device fence must not own node-wide admission or the volume RW lock.
	admitted := make(chan struct{})
	go func() { target.node.opMu.Lock(); target.node.opMu.Unlock(); close(admitted) }()
	select {
	case <-admitted:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("physical Sync held opMu")
	}
	readable := make(chan error, 1)
	go func() {
		h, e := dst.Open(false)
		if e == nil {
			_, _, e = h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}})
			h.Close()
		}
		readable <- e
	}()
	select {
	case e := <-readable:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("physical Sync held volume write lock")
	}
	target.node.scopes.mu.Lock()
	ready := target.node.scopes.txns[plan.id()].targetReady.RecordSequence
	target.node.scopes.mu.Unlock()
	if ready != 0 {
		t.Fatal("READY published before data persistence")
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if !dst.IsDurableThrough(generation) {
		t.Fatal("READY failed to cover imported generation")
	}
	durable := rangeImportCrashImage(t, probe)
	durableHandle, err := durable.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	durableData, _, durableErr := durableHandle.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}})
	durableHandle.Close()
	if durableErr != nil || !bytes.Equal(durableData, got) {
		t.Fatal("READY did not survive receiver crash", durableErr)
	}
	if diff := dst.IOStats().SyncOps - before.SyncOps; diff != 4 {
		t.Fatalf("expected one four-barrier data checkpoint, got %d", diff)
	}
}

func TestRangeImportFailedFenceCannotPublishReady(t *testing.T) {
	source, target, dst, probe, _, plan := rangeImportFixture(t)
	ctx := context.Background()
	if err := source.node.scopes.stageTestPage(ctx, plan); err != nil {
		t.Fatal(err)
	}

	probe.mu.Lock()
	probe.fail = errors.New("injected final data fence failure")
	probe.mu.Unlock()
	if err := source.node.scopes.releaseTestPage(ctx, plan); err == nil {
		t.Fatal("failed data fence acknowledged READY")
	}
	target.node.scopes.mu.Lock()
	ready := target.node.scopes.txns[plan.id()].targetReady.RecordSequence
	target.node.scopes.mu.Unlock()
	if ready != 0 {
		t.Fatal("failed data fence persisted READY")
	}
	if dst.IsDurableThrough(dst.Stats().Generation) {
		t.Fatal("failed checkpoint recorded durable generation")
	}
	source.node.scopes.mu.Lock()
	txn := source.node.scopes.txns[plan.id()]
	committed := txn.decision != nil
	fenced := txn.sourceClosed()
	source.node.scopes.mu.Unlock()
	if committed || fenced {
		t.Fatal("failed target fence changed source authority")
	}
}

var rangeMemoBucket = func() volume.ID {
	sum := sha256.Sum256([]byte("STQR private range transfer memos v1"))
	var id volume.ID
	copy(id[:], sum[:16])
	return id
}()

func rangeMemoKey(plan [32]byte, object volume.ObjectID) volume.Key {
	e := client.Encoder{}
	e.B = append(e.B, []byte("STQR transfer memo v1\x00")...)
	e.B = append(e.B, plan[:]...)
	e.B = append(e.B, object[:]...)
	return volume.Key{Bucket: rangeMemoBucket, Object: volume.ObjectID(sha256.Sum256(e.B))}
}

func TestRangeImportProbeRejectsStaleDurableMemo(t *testing.T) {
	source, target, dst, _, b, plan := rangeImportFixture(t)
	ctx := context.Background()
	if err := source.node.scopes.stageTestPage(ctx, plan); err != nil {
		t.Fatal(err)
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}}
	h, err := dst.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.RecordInfo(key)
	if err != nil {
		h.Close()
		t.Fatal(err)
	}
	want, _, err := h.Get(key)
	if err != nil {
		h.Close()
		t.Fatal(err)
	}
	// A durable journal can outlive newer accepted shadow content, or vice versa.
	// Same-sized content and a matching old memo must never imply HAVE.
	_, err = h.Put(key, bytes.Repeat([]byte{99}, int(info.Length)), volume.Options{Accepted: true, ImportShadow: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	id := plan.id()
	memo := client.Encoder{B: append([]byte(nil), id[:]...)}
	encodeRangeInfo(&memo, key, info)
	chunk := client.Encoder{}
	chunk.U64(0)
	chunk.Blob(want)
	sum := sha256.Sum256(append(memo.B[32:], chunk.B...))
	memo.U8(0)
	memo.B = append(memo.B, sum[:]...)
	journal, err := target.node.scopes.journal.store.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = journal.Put(rangeMemoKey(id, key.Object), memo.B, volume.Options{})
	journal.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err = source.node.scopes.stageTestPage(ctx, plan); err != nil {
		t.Fatal(err)
	}
	h, err = dst.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	got, _, err := h.Get(key)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("stale memo accepted different target bytes with identical shape", err)
	}
}

func TestLiveHandoffKeepsSourceWritableDuringTargetCheckpoint(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		name := "lost-ready"
		if interrupt {
			name = "lost-delete"
		}
		t.Run(name, func(t *testing.T) { checkLiveCheckpoint(t, interrupt) })
	}
}
func checkLiveCheckpoint(t *testing.T, interrupt bool) {
	source, target, store, probe, b, plan := rangeImportFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe.mu.Lock()
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	attempt, stop := context.WithCancel(ctx)
	defer stop()
	moved := make(chan error, 1)
	go func() {
		r := source.node.scopes
		r.mu.Lock()
		tx := r.txns[plan.id()]
		cut := &keyCut{Through: volume.ObjectID{1}}
		tx.copying = cut
		r.mu.Unlock()
		v := r.sourceVolumes(plan)[0]
		err := r.transferPage(attempt, plan, tx, v, []volume.ObjectRecord{{Key: volume.Key{Bucket: b.ID(), Object: cut.Through}}}, cut)
		moved <- err
	}()
	select {
	case <-entered:
	case err := <-moved:
		t.Fatal("move ended before target checkpoint", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	id := volume.ObjectID{1}
	p := userPrincipal(t, source.node)
	data, _, err := b.Get(ctx, p, id)
	if err != nil || !bytes.Equal(data, bytes.Repeat([]byte{1}, 32<<10)) {
		t.Fatal("source read during cutover", err)
	}
	// OLD must keep reads available and delete an unvisited key directly.
	// Both mutations wait for the corresponding redirects before retrying on NEW.
	opts := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	put := make(chan error, 1)
	replacement := bytes.Repeat([]byte{9}, len(data))
	go func() { _, e := b.Put(ctx, p, id, replacement, opts); put <- e }()
	other := volume.ObjectID{2}
	del := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	deleted := make(chan error, 1)
	go func() { deleted <- b.Delete(ctx, p, other, del) }()
	r := source.node.scopes
	for {
		r.mu.Lock()
		queued := len(r.txns[plan.id()].priority)
		r.mu.Unlock()
		if queued == 2 {
			break
		}
		select {
		case e := <-put:
			t.Fatal("premature PUT", e)
		case e := <-deleted:
			t.Fatal("premature DELETE", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if _, _, err = b.Get(ctx, p, other); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("deleted key visible at OLD", err)
	}
	hOld, e := source.node.scopes.sourceVolumes(plan)[0].Open(false)
	if e != nil {
		t.Fatal(e)
	}
	_, e = hOld.RecordInfo(volume.Key{Bucket: b.ID(), Object: other})
	hOld.Close()
	if !errors.Is(e, volume.ErrNotFound) {
		t.Fatal("OLD retained a deletion record", e)
	}
	if interrupt {
		stop()
	}
	close(release)
	err = <-moved
	if interrupt && err == nil {
		t.Fatal("cancelled handoff completed before delete delivery")
	}
	if !interrupt && err != nil {
		t.Fatal(err)
	}
	// Resume the same published plan even if the previous reply was lost.
	if err = source.node.scopes.move(ctx, plan); err != nil {
		t.Fatal("resume READY after foreground changes", err)
	}
	dst, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []chan error{put, deleted} {
		var redirect *objectRedirect
		if e := <-result; !errors.As(e, &redirect) || redirect.patch.Entries[0].Locations[0].Node != plan.Target {
			t.Fatal("missing redirect", e)
		}
	}
	if _, e := dst.Put(ctx, p, id, replacement, opts); e != nil {
		t.Fatal(e)
	}
	if e := dst.Delete(ctx, p, other, del); e != nil {
		t.Fatal(e)
	}
	if data, _, err = dst.Get(ctx, p, id); err != nil || !bytes.Equal(data, bytes.Repeat([]byte{9}, 32<<10)) {
		t.Fatal("late transfer overwrote PUT", err)
	}
	if _, _, err = dst.Get(ctx, p, other); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("late transfer resurrected DELETE", err)
	}
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err = h.RecordInfo(volume.Key{Bucket: b.ID(), Object: other}); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("destination retained deleted shadow", err)
	}
}

// Simulate recovery of a journal written before per-key release existed.
func (r *rangeManager) persistLegacyFence(id [32]byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.persist(rangeFenced, rangeEvent{ID: id})
	return err
}

func restrictPlacement(t *testing.T, s *Server, group volume.ID, rev uint64, owner *Server, v *volume.Volume) {
	t.Helper()
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, rev, PlacementMask{Nodes: []PlacementNode{{NodeID: owner.scopes.node.String(), Mode: VolumesWhitelist, Volumes: []string{v.Identity().VolumeID.String()}}}, Storage: &storage})
}
func publishGroup(t *testing.T, s *Server, group volume.ID) {
	t.Helper()
	c, _, _, err := s.scopes.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	s.scopes.replacePGCatalog(c)
	if err = s.scopes.advanceGroup(c, group.String()); err != nil {
		t.Fatal(err)
	}
}
func publishedMove(t *testing.T, s *Server, b *Bucket) rangePlan {
	t.Helper()
	before, ok := s.routingPatch(b.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("missing CUR")
	}
	goal, ok := s.currentSystem.Load().next.lookup(client.ID(b.ID()), client.ObjectID{})
	if !ok {
		t.Fatal("missing NEXT")
	}
	p, ok := s.scopes.diffPlacementTarget(placementTarget{description: b.Describe(), shape: placementShape{bucket: client.ID(b.ID()), copies: len(goal.Locations)}, locations: goal.Locations}, before)
	if !ok {
		t.Fatal("missing diff")
	}
	return p
}

func TestRangeImportLegacyFenceStillTransfersUnsealedData(t *testing.T) {
	source, target, _, _, b, p := rangeImportFixture(t)
	r := source.node.scopes
	if err := r.persistLegacyFence(p.id()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := r.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	for i := byte(1); i <= 8; i++ {
		got, _, err := incoming.Get(ctx, userPrincipal(t, source.node), volume.ObjectID{i})
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{i}, 32<<10)) {
			t.Fatal("unsealed legacy transfer lost data", i, len(got), err)
		}
	}
}
