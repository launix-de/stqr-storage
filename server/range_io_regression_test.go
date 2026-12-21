// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

func reviewWaitDest(t *testing.T, s *Server, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		d, _ := s.scopes.destinations(BucketDescription{Policy: DefaultBucketPolicy()})
		if len(d) >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("missing volume stats")
		}
		time.Sleep(25 * time.Millisecond)
	}
}
func TestPressureIsolatesBlockedObject(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "review-data", "hdd", 4<<20)
	b, _ := createProtocolBucket(t, source.node, "review-pressure")
	addTestVolume(t, target.node, "review-data", "hdd", 16<<20)
	reviewWaitDest(t, source.node, 2)
	ctx := context.Background()
	actor := userPrincipal(t, source.node)
	small, big := volume.ObjectID{1}, volume.ObjectID{0xf0}
	for _, x := range []struct {
		id volume.ObjectID
		n  int
	}{{small, 1024}, {big, 1 << 20}} {
		if _, e := b.Put(ctx, actor, x.id, bytes.Repeat([]byte{1}, x.n), volume.Options{RequestID: volume.ID(client.NewRequestID())}); e != nil {
			t.Fatal(e)
		}
	}
	plan, ok := publishedPressure(t, source, target, b, small, 1<<20)
	if !ok {
		t.Fatal("no pressure plan")
	}
	if plan.contains(big) {
		t.Fatalf("1-KiB blocked object pulls unrelated 1-MiB object into migration: prefix=%d reserved=%d", plan.Moving.PrefixBits, plan.Physical)
	}
}
func TestReplicaReductionPromotesExistingCopy(t *testing.T) { testReplicaReductionPlacement(t, true) }
func TestReplicaReductionCopiesWhenNoExistingLocationRemainsAllowed(t *testing.T) {
	testReplicaReductionPlacement(t, false)
}
func testReplicaReductionPlacement(t *testing.T, keepExisting bool) {
	source, target := startAutomaticDaemonPair(t, false)
	old := addReplicaDataVolume(t, source.node, "old", "hdd", 8<<20)
	admin := source.node
	peer := addReplicaDataVolume(t, target.node, "peer", "hdd", 8<<20)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "list", Storage: &storage, Nodes: []PlacementNode{whitelistReplicaMask(source.node, old), whitelistReplicaMask(target.node, peer)}})
	b := replicaTestBucket(t, source.node, group, "review-reduction")
	before, _ := source.node.routingPatch(b.ID(), volume.ObjectID{})
	if before.Entries[0].Locations[0].Node != source.node.scopes.node {
		source, target = target, source
		peer = old
		b, _ = source.node.Bucket(b.ID())
	}
	spare := addReplicaDataVolume(t, source.node, "spare", "hdd", 8<<20)
	if _, e := b.Put(context.Background(), userPrincipal(t, admin), volume.ObjectID{3}, bytes.Repeat([]byte{1}, 1<<20), volume.Options{RequestID: volume.ID(client.NewRequestID())}); e != nil {
		t.Fatal(e)
	}
	storage.Redundancy = BucketRedundancy{Mode: "single", Replicas: 1, ACK: "all"}
	nodes := []PlacementNode{whitelistReplicaMask(source.node, spare)}
	if keepExisting {
		nodes = append(nodes, whitelistReplicaMask(target.node, peer))
	}
	centralPGRequest(t, admin, group, 1, PlacementMask{NodeSelection: "list", Storage: &storage, Nodes: nodes})
	coord := source.node
	if target.node.scopes.node.String() < coord.scopes.node.String() {
		coord = target.node
	}
	publishGroup(t, coord, group)
	plan := awaitReplicaPlan(t, source.node, b.ID())
	if keepExisting && !plan.ReplicaPromote {
		t.Fatalf("existing valid replica could remain alone, but planner copies payload: relocate=%v add=%v reserved=%d", plan.ReplicaRelocate, plan.ReplicaAdd, plan.Physical)
	}
	if !keepExisting && (!plan.ReplicaRelocate || plan.Volume != spare.Identity().VolumeID) {
		t.Fatal("missing required replacement copy", plan)
	}

}
func TestCatchupWritesOnlyChangedPages(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "review-src", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "review-catchup")
	dst := addReplicaDataVolume(t, target.node, "review-dst", "hdd", 16<<20)
	reviewWaitDest(t, source.node, 2)
	ctx := context.Background()
	actor := userPrincipal(t, source.node)
	oid := volume.ObjectID{7}
	if _, err := b.Put(ctx, actor, oid, bytes.Repeat([]byte{1}, 1<<20), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	plan, ok := publishedPressure(t, source, target, b, oid, 1<<20)
	if !ok {
		t.Fatal("missing pressure move")
	}
	r := source.node.scopes
	if err := r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	if _, err := r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
		t.Fatal(err)
	}
	firstRead := testStorageReadBytes(src.IOStats())
	malformed := rangeMessage(peerRangeObject, plan.id())
	binary.LittleEndian.PutUint16(malformed.B[:2], 2)
	malformed.ID(client.NewRequestID())
	if _, e := target.node.scopes.receiveKeyHandoff(client.Message{Kind: client.Request, Opcode: peerRangeObject, Body: malformed.B}, plan.Source, nil); !errors.Is(e, client.ErrProtocol) {
		t.Fatal("truncated import accepted", e)
	}
	for _, read := range []bool{false, true} {
		var redirect *objectRedirect
		if e := target.node.checkObjectOwner(b.ID(), oid, read); !errors.As(e, &redirect) || redirect.status() != 302 || redirect.patch.Entries[0].Locations[0].Node != plan.Source {
			t.Fatal("staging visible", e)
		}
	}
	r.mu.Lock()
	tx := r.txns[plan.id()]
	r.mu.Unlock()
	if err := r.streamDiff(ctx, plan, tx); err != nil {
		t.Fatal(err)
	}
	firstRead = testStorageReadBytes(src.IOStats()) - firstRead
	t.Logf("initial 1 MiB transfer read %d bytes", firstRead)
	if firstRead > 1536<<10 {
		t.Fatal("initial copy walked the payload twice")
	}
	rb, wb := testStorageReadBytes(src.IOStats()), dst.IOStats().WriteBytes
	remote, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		opts := volume.Options{RequestID: volume.ID(client.NewRequestID())}
		var redirect *objectRedirect
		if _, e := b.PutRange(ctx, actor, oid, uint64(i), []byte{byte(i + 2)}, opts); !errors.As(e, &redirect) {
			t.Fatal("OLD still writable", e)
		}
		if _, e := remote.PutRange(ctx, actor, oid, uint64(i), []byte{byte(i + 2)}, opts); e != nil {
			t.Fatal("NEW rejected write", e)
		}
	}
	if err := r.move(ctx, plan); err != nil {
		t.Fatal("resume released range", err)
	}
	read, written := testStorageReadBytes(src.IOStats())-rb, dst.IOStats().WriteBytes-wb
	t.Logf("catch-up source reads=%d target writes=%d", read, written)
	h, e := dst.Open(false)
	if e != nil {
		t.Fatal(e)
	}
	got, info, e := h.Get(volume.Key{Bucket: b.ID(), Object: oid})
	h.Close()
	expected := bytes.Repeat([]byte{1}, 1<<20)
	expected[0], expected[1] = 2, 3
	if e != nil || !bytes.Equal(got, expected) {
		t.Fatal("delta lost bytes", info, e)
	}
	if read > 1536<<10 || written > 128<<10 {
		t.Fatalf("2-byte update after bulk copy caused full catch-up: source reads=%d bytes, target writes=%d bytes", read, written)
	}
}
