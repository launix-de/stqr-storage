// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCOWScopeGenerationRestart(t *testing.T) {
	node := startDaemonTestNode(t, t.TempDir()+"/generation.yaml", nil, false)
	s := node.node
	addTestVolume(t, s, "data", "hdd", 32<<20)
	src, _ := createProtocolBucket(t, s, "source")
	ctx := context.Background()
	actor := userPrincipal(t, s)
	put := func(k byte, want uint64) {
		t.Helper()
		info, err := src.Put(ctx, actor, volume.ObjectID{k}, []byte{k}, volume.Options{RequestID: volume.ID(client.NewRequestID())})
		if err != nil || info.Generation != want || want == 0 {
			t.Fatal(k, info.Generation, want, err)
		}
	}
	first := s.currentSystem.Load().manifest.Sequence
	put(1, first)
	dst, _ := createProtocolBucket(t, s, "child")
	second := s.currentSystem.Load().manifest.Sequence
	if second <= first {
		t.Fatal("missing intervening placement decision")
	}
	for i := byte(2); i < 160; i++ {
		put(i, second)
	}
	check := func(b *Bucket, k byte, want uint64) *volume.Volume {
		t.Helper()
		snap, err := s.cowCaptureLocal(ctx, b.ID(), volume.ObjectID{k}, true)
		if err != nil || snap == nil || snap.Info.Generation != want {
			t.Fatal(k, snap, want, err)
		}
		defer snap.close()
		return snap.store
	}
	data := check(src, 1, first)
	var e client.Encoder
	e.ID(client.ID(src.ID()))
	e.ID(client.ID(dst.ID()))
	request := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}
	clone := func() {
		t.Helper()
		if _, err := s.executeBucketCopy(ctx, request, actor); err != nil {
			t.Fatal(err)
		}
	}
	before := data.Stats()
	clone()
	after := data.Stats()
	reads := after.IO.ReadOps + after.IO.ViewReadOps - before.IO.ReadOps - before.IO.ViewReadOps
	// Allow fixed checkpoint metadata I/O but no source inventory or copy.
	if err := s.validateCloneTarget(dst.ID(), ""); err != nil {
		t.Fatal(err)
	}
	if after.Objects != before.Objects || reads > 12 {
		t.Fatalf("clone accessed source records: %+v -> %+v", before.IO, after.IO)
	}
	cut := s.currentSystem.Load().manifest.Sequence
	checkLinks := func() {
		t.Helper()
		for _, b := range []*Bucket{src, dst} {
			d := b.Describe()
			if len(d.ClonePeers) != 1 || d.ClonePeers[0].Generation != cut || d.ClonePeers[0].Link != request.ID.String() || d.COWGeneration != cut {
				t.Fatal(d.ClonePeers, cut)
			}
		}
	}
	checkLinks()
	put(2, cut)
	check(dst, 2, second)
	createProtocolBucket(t, s, "another")
	last := s.currentSystem.Load().manifest.Sequence
	if last <= cut {
		t.Fatal("missing later scope change")
	}
	put(160, last)
	node = restartDaemonTestNode(t, node)
	s = node.node
	actor = userPrincipal(t, s)
	reopen := func(b *Bucket) *Bucket {
		t.Helper()
		current, err := s.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		return current
	}
	src, dst = reopen(src), reopen(dst)
	clone()
	checkLinks()
	check(src, 1, first)
	check(src, 2, cut)
	check(dst, 2, second)
	check(src, 160, last)
	put(161, last)
}

func TestCOWScopeGenerationMaps(t *testing.T) {
	s := &Server{}
	c := clusterController{server: s}
	a, b := client.ID{1}, client.ID{2}
	ds := []BucketDescription{{ID: a.String()}, {ID: b.String(), Policy: BucketPolicy{PlacementGroup: client.ID{3}.String()}}}
	cur, next := volume.ObjectID{1}, volume.ObjectID{2}
	publish := func(seq uint64, active volume.ObjectID, target *volume.ObjectID, want uint64) {
		t.Helper()
		m := systemManifest{Sequence: seq, Maps: []systemMapRef{{Bucket: a, Object: active, Next: target}, {Bucket: b, Object: cur}}}
		bundle := &systemBundle{Objects: map[volume.ObjectID][]byte{}}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		bundle.Root = bundle.add(raw)
		if err = c.attachScopeGenerations(bundle, ds); err != nil {
			t.Fatal(err)
		}
		var got systemManifest
		if err = decodeControlRecord(bundle.Objects[bundle.Root], &got); err != nil {
			t.Fatal(err)
		}
		s.currentSystem.Store(&systemView{manifest: got, descriptions: ds})
		if s.logicalGeneration(ds[0]) != want || s.logicalGeneration(ds[1]) != 1 {
			t.Fatal(seq, got.ScopeGenerations)
		}
	}
	publish(1, cur, nil, 1)
	publish(2, cur, &next, 2)
	publish(3, cur, &next, 2)
	publish(4, next, nil, 4)
	publish(5, next, nil, 4)

	// A member must reject a proposal that silently rewinds a scope.
	invalid := *s.currentSystem.Load()
	invalid.manifest.Sequence++
	invalid.manifest.ScopeGenerations = map[string]uint64{"": 1, ds[1].Policy.PlacementGroup: 1}
	var proposal controlProposal
	proposal.Claim.Base.Sequence = 5
	if err := s.validatePublishedPlacement(&invalid, proposal); err != errControlConflict {
		t.Fatal("accepted inconsistent generation", err)
	}
}

func TestCOWScopeGenerationMove(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "destination", "hdd", 16<<20)
	awaitReplicaDestinations(t, source.node, 2)
	group := volume.ID(client.NewRequestID())
	restrictPlacement(t, source.node, group, 0, source.node, src)
	b := centralBucket(t, source.node, group, "parent", 1<<20)
	before := source.node.currentSystem.Load().manifest.Sequence
	createProtocolBucket(t, source.node, "unrelated")
	ctx := context.Background()
	key := volume.ObjectID{1}
	info, err := b.Put(ctx, userPrincipal(t, source.node), key, []byte("original"), parallelOpts())
	if err != nil || info.Generation != before {
		t.Fatal("unrelated scope", info, before, err)
	}
	restrictPlacement(t, source.node, group, 1, target.node, dst)
	cut := source.node.currentSystem.Load().manifest.Sequence
	if cut <= before {
		t.Fatal("no new generation")
	}
	plan := publishedMove(t, source.node, b)
	if err = retryQuotaCall(func() error { return source.node.scopes.move(ctx, plan) }); err != nil {
		t.Fatal(err)
	}
	snap, err := target.node.cowCaptureLocal(ctx, b.ID(), key, true)
	if err != nil || snap == nil || snap.Info.Generation != before {
		t.Fatal("moved generation", snap, before, err)
	}
	defer snap.close()
	moved, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	info, err = moved.Put(ctx, userPrincipal(t, source.node), key, []byte("after"), parallelOpts())
	if err != nil || info.Generation != cut {
		t.Fatal("destination write", info, cut, err)
	}
}
