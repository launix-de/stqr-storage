// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCOWRebaseCompatibilityActivation(t *testing.T) {
	first, _ := startAutomaticDaemonPair(t, false)
	// Freeze authenticated observations independently of heartbeat publishers.
	probe := &Server{controller: first.node.controller, running: first.node.running}
	view := first.node.currentSystem.Load()
	if view == nil || len(view.manifest.Membership.Members) != 2 {
		t.Fatal("two committed members required")
	}
	probe.currentSystem.Store(view)
	current := probe.protocolVersion()
	var remote client.ID
	for _, m := range view.manifest.Membership.Members {
		if m.ID.String() != probe.running.Node.ID {
			remote = m.ID
		}
	}
	copyProfile := func() protocolProfile {
		p := current
		p.Operations = make(map[string]operationSemantics, len(current.Operations))
		for k, v := range current.Operations {
			p.Operations[k] = v
		}
		return p
	}
	key := fmt.Sprintf("%04x", peerCowMaterialize)
	for _, tc := range []struct {
		name   string
		change func(*protocolProfile)
		status int
	}{
		{"all-current", func(*protocolProfile) {}, 0},
		{"materialize-without-generation", func(p *protocolProfile) { p.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3} }, 426},
		{"missing-materialize-contract", func(p *protocolProfile) { delete(p.Operations, key) }, 426},
		{"unknown-legacy-profile", func(p *protocolProfile) { *p = legacyProfile() }, 426},
		{"future-build-same-contract", func(p *protocolProfile) { p.ProtocolVersion++ }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := copyProfile()
			tc.change(&p)
			probe.versions.peers = map[string]protocolProfile{remote.String(): p}
			err := probe.requireDirectedCOWCompatibility(context.Background())
			if tc.status == 0 && err != nil || tc.status != 0 && statusOf(err) != tc.status {
				t.Fatalf("activation: got %v, want status %d", err, tc.status)
			}
			if probe.currentSystem.Load() != view || probe.shortStopping.Load() {
				t.Fatal("gate changed committed membership/ownership")
			}
		})
	}
	// An unavailable member without an authenticated profile is not omitted from
	// committed membership. Do not fabricate a compatible profile from absence.
	probe.versions.peers = nil
	if err := probe.requireDirectedCOWCompatibility(context.Background()); statusOf(err) != 426 {
		t.Fatal("unknown/offline member admitted", err)
	}
	probe.versions.peers = map[string]protocolProfile{remote.String(): copyProfile()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := probe.requireDirectedCOWCompatibility(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled activation admitted", err)
	}
	probe.currentSystem.Store(nil)
	if err := probe.requireDirectedCOWCompatibility(context.Background()); statusOf(err) != 503 {
		t.Fatal("missing authoritative membership admitted", err)
	}
	// The local participant also needs the stronger admission guarantee.
	old := copyProfile()
	old.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3}
	local := &Server{}
	local.compatibility.Store(&old)
	if err := local.requireDirectedCOWCompatibility(context.Background()); statusOf(err) != 426 {
		t.Fatal("old local materializer admitted", err)
	}
}

func TestCOWGenerationRejectsLossyMaterialization(t *testing.T) {
	current := (&Server{}).protocolVersion()
	old := current
	old.Operations = make(map[string]operationSemantics, len(current.Operations))
	for k, v := range current.Operations {
		old.Operations[k] = v
	}
	key := fmt.Sprintf("%04x", peerCowMaterialize)
	old.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3}
	if got := current.semantics(peerCowMaterialize); got.Emit != 5 || got.Min != 5 || got.Max < 5 {
		t.Fatal("materialization requires the object generation", got)
	}
	for op := peerCowCapture; op <= peerCowSync; op++ {
		for _, pair := range [][2]protocolProfile{{current, old}, {old, current}} {
			if op == peerCowMaterialize {
				if statusOf(checkPeerOperation(pair[0], pair[1], op)) != 426 {
					t.Fatal("generation-blind materialization accepted")
				}
				continue
			}
			if err := checkPeerOperation(pair[0], pair[1], op); err != nil {
				t.Fatalf("ordinary directed opcode %#x rejected between old/new: %v", op, err)
			}
		}
	}
}

func TestCOWRebaseAdminRejectsBeforeDeletionIntent(t *testing.T) {
	s := startDaemonTestNode(t, t.TempDir()+"/rebase.yaml", nil, false).node
	addTestVolume(t, s, "rebase-compat-data", "hdd", 8<<20)
	parent, _ := createProtocolBucket(t, s, "rebase-compat-parent")
	middle, _ := createProtocolBucket(t, s, "rebase-compat-middle")
	child, _ := createProtocolBucket(t, s, "rebase-compat-child")
	id := volume.ObjectID{31: 19}
	if _, err := parent.Put(context.Background(), userPrincipal(t, s), id, []byte("original"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]*Bucket{{parent, middle}, {middle, child}} {
		e := client.Encoder{}
		e.ID(client.ID(pair[0].ID()))
		e.ID(client.ID(pair[1].ID()))
		if _, status, reply := adminBucketMessage(t, s, client.BucketClone, e.B); status != 200 {
			t.Fatal("clone", status, reply)
		}
	}
	if _, err := parent.Put(context.Background(), userPrincipal(t, s), id, []byte("changed parent"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	before := map[volume.ID]BucketDescription{}
	for _, b := range []*Bucket{parent, middle, child} {
		before[b.ID()] = b.Describe()
	}
	old := s.protocolVersion()
	operations := make(map[string]operationSemantics, len(old.Operations))
	for k, v := range old.Operations {
		operations[k] = v
	}
	old.Operations = operations
	old.Operations[fmt.Sprintf("%04x", peerCowMaterialize)] = operationSemantics{Emit: 3, Min: 3, Max: 3}
	previous := s.compatibility.Load()
	s.compatibility.Store(&old)
	defer s.compatibility.Store(previous)
	e := client.Encoder{}
	e.ID(client.ID(middle.ID()))
	if _, status, reply := adminBucketMessage(t, s, client.BucketDelete, e.B); status != 426 {
		t.Fatalf("old materializer must reject deletion before intent: status %d, %v", status, reply)
	}
	for _, b := range []*Bucket{parent, middle, child} {
		if got := b.Describe(); !reflect.DeepEqual(got, before[b.ID()]) {
			t.Fatalf("rejected deletion changed description/edges/receipts: before %+v, after %+v", before[b.ID()], got)
		}
	}
	if middle.Describe().State != BucketActive {
		t.Fatal("rejected deletion published deleting state")
	}
	for _, tc := range []struct {
		bucket *Bucket
		want   string
	}{{parent, "changed parent"}, {child, "original"}} {
		got, _, err := tc.bucket.Get(context.Background(), userPrincipal(t, s), id)
		if err != nil || string(got) != tc.want {
			t.Fatalf("ordinary read after refused activation: got %q, want %q: %v", got, tc.want, err)
		}
	}
}

func TestCOWPreservationHonorsCancellation(t *testing.T) {
	for _, test := range []struct {
		delay time.Duration
		want  error
	}{{-time.Second, context.DeadlineExceeded}, {time.Hour, context.Canceled}} {
		ctx, cancel := context.WithTimeout(context.Background(), test.delay)
		cancel()
		if err := (&rangeManager{}).preserveChildren(ctx, &pgRebuildCatalog{}, nil, BucketDescription{ID: volume.ID{1}.String()}); !errors.Is(err, test.want) {
			t.Fatal(err)
		}
	}
}
