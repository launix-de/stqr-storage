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
		{"all-max4", func(*protocolProfile) {}, 0},
		{"materialize-max3-directed-compatible", func(p *protocolProfile) { p.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3} }, 426},
		{"missing-materialize-contract", func(p *protocolProfile) { delete(p.Operations, key) }, 426},
		{"unknown-legacy-profile", func(p *protocolProfile) { *p = legacyProfile() }, 426},
		{"future-build-same-contract", func(p *protocolProfile) { p.ProtocolVersion++ }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := copyProfile()
			tc.change(&p)
			probe.versions.peers = map[string]protocolProfile{remote.String(): p}
			if tc.name == "materialize-max3-directed-compatible" {
				if err := probe.requireDirectedCOWCompatibility(context.Background()); err != nil {
					t.Fatal("old Max3 fixture must satisfy every ordinary directed contract", err)
				}
			}
			err := probe.requireCOWRebaseCompatibility(context.Background())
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
	if err := probe.requireCOWRebaseCompatibility(context.Background()); statusOf(err) != 426 {
		t.Fatal("unknown/offline member admitted", err)
	}
	probe.versions.peers = map[string]protocolProfile{remote.String(): copyProfile()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := probe.requireCOWRebaseCompatibility(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled activation admitted", err)
	}
	probe.currentSystem.Store(nil)
	if err := probe.requireCOWRebaseCompatibility(context.Background()); statusOf(err) != 503 {
		t.Fatal("missing authoritative membership admitted", err)
	}
	// The local participant also needs the stronger admission guarantee.
	old := copyProfile()
	old.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3}
	local := &Server{}
	local.compatibility.Store(&old)
	if err := local.requireCOWRebaseCompatibility(context.Background()); statusOf(err) != 426 {
		t.Fatal("old local materializer admitted", err)
	}
}

func TestCOWRebasePreservesOrdinaryPeerOperations(t *testing.T) {
	current := (&Server{}).protocolVersion()
	old := current
	old.Operations = make(map[string]operationSemantics, len(current.Operations))
	for k, v := range current.Operations {
		old.Operations[k] = v
	}
	key := fmt.Sprintf("%04x", peerCowMaterialize)
	old.Operations[key] = operationSemantics{Emit: 3, Min: 3, Max: 3}
	if got := current.semantics(peerCowMaterialize); got.Emit != 3 || got.Min != 3 || got.Max < 4 {
		t.Fatal("new implementation must preserve revision3 wire semantics", got)
	}
	for op := peerCowCapture; op <= peerCowSync; op++ {
		for _, pair := range [][2]protocolProfile{{current, old}, {old, current}} {
			if err := checkPeerOperation(pair[0], pair[1], op); err != nil {
				t.Fatalf("ordinary directed opcode %#x rejected between old/new: %v", op, err)
			}
		}
	}
}

func TestCOWRebasePlanEligibility(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(*Server, *BucketDescription)
		eligible bool
	}{
		{"directed-compatible", func(*Server, *BucketDescription) {}, true},
		{"legacy-symmetric-edge", func(_ *Server, d *BucketDescription) { d.ClonePeers[0].Direction = "" }, false},
		{"middle-policy-transition", func(_ *Server, d *BucketDescription) { p := d.Policy; d.DesiredPolicy = &p }, false},
		{"parent-policy-transition", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[0].Bucket)
			b := s.bucketsByID[id]
			p := b.description.Policy
			b.description.DesiredPolicy = &p
		}, false},
		{"parent-class-mismatch", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[0].Bucket)
			s.bucketsByID[id].description.Policy.StorageStrategy = "ssd"
		}, false},
		{"child-class-mismatch", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[1].Bucket)
			s.bucketsByID[id].description.Policy.StorageStrategy = "ram"
		}, false},
		{"neighbor-detaching", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[1].Bucket)
			s.bucketsByID[id].description.CloneDetach = true
		}, false},
		{"neighbor-deleting", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[1].Bucket)
			s.bucketsByID[id].description.State = BucketDeleting
		}, false},
		{"missing-neighbor", func(s *Server, d *BucketDescription) {
			id, _ := bucketID(d.ClonePeers[1].Bucket)
			delete(s.bucketsByID, id)
		}, false},
		{"no-delete-actor", func(_ *Server, d *BucketDescription) { d.Receipts = nil }, false},
		{"not-deleting", func(_ *Server, d *BucketDescription) { d.State = BucketActive }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, m, c := volume.ID{15: 1}, volume.ID{15: 2}, volume.ID{15: 3}
			policy := BucketPolicy{StorageStrategy: "hdd", Compression: "raw"}
			parent := BucketDescription{Schema: 3, ID: p.String(), State: BucketActive, Policy: policy, ClonePeers: []BucketClonePeer{{Bucket: m.String(), Link: "pm", Direction: "child"}}}
			middle := BucketDescription{Schema: 3, ID: m.String(), State: BucketDeleting, Policy: policy, ClonePeers: []BucketClonePeer{{Bucket: p.String(), Link: "pm", Direction: "parent"}, {Bucket: c.String(), Link: "mc", Direction: "child"}}, Receipts: []BucketReceipt{{Opcode: client.BucketDelete, Actor: "deleting-admin"}}}
			child := BucketDescription{Schema: 3, ID: c.String(), State: BucketActive, Policy: policy, ClonePeers: []BucketClonePeer{{Bucket: m.String(), Link: "mc", Direction: "parent"}}}
			s := &Server{bucketsByID: map[volume.ID]*Bucket{p: {description: parent}, m: {description: middle}, c: {description: child}}}
			tc.change(s, &middle)
			before := map[volume.ID]BucketDescription{}
			for id, b := range s.bucketsByID {
				before[id] = b.Describe()
			}
			original := cloneBucketDescription(middle)
			plan, ok := s.cowDeletionRebasePlan(middle)
			if ok != tc.eligible {
				t.Fatalf("eligible=%v, want %v: %+v", ok, tc.eligible, plan)
			}
			if ok && (plan.parent != p || !reflect.DeepEqual(plan.children, []volume.ID{c}) || plan.actor != "deleting-admin") {
				t.Fatal("wrong directed plan", plan)
			}
			if !reflect.DeepEqual(middle, original) {
				t.Fatal("classification mutated input edges")
			}
			after := map[volume.ID]BucketDescription{}
			for id, b := range s.bucketsByID {
				after[id] = b.Describe()
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatal("classification published/rewired catalog edges")
			}
		})
	}
}

func TestCOWRebaseAdminRejectsBeforeDeletionIntent(t *testing.T) {
	s := testServer(t)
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

func TestCOWRebaseWorkContextRetainsParentControl(t *testing.T) {
	p, m, c := volume.ID{15: 11}, volume.ID{15: 12}, volume.ID{15: 13}
	policy := BucketPolicy{StorageStrategy: "hdd"}
	middle := BucketDescription{ID: m.String(), State: BucketDeleting, Policy: policy, ClonePeers: []BucketClonePeer{{Bucket: p.String(), Direction: "parent"}, {Bucket: c.String(), Direction: "child"}}, Receipts: []BucketReceipt{{Opcode: client.BucketDelete, Actor: "admin"}}}
	s := &Server{bucketsByID: map[volume.ID]*Bucket{p: {description: BucketDescription{ID: p.String(), State: BucketActive, Policy: policy}}, c: {description: BucketDescription{ID: c.String(), State: BucketActive, Policy: policy}}}}
	if _, ok := s.cowDeletionRebasePlan(middle); !ok {
		t.Fatal("test requires eligible metadata-only plan")
	}
	work, stop := s.cowDetachWorkContext(context.Background(), middle)
	if _, limited := work.Deadline(); limited {
		stop()
		t.Fatal("eligible rebase introduced a fixed deadline")
	}
	stop()
	if !errors.Is(work.Err(), context.Canceled) {
		t.Fatal("explicit work cancellation lost")
	}
	parent, cancel := context.WithCancel(context.Background())
	work, stop = s.cowDetachWorkContext(parent, middle)
	cancel()
	if !errors.Is(work.Err(), context.Canceled) {
		stop()
		t.Fatal("parent cancellation ignored")
	}
	stop()
	deadline := time.Now().Add(30 * time.Second)
	parent, cancel = context.WithDeadline(context.Background(), deadline)
	defer cancel()
	work, stop = s.cowDetachWorkContext(parent, middle)
	defer stop()
	if got, ok := work.Deadline(); !ok || !got.Equal(deadline) {
		t.Fatal("parent deadline replaced by internal timeout", got, ok)
	}
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	work, stopExpired := s.cowDetachWorkContext(expired, middle)
	defer stopExpired()
	if !errors.Is(work.Err(), context.DeadlineExceeded) {
		t.Fatal("expired parent ignored")
	}
	legacy := cloneBucketDescription(middle)
	legacy.ClonePeers[0].Direction = ""
	bounded, cancelBounded := s.cowDetachWorkContext(context.Background(), legacy)
	defer cancelBounded()
	if got, ok := bounded.Deadline(); !ok || time.Until(got) <= 0 || time.Until(got) > 5*time.Second {
		t.Fatal("legacy fallback lost existing finite work deadline", got, ok)
	}
}
