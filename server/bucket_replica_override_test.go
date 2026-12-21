// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func requestBucketCopies(t *testing.T, s *Server, b *Bucket, copies uint16) int {
	t.Helper()
	d := b.Describe()
	l := d.Policy.Limits
	e := client.Encoder{}
	e.U16(3)
	e.ID(client.ID(b.ID()))
	e.U64(d.Policy.Version)
	e.Bool(true)
	e.ID(client.ID(newVolumeID(d.Policy.PlacementGroup)))
	account := uint8(0)
	if l.Accounting == "physical" {
		account = 1
	}
	e.U8(account)
	e.U64(l.Guaranteed)
	e.Bool(l.Unlimited)
	e.U64(l.Absolute)
	e.U32(l.MetadataReservePPM)
	e.U16(copies)
	_, status, reply := adminBucketMessage(t, s, bucketSetPlacementGroup, e.B)
	if status >= 400 {
		t.Logf("copy request %d rejected status=%d body=%x", copies, status, reply.Body)
	}
	return status
}
func awaitBucketCopies(t *testing.T, b *Bucket, copies, override uint16) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		d := b.Describe()
		if d.DesiredPolicy == nil && d.Policy.Redundancy.Replicas == copies && d.Policy.ReplicaOverride == override {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("bucket copies did not converge", d)
		}
	}
}
func replicaPGRevision(t *testing.T, s *Server, group volume.ID) uint64 {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		for _, g := range s.placementGroups.Load().object.Groups {
			if g.ID == group.String() && g.Desired == nil {
				return g.Revision
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("PG did not finish its previous generation")
		}
	}
}

// A published bucket policy precedes ALL release of its control round. Restart
// persistence checks must not race that separate, still-running release phase.
func awaitReplicaControlIdle(t *testing.T, nodes ...*daemonTestNode) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		idle := true
		for _, n := range nodes {
			n.node.control.ledger.mu.Lock()
			idle = idle && n.node.control.ledger.slot == nil && n.node.control.ledger.request == nil
			n.node.control.ledger.mu.Unlock()
		}
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("previous control round did not finish releasing")
		}
	}
}

func TestBucketReplicaOverrideProjection(t *testing.T) {
	storage := storagePolicy(DefaultBucketPolicy())
	b := DefaultBucketPolicy()
	b.ReplicaOverride = 2
	for _, minimum := range []uint16{1, 3, 1} {
		storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: minimum, ACK: "all"}
		b = storage.project(b)
		if b.Redundancy.Replicas != max(minimum, uint16(2)) || b.ReplicaOverride != 2 {
			t.Fatal(b)
		}
	}
}
func TestBucketReplicaOverrideLifecycle(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, true)
	for _, n := range []*daemonTestNode{source, target} {
		addTestVolume(t, n.node, "data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	storage := storagePolicy(DefaultBucketPolicy())
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := replicaTestBucket(t, source.node, group, "override")
	inherited := replicaTestBucket(t, source.node, group, "inherited")
	if status := requestBucketCopies(t, source.node, b, 2); status != 202 {
		t.Fatal(status)
	}
	awaitBucketCopies(t, b, 2, 2)
	awaitBucketCopies(t, inherited, 1, 0)
	if status := requestBucketCopies(t, source.node, b, 3); status < 400 {
		t.Fatal("accepted more copies than selected nodes", status)
	}
	if b.Describe().DesiredPolicy != nil {
		t.Fatal("rejected copy count published a goal")
	}
	third := addReplicaThirdNode(t, source)
	addTestVolume(t, third.node, "data", "hdd", 8<<20)
	for _, n := range []*daemonTestNode{source, target, third} {
		awaitReplicaDestinations(t, n.node, 3)
	}
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	centralPGRequest(t, source.node, group, replicaPGRevision(t, source.node, group), PlacementMask{NodeSelection: "all", Storage: &storage})
	awaitBucketCopies(t, b, 3, 2)
	awaitBucketCopies(t, inherited, 3, 0)
	if status := requestBucketCopies(t, source.node, b, 1); status != 409 {
		t.Fatal("accepted a count below the PG minimum", status)
	}
	storage = storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, source.node, group, replicaPGRevision(t, source.node, group), PlacementMask{NodeSelection: "all", Storage: &storage})
	awaitBucketCopies(t, b, 2, 2)
	awaitBucketCopies(t, inherited, 1, 0)
	id := b.ID()
	awaitReplicaControlIdle(t, source, target, third)
	source = restartDaemonTestNode(t, source)
	awaitReplicaDestinations(t, source.node, 3)
	b, _ = source.node.Bucket(id)
	awaitBucketCopies(t, b, 2, 2)
	awaitReplicaControlIdle(t, source, target, third)
	if status := requestBucketCopies(t, source.node, b, 0); status != 202 {
		t.Fatal(status)
	}
	awaitBucketCopies(t, b, 1, 0)
}
func TestBucketReplicaOverrideRejectsSingleNodeWithoutFence(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, true)
	addTestVolume(t, node.node, "stripe-a", "hdd", 8<<20)
	addTestVolume(t, node.node, "stripe-b", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, node.node, "single-node")
	if status := requestBucketCopies(t, node.node, b, 2); status < 400 {
		t.Fatal("counted local volumes as nodes", status)
	}
	if b.Describe().DesiredPolicy != nil || b.Describe().Policy.ReplicaOverride != 0 {
		t.Fatal(b.Describe())
	}
	node.node.control.ledger.mu.Lock()
	held := node.node.control.ledger.slot != nil || node.node.control.ledger.request != nil
	node.node.control.ledger.mu.Unlock()
	if held {
		t.Fatal("rejected override retained a fence")
	}
}
func TestBucketReplicaOverrideRejectsInsufficientSpace(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, true)
	a := addTestVolume(t, source.node, "data", "hdd", 1<<20)
	z := addTestVolume(t, target.node, "data", "hdd", 1<<20)
	awaitReplicaDestinations(t, source.node, 2)
	storage := storagePolicy(DefaultBucketPolicy())
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := replicaTestBucket(t, source.node, group, "capacity")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	credentials := source.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, credentials.Username, credentials.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.Put(ctx, client.ObjectID{1}, bytes.Repeat([]byte{7}, 256<<10), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	entry, _ := source.node.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{1})
	peer, device := target, z.VolumeID
	if entry.Locations[0].Node == target.node.control.ledger.node {
		peer, device = source, a.VolumeID
	}
	store := peer.node.volumes[device].store
	h, err := store.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: volume.ID{0xfe}, Object: volume.ObjectID{1}}, bytes.Repeat([]byte{3}, 768<<10), volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	peer.node.publishStats()
	// Capacity observations must contain the fill before admission is attempted.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		destinations, _ := source.node.scopes.destinations(BucketDescription{Policy: b.Describe().Policy}, true)
		ready := false
		for _, v := range destinations {
			if v.volume.ID.String() == device && v.free < 256<<10 {
				ready = true
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("full-peer statistics missing")
		}
	}
	if status := requestBucketCopies(t, source.node, b, 2); status < 400 {
		t.Fatal("accepted a replica that does not fit", status)
	}
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	raw, err := json.Marshal(PlacementMask{NodeSelection: "all", Storage: &storage})
	if err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.U16(2)
	e.ID(client.ID(group))
	e.U64(1)
	e.Text("capacity")
	e.Blob(raw)
	if _, status, _ := adminBucketMessage(t, source.node, placementGroupSet, e.B); status != 409 {
		t.Fatal("infeasible PG", status)
	}
	if _, ok := source.node.placementGroups.Load().mask(group.String(), 2); ok {
		t.Fatal("published insufficient capacity")
	}
	if b.Describe().DesiredPolicy != nil {
		t.Fatal("capacity rejection published a goal")
	}
	if _, err = c.Put(ctx, client.ObjectID{1}, []byte("still usable"), client.PutOptions{}); err != nil {
		t.Fatal("capacity rejection froze writes", err)
	}
}

func TestBucketReplicaOverrideCreationCapacityAndLegacyPolicy(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, true)
	c := source.node.controller.coordinator
	c.mu.Lock()
	c.participants = replicaOverridePhaseDiagnostic{controlParticipants: c.participants}
	c.mu.Unlock()
	for _, n := range []*daemonTestNode{source, target} {
		addTestVolume(t, n.node, "data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	id := client.NewRequestID()
	e := client.Encoder{}
	e.U16(2)
	e.ID(id)
	e.Text("created-override")
	e.ID(client.ID(group))
	e.U8(0)
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(540)
	e.U16(2)
	_, status, reply := adminBucketMessage(t, source.node, client.BucketCreateInGroup, e.B)
	if status != 201 {
		t.Fatal(status, reply)
	}
	b, err := source.node.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	awaitBucketCopies(t, b, 2, 2)
	var available []uint64
	for _, copies := range []uint16{0, 2} {
		e = client.Encoder{}
		e.U16(3)
		e.ID(client.ID(group))
		e.ID(client.ID{})
		e.U8(0)
		e.U8(5)
		e.U32(0)
		e.U8(0)
		e.U16(copies)
		_, status, reply = adminBucketMessage(t, source.node, client.BucketGroupCapacity, e.B)
		if status != 200 {
			t.Fatal(status, reply)
		}
		d := client.Decoder{B: bucketReplyResult(t, reply, 200)}
		d.U64()
		available = append(available, d.U64())
	}
	if available[1] >= available[0] || available[1] < available[0]/3 {
		t.Fatal("preview ignores requested replication", available)
	}
	// An older full-policy request cannot erase the new bucket-local setting.
	desc := b.Describe()
	expected := desc.Policy.Version
	desc.Policy.Version++
	desc.Policy.Limits.Unlimited = false
	desc.Policy.Limits.Absolute = 1 << 20
	e = client.Encoder{B: bucketPolicyBody(t, bucketSnapshot(desc))}
	e.U64(expected)
	_, status, reply = adminBucketMessage(t, source.node, client.BucketSetPolicy, e.B)
	if status != 200 {
		t.Fatal(status, reply)
	}
	awaitBucketCopies(t, b, 2, 2)
	if b.Describe().Policy.PlacementGroup != group.String() {
		t.Fatal("legacy policy request forked the PG")
	}
	// Legacy assignment must retain the bucket request without raising the PG floor.
	nextGroup := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, nextGroup, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	e = client.Encoder{}
	e.U16(1)
	e.ID(id)
	e.U64(b.Describe().Policy.Version)
	e.Bool(true)
	e.ID(client.ID(nextGroup))
	_, status, reply = adminBucketMessage(t, source.node, bucketSetPlacementGroup, e.B)
	if status != 202 {
		t.Fatal(status, reply)
	}
	awaitBucketCopies(t, b, 2, 2)
	mask, _ := source.node.placementGroups.Load().mask(nextGroup.String(), 0)
	if b.Describe().Policy.PlacementGroup != nextGroup.String() || mask.Storage.Redundancy.Replicas != 1 {
		t.Fatal("legacy assignment changed the PG minimum", b.Describe(), mask)
	}

}

type replicaOverridePhaseDiagnostic struct{ controlParticipants }

func (p replicaOverridePhaseDiagnostic) Reserve(ctx context.Context, node client.ID, claim controlClaim) error {
	if err := p.controlParticipants.Reserve(ctx, node, claim); err != nil {
		return fmt.Errorf("replica override RESERVE %s: %w", node, err)
	}
	return nil
}
func (p replicaOverridePhaseDiagnostic) Prepare(ctx context.Context, node client.ID, proposal controlProposal) (client.Proof, error) {
	proof, err := p.controlParticipants.Prepare(ctx, node, proposal)
	if err != nil {
		err = fmt.Errorf("replica override PREPARE %s: %w", node, err)
	}
	return proof, err
}
func (p replicaOverridePhaseDiagnostic) Commit(ctx context.Context, node client.ID, decision client.Decision, cert client.Certificate) (client.Proof, error) {
	proof, err := p.controlParticipants.Commit(ctx, node, decision, cert)
	if err != nil {
		err = fmt.Errorf("replica override COMMIT %s: %w", node, err)
	}
	return proof, err
}
func (p replicaOverridePhaseDiagnostic) Apply(ctx context.Context, node client.ID, decision client.Decision) (client.Proof, error) {
	proof, err := p.controlParticipants.Apply(ctx, node, decision)
	if err != nil {
		err = fmt.Errorf("replica override APPLY %s: %w", node, err)
	}
	return proof, err
}
func (p replicaOverridePhaseDiagnostic) Release(ctx context.Context, node client.ID, decision client.Decision, cert client.Certificate) (client.Proof, error) {
	proof, err := p.controlParticipants.Release(ctx, node, decision, cert)
	if err != nil {
		err = fmt.Errorf("replica override RELEASE %s: %w", node, err)
	}
	return proof, err
}

func TestBucketReplicaOverrideGuardedMetadataAdmissionIsRetryable(t *testing.T) {
	s := testServer(t)
	store, err := s.metadataStore()
	if err != nil {
		t.Fatal(err)
	}
	key := systemKey("replica-override-admission")
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	before := store.IOStats()
	called, published := false, false
	var held *nativeMetadataBarrier
	err = s.metadataWriteAndPublishGuarded(guard, func(h *volume.Handle) error {
		called = true
		// Race a real native metadata owner AFTER TryOpen succeeded. No
		// fabricated Busy is injected: Delete must fail its metadata TryLock
		// before it can enter the mutator or publish any tombstone.
		held = holdNativeMetadata(t, s, store)
		return h.Delete(key, volume.Options{Accepted: true})
	}, func() { published = true })
	if held == nil {
		t.Fatal("native metadata race was not exercised", err)
	}
	defer held.Close()
	var wait *authorityWait
	if !called || published || !errors.As(err, &wait) || wait.store != store {
		t.Fatalf("definite native metadata admission escaped guarded publication: %T %v", err, err)
	}
	// The caller's identity guard is explicit; release it before waiting.
	guard.Close()
	held.Close()
	if err := wait.wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if after := store.IOStats(); after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("prepublication contention wrote or synced metadata", before, after)
	}
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err := h.RecordInfo(key); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("failed metadata admission published a tombstone", err)
	}
}

func TestBucketReplicaOverrideGuardedMetadataBusyPreservesAmbiguity(t *testing.T) {
	s := testServer(t)
	key := systemKey("replica-override-ambiguous")
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	for _, cause := range []error{
		volume.ErrBusy,
		volume.ErrWritebackPressure,
		fmt.Errorf("%w: %w", volume.ErrRecovery, volume.ErrBusy),
		&volume.PublicationError{Cause: volume.ErrBusy},
		&volume.PublicationError{Cause: &volume.AdmissionBusyError{}},
		fmt.Errorf("%w: %w", volume.ErrRecovery, &volume.AdmissionBusyError{}),
	} {
		guard := stripelock.Acquire(mask)
		published := false
		err := s.metadataWriteAndPublishGuarded(guard, func(*volume.Handle) error {
			// These are explicit negative controls for error classification.
			// Unlike the real TryLock race above, none certifies nonexecution.
			return cause
		}, func() { published = true })
		guard.Close()
		var wait *authorityWait
		if published || !errors.Is(err, cause) || errors.As(err, &wait) {
			t.Fatal("ambiguous/resource failure became definite admission retry", cause, err)
		}
	}
}

func TestBucketReplicaOverrideCOWRetainsSharedData(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, true)
	for _, n := range []*daemonTestNode{source, target} {
		addTestVolume(t, n.node, "data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	parent := replicaTestBucket(t, source.node, group, "cow-parent")
	child := replicaTestBucket(t, source.node, group, "cow-child")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	credentials := source.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, credentials.Username, credentials.Password, client.ID(parent.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.Put(ctx, client.ObjectID{1}, []byte("shared original"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(parent.ID()))
	e.ID(client.ID(child.ID()))
	if _, err = source.node.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, source.node)); err != nil {
		t.Fatal(err)
	}
	materialized := func() bool {
		t.Helper()
		for _, n := range []*daemonTestNode{source, target} {
			for _, store := range n.node.quotaVolumes() {
				h, e := store.Open(false)
				if e != nil {
					t.Fatal(e)
				}
				_, e = h.RecordInfo(volume.Key{Bucket: child.ID(), Object: volume.ObjectID{1}})
				h.Close()
				if e == nil {
					return true
				}
				if !errors.Is(e, volume.ErrNotFound) {
					t.Fatal(e)
				}
			}
		}
		return false
	}
	if materialized() {
		t.Fatal("fixture already materialized COW data")
	}
	entry, _ := source.node.placement.Load().lookup(client.ID(parent.ID()), client.ObjectID{1})
	nonowner := target.node
	if entry.Locations[0].Node == target.node.control.ledger.node {
		nonowner = source.node
	}
	remote, _ := nonowner.Bucket(parent.ID())
	_, err = remote.Put(ctx, userPrincipal(t, source.node), volume.ObjectID{1}, []byte("wrong owner"), volume.Options{RequestID: volume.ID(client.NewRequestID())})
	var redirect *objectRedirect
	if !errors.As(err, &redirect) {
		t.Fatal("non-owner mutation did not redirect", err)
	}
	if materialized() {
		t.Fatal("non-owner performed COW before redirecting")
	}
	if status := requestBucketCopies(t, source.node, child, 2); status != 202 {
		t.Fatal(status)
	}
	awaitBucketCopies(t, child, 2, 2)
	if len(child.Describe().ClonePeers) != 1 || materialized() {
		t.Fatal("replica increase detached or copied inherited data")
	}
	for _, n := range []*daemonTestNode{source, target} {
		p, _ := n.node.placement.Load().lookup(client.ID(parent.ID()), client.ObjectID{1})
		c, _ := n.node.placement.Load().lookup(client.ID(child.ID()), client.ObjectID{1})
		if len(c.Locations) != 2 || !sameStorageCopies(p.Locations, c.Locations) {
			t.Fatal("split clone placement", p, c)
		}

	}
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, source.node, group, replicaPGRevision(t, source.node, group), PlacementMask{NodeSelection: "all", Storage: &storage})
	awaitBucketCopies(t, parent, 2, 0)
	awaitBucketCopies(t, child, 2, 2)
	if _, err = c.Put(ctx, client.ObjectID{1}, []byte("parent changed"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*daemonTestNode{source, target} {
		replica, err := node.node.Bucket(child.ID())
		if err != nil {
			t.Fatal(err)
		}
		data, _, err := replica.Get(ctx, userPrincipal(t, source.node), volume.ObjectID{1})
		if err != nil || string(data) != "shared original" {
			t.Fatal("copy override changed COW content", string(data), err)
		}
	}
}
