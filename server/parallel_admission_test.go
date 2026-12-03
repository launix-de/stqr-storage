// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type parallelPayloadGate struct {
	io.Reader
	entered, release chan struct{}
	once             sync.Once
}

func (r *parallelPayloadGate) Read(b []byte) (int, error) {
	r.once.Do(func() { close(r.entered); <-r.release })
	return r.Reader.Read(b)
}

// These fixtures own their source and may replay after a definite native
// prepublication stripe-discovery error. Forward Seek explicitly: embedding a
// bytes.Reader would also promote WriteTo and let io.Copy bypass the Read gate.
func (r *parallelPayloadGate) Seek(offset int64, whence int) (int64, error) {
	if source, ok := r.Reader.(io.Seeker); ok {
		return source.Seek(offset, whence)
	}
	return 0, errors.ErrUnsupported
}
func parallelOpts() volume.Options {
	return volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
}

func parallelAdmissionFixture(t *testing.T, same bool, accounting string, limit uint64, smallB ...bool) (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume) {
	t.Helper()
	n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := n.node
	va := addReplicaDataVolume(t, s, "parallel-a", "hdd", 16<<20)
	secondSize := int64(16 << 20)
	if len(smallB) > 0 && smallB[0] {
		secondSize = volume.MinVolumeSize
	}
	vb := addReplicaDataVolume(t, s, "parallel-b", "hdd", secondSize)
	a := createQuotaBucket(t, s, "parallel-a", accounting, 0, limit)
	b := a
	if !same {
		b = createQuotaBucket(t, s, "parallel-b", accounting, 0, limit)
	}
	// Model committed single-copy ranges on independent physical volumes. Real
	// control/authority publication is exercised by the existing handoff suites.
	s.opMu.Lock()
	patches := append([]client.MapPatch{}, s.currentSystem.Load().patches...)
	for i := range patches {
		if patches[i].Bucket != client.ID(a.ID()) && patches[i].Bucket != client.ID(b.ID()) {
			continue
		}
		entry := patches[i].Entries[0]
		entry.Start = client.ObjectID{}
		entry.PrefixBits = 0
		entry.OwnerEpoch++
		device := va
		if patches[i].Bucket == client.ID(b.ID()) && !same {
			device = vb
		}
		entry.Locations = []client.Location{{Node: s.control.ledger.node, Volume: client.ID(device.Identity().VolumeID), Role: 0, Class: uint8(device.Identity().Class)}}
		patches[i].Entries = []client.RangeEntry{entry}
		if same {
			entry.PrefixBits = 1
			other := entry
			other.Start[0] = 128
			other.Locations = []client.Location{{Node: s.control.ledger.node, Volume: client.ID(vb.Identity().VolumeID), Role: 0, Class: uint8(vb.Identity().Class)}}
			patches[i].Entries = []client.RangeEntry{entry, other}
		}
	}
	image, err := buildPlacement(patches)
	if err != nil {
		s.opMu.Unlock()
		t.Fatal(err)
	}
	s.placement.Store(image)
	s.dirtyVolumeAuthority()
	err = s.refreshQuotaProtectionLocked()
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	p := quotaPrincipal(t, s)
	for _, x := range []struct {
		b  *Bucket
		id volume.ObjectID
	}{{a, volume.ObjectID{1}}, {b, volume.ObjectID{129}}} {
		if _, err = x.b.Put(context.Background(), p, x.id, []byte("seed"), parallelOpts()); err != nil {
			t.Fatal(err)
		}
	}
	s.opMu.Lock()
	err = s.prepareParallelMutation(a, p, volume.ObjectID{2})
	if err == nil {
		err = s.prepareParallelMutation(b, p, volume.ObjectID{130})
	}
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	s.opMu.RLock()
	readyA, readyB := s.parallelMutationReady(a, p, volume.ObjectID{2}), s.parallelMutationReady(b, p, volume.ObjectID{130})
	s.opMu.RUnlock()
	if !readyA || !readyB {
		t.Fatalf("fixture did not enable parallel admission: %v %v", readyA, readyB)
	}
	return s, a, b, va, vb
}

func awaitParallel(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		stack := make([]byte, 4<<20)
		n := runtime.Stack(stack, true)
		t.Fatalf("independent operation blocked\n%s", stack[:n])
	}
}

// Keep placement prefixes while selecting a shared-pool slot explicitly.
func parallelObjectAtStripe(bucket volume.ID, object volume.ObjectID, slot stripelock.Index) volume.ObjectID {
	binary.BigEndian.PutUint64(object[24:], binary.BigEndian.Uint64(bucket[8:])^uint64(slot))
	return object
}

// Probe complete masks one at a time: holding both probes would itself block
// on a legitimate alias. Shared identity readers are harmless, but neither
// selected object/request writer may alias any initial identity requirement.
func parallelDisjointObjects(t *testing.T, a, b *Bucket, p principal, first, other volume.ObjectID) (volume.ObjectID, volume.ObjectID) {
	t.Helper()
	var occupied [stripelock.Count]bool
	for _, item := range []struct {
		bucket *Bucket
		object volume.ObjectID
	}{{a, first}, {b, other}} {
		options := quotaStripeOptions(item.bucket.ID(), item.object)
		admission, err := acquireObjectAdmission(context.Background(), item.bucket, p, item.object, options.RequestID, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := range occupied {
			occupied[i] = occupied[i] || admission.guard.Covers(stripelock.Index(i), false)
		}
		admission.Close()
	}
	var slots []stripelock.Index
	for i, used := range occupied {
		if !used {
			slots = append(slots, stripelock.Index(i))
			if len(slots) == 2 {
				break
			}
		}
	}
	if len(slots) != 2 {
		t.Fatal("no disjoint admission slots")
	}
	return parallelObjectAtStripe(a.ID(), first, slots[0]), parallelObjectAtStripe(b.ID(), other, slots[1])
}

// parallelNativeDomainDisjoint proves exclusion for every possible physical
// page on this actual native volume, including packed object descriptors. It
// uses the very same hash function as native page guards, without inspecting
// payloads, guessing allocator offsets or depending on metadata layout.
func parallelNativeDomainDisjoint(guard *stripelock.Guard, v *volume.Volume) bool {
	if guard == nil || v == nil {
		return false
	}
	identity := v.Identity()
	pages := (identity.Size + volume.PageSize - 1) / volume.PageSize
	for page := uint64(0); page < pages; page++ {
		if guard.Covers(stripelock.Page(identity.VolumeID, page), false) {
			return false
		}
	}
	return true
}

func TestParallelNativeDomainRequiresEveryPage(t *testing.T) {
	memory, err := volume.NewMemory(volume.MinVolumeSize)
	if err != nil {
		t.Fatal(err)
	}
	v, err := volume.Format(memory, volume.FormatOptions{Class: volume.HDD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	identity := v.Identity()
	last := (identity.Size - 1) / volume.PageSize
	guard := stripelock.RLock(stripelock.Page(identity.VolumeID, last))
	if parallelNativeDomainDisjoint(guard, v) {
		guard.Close()
		t.Fatal("last physical-page writer can conflict with A's reader")
	}
	guard.Close()
	var occupied [stripelock.Count]bool
	for page := uint64(0); page <= last; page++ {
		occupied[stripelock.Page(identity.VolumeID, page)] = true
	}
	for index, used := range occupied {
		if used {
			continue
		}
		guard = stripelock.RLock(stripelock.Index(index))
		independent := parallelNativeDomainDisjoint(guard, v)
		guard.Close()
		if !independent {
			t.Fatal("stripe outside entire native domain rejected")
		}
		return
	}
	t.Fatal("small native fixture unexpectedly spans entire stripe pool")
}

type parallelFixtureBuilder func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal)

// A fresh small B volume permits proving its ENTIRE physical-page domain is
// disjoint from A's complete initial mask. A 16-MiB domain spans every pool slot,
// so initial object/request selection or whole-page payloads alone cannot prove
// independence. The builder applies any prefix-owner identities before capture.
func parallelIndependentFixture(t *testing.T, build parallelFixtureBuilder, firstBase, otherBase volume.ObjectID) (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal, volume.ObjectID, volume.ObjectID) {
	t.Helper()
	for attempt := 0; attempt < 32; attempt++ {
		s, a, b, va, vb, actor := build()
		first, other := parallelDisjointObjects(t, a, b, actor, firstBase, otherBase)
		admission, err := acquireObjectAdmission(context.Background(), a, actor, first, quotaStripeOptions(a.ID(), first).RequestID, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		independent := parallelNativeDomainDisjoint(admission.guard, vb)
		admission.Close()
		if independent {
			return s, a, b, va, vb, actor, first, other
		}
		// Random node, actor, bucket or volume identities can legitimately
		// alias this bounded physical domain. Rebuild, never skip assertions.
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("could not construct complete native-independent fixture after 32 attempts")
	return nil, nil, nil, nil, nil, principal{}, volume.ObjectID{}, volume.ObjectID{}
}

//go:noinline
func parallelAdmissionOtherProbe(b *Bucket, p principal, object volume.ObjectID, payload []byte, done chan<- error) {
	_, err := b.Put(context.Background(), p, object, payload, quotaStripeOptions(b.ID(), object))
	done <- err
}

func waitParallelAdmissionCollision(t *testing.T, done <-chan error) {
	t.Helper()
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, len(stack)*2)
			continue
		}
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "parallelAdmissionOtherProbe") && strings.Contains(frame, "stripelock.Acquire") {
				return
			}
		}
		select {
		case err := <-done:
			t.Fatal("colliding operation crossed publisher", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("colliding operation did not reach actual stripe wait")
		}
		runtime.Gosched()
	}
}

func TestParallelAdmissionIndependentVolumesFiniteLogicalQuota(t *testing.T) {
	for _, same := range []bool{false, true} {
		t.Run(map[bool]string{false: "different-buckets", true: "same-bucket"}[same], func(t *testing.T) { parallelAdmissionIndependentVolumesCase(t, same, false) })
	}
}
func TestParallelAdmissionIdentityCollisionSerializes(t *testing.T) {
	parallelAdmissionIndependentVolumesCase(t, false, true)
}
func parallelAdmissionIndependentVolumesCase(t *testing.T, same, collision bool) {
	var s *Server
	var a, b *Bucket
	var va, vb *volume.Volume
	var p principal
	firstID, otherID := quotaSpreadID(2), quotaSpreadID(130)
	if collision {
		s, a, b, va, vb = parallelAdmissionFixture(t, same, "logical", 16<<30)
		p = quotaPrincipal(t, s)
		bucketID := b.ID()
		firstID = parallelObjectAtStripe(a.ID(), firstID, stripelock.Identity(bucketID[:]))
	} else {
		s, a, b, va, vb, p, firstID, otherID = parallelIndependentFixture(t, func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal) {
			s, a, b, va, vb := parallelAdmissionFixture(t, same, "logical", 16<<30, true)
			return s, a, b, va, vb, quotaPrincipal(t, s)
		}, firstID, otherID)
	}
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("staged payload")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	first := make(chan error, 1)
	go func() {
		_, err := a.mutateUnmetered(context.Background(), p, firstID, 0x0102, 0, 14, gate, nil, quotaStripeOptions(a.ID(), firstID))
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("A did not reach its payload phase")
	}
	other := make(chan error, 1)
	otherPayload := []byte("parallel B")
	if !collision {
		// Whole-page contiguous PUTs have no packed payload page to edit.
		// A tiny PUT can discover a physical page writer whose shared-pool
		// hash legitimately aliases A's identities even across volumes. Such
		// a pair is not an independent-admission fixture. Keep packed writes
		// in the deliberate collision case and native packed-page regressions.
		otherPayload = bytes.Repeat([]byte{'B'}, 2*volume.PageSize)
	}
	go parallelAdmissionOtherProbe(b, p, otherID, otherPayload, other)
	checkOther := func() {
		t.Helper()
		got, _, err := b.Get(context.Background(), p, otherID)
		if err != nil || !bytes.Equal(got, otherPayload) {
			t.Fatal(got, err)
		}
	}
	if collision {
		waitParallelAdmissionCollision(t, other)
	} else {
		awaitParallel(t, other)
		checkOther() // The unrelated write AND read finish while A is paused.
	}
	// Administrative state and new range binding retain the affected bucket
	// identity barrier, so they cannot invalidate A's admitted authority.
	admin := make(chan struct{})
	go func() { id := a.ID(); g := stripelock.Lock(stripelock.Identity(id[:])); g.Close(); close(admin) }()
	select {
	case <-admin:
		t.Fatal("admin barrier passed a live publisher")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	if collision {
		awaitParallel(t, other)
		checkOther()
	}
	select {
	case <-admin:
	case <-time.After(3 * time.Second):
		t.Fatal("admin did not resume")
	}
	if va.IOStats().SyncOps != beforeA.SyncOps || vb.IOStats().SyncOps != beforeB.SyncOps {
		t.Fatal("accepted burst started a physical Sync")
	}
	for _, bucket := range []*Bucket{a, b} {
		bucket.usage.mu.Lock()
		active, reserved := bucket.usage.activeAdmissions, bucket.usage.reservedGrowth
		bucket.usage.mu.Unlock()
		if active != 0 || reserved != 0 {
			t.Fatal("logical reservations leaked", active, reserved)
		}
	}
	s.parallelQuota.mu.Lock()
	slots, physical := len(s.parallelQuota.slots), len(s.parallelQuota.physical)
	s.parallelQuota.mu.Unlock()
	if slots != 0 || physical != 0 {
		t.Fatal("physical reservations leaked", slots, physical)
	}
}

func assertParallelReservationsEmpty(t *testing.T, s *Server, b *Bucket) {
	t.Helper()
	b.usage.mu.Lock()
	active, tickets, reserved := b.usage.activeAdmissions, b.usage.activeTickets, b.usage.reservedGrowth
	b.usage.mu.Unlock()
	if active != 0 || tickets != 0 || reserved != 0 {
		t.Fatal("logical ticket leak", active, tickets, reserved)
	}
	s.parallelQuota.mu.Lock()
	slots, physical, quarantine := len(s.parallelQuota.slots), len(s.parallelQuota.physical), len(s.parallelQuota.quarantine)
	s.parallelQuota.mu.Unlock()
	if slots != 0 || physical != 0 || quarantine != 0 {
		t.Fatal("physical ticket leak", slots, physical, quarantine)
	}
}

func TestParallelLogicalQuotaReservesConcurrentGrowth(t *testing.T) {
	const limit = 128 << 10
	s, b, _, va, vb, p, firstID, secondID := parallelIndependentFixture(t, func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal) {
		s, a, b, va, vb := parallelAdmissionFixture(t, true, "logical", limit, true)
		return s, a, b, va, vb, quotaPrincipal(t, s)
	}, quotaSpreadID(2), quotaSpreadID(130))
	gate := &parallelPayloadGate{Reader: bytes.NewReader(bytes.Repeat([]byte{'a'}, 80<<10)), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, firstID, 0x0102, 0, 80<<10, gate, nil, quotaStripeOptions(b.ID(), firstID))
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("A did not reserve logical growth")
	}
	second := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), p, secondID, bytes.Repeat([]byte{'b'}, 80<<10), quotaStripeOptions(b.ID(), secondID))
		second <- err
	}()
	select {
	case err := <-second:
		if !errors.Is(err, volume.ErrFull) {
			t.Fatal("simultaneous growth was not rejected", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("quota decision waited for unrelated volume")
	}
	release()
	awaitParallel(t, first)
	if used, err := b.logicalUsage(); err != nil || used != 80<<10+8 || used > limit {
		t.Fatal("wrong committed logical usage", used, err)
	}
	if _, err := b.Put(context.Background(), p, secondID, []byte("fits"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if va.IOStats().SyncOps != beforeA.SyncOps || vb.IOStats().SyncOps != beforeB.SyncOps {
		t.Fatal("quota reservation started Sync")
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelPhysicalQuotaReservesBeforePublication(t *testing.T) {
	const limit = 128 << 10
	s, b, _, va, vb, p, firstID, secondID := parallelIndependentFixture(t, func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal) {
		s, a, b, va, vb := parallelAdmissionFixture(t, true, "physical", limit, true)
		return s, a, b, va, vb, quotaPrincipal(t, s)
	}, quotaSpreadID(2), quotaSpreadID(130))
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	actual := s.quotaAdmission(va, client.ID(va.Identity().VolumeID))
	var gated atomic.Bool
	if err := va.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		protected, err := actual(change)
		if err == nil && gated.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return protected, err
	}); err != nil {
		t.Fatal(err)
	}
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	first := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), p, firstID, bytes.Repeat([]byte{'a'}, 80<<10), quotaStripeOptions(b.ID(), firstID))
		first <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("A did not reserve exact physical plan")
	}
	s.parallelQuota.mu.Lock()
	reserved := s.parallelQuota.physical[b.ID()]
	s.parallelQuota.mu.Unlock()
	if reserved < 80<<10 {
		t.Fatal("physical growth was not reserved before publication", reserved)
	}
	second := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), p, secondID, bytes.Repeat([]byte{'b'}, 80<<10), quotaStripeOptions(b.ID(), secondID))
		second <- err
	}()
	select {
	case err := <-second:
		if !errors.Is(err, volume.ErrFull) {
			t.Fatal("double physical spend was not rejected", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("physical quota decision waited for A")
	}
	unblock()
	awaitParallel(t, first)
	used, err := b.physicalUsage()
	if err != nil || used > limit || used < 80<<10 {
		t.Fatal("wrong physical usage", used, err)
	}
	if _, _, err = b.Get(context.Background(), p, secondID); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("rejected physical write published", err)
	}
	if va.IOStats().SyncOps != beforeA.SyncOps || vb.IOStats().SyncOps != beforeB.SyncOps {
		t.Fatal("physical reservation started Sync")
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelQuotaRefundsReaderAndCASFailures(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 128<<10)
	p := quotaPrincipal(t, s)
	// This source aborts after the logical reservation, before publication.
	_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 80<<10, bytes.NewReader([]byte("short")), nil, parallelOpts())
	if err == nil {
		t.Fatal("short source accepted")
	}
	assertParallelReservationsEmpty(t, s, b)
	// Invalid cache is reconstructed only after all publishers have left shared
	// admission. The next correct write can use the refunded capacity.
	if _, err = b.Put(context.Background(), p, volume.ObjectID{130}, bytes.Repeat([]byte{'x'}, 80<<10), parallelOpts()); err != nil {
		t.Fatal("aborted source leaked quota", err)
	}
	casOptions := parallelOpts()
	casOptions.WholeObject = true
	if _, err = b.CAS(context.Background(), p, volume.ObjectID{130}, 0, []byte("wrong"), bytes.Repeat([]byte{'y'}, 100<<10), casOptions); !errors.Is(err, volume.ErrPrecondition) {
		t.Fatal("CAS precondition not rejected", err)
	}
	assertParallelReservationsEmpty(t, s, b)
	if used, err := b.logicalUsage(); err != nil || used != 80<<10+8 {
		t.Fatal("failed operation changed logical count", used, err)
	}
}

func TestParallelSameObjectMutationsRetainOrder(t *testing.T) {
	s, b, _, va, vb := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first writer not active")
	}
	second := make(chan error, 1)
	secondResult := make(chan volume.Result, 1)
	go func() {
		result, err := b.Append(context.Background(), p, volume.ObjectID{2}, []byte("second"), parallelOpts())
		secondResult <- result
		second <- err
	}()
	select {
	case err := <-second:
		t.Fatal("same object bypassed its active mutation", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	awaitParallel(t, second)
	appended := <-secondResult
	// Both calls overlap. A definite prepublication retry may release the
	// first admission and let APPEND publish before the unconditional PUT.
	// Use the acknowledged offset to distinguish the two atomic histories.
	want := "firstsecond"
	switch appended.Offset {
	case 0:
		want = "first"
		if appended.Info.Length != 6 {
			t.Fatalf("append result: %+v", appended)
		}
	case 5:
		if appended.Info.Length != 11 {
			t.Fatalf("append result: %+v", appended)
		}
	default:
		t.Fatalf("append confirmed an impossible offset: %+v", appended)
	}
	got, info, err := b.Get(context.Background(), p, volume.ObjectID{2})
	if err != nil || string(got) != want || info.Length != uint64(len(want)) {
		for _, store := range []*volume.Volume{va, vb} {
			h, openErr := store.Open(false)
			if openErr != nil {
				t.Logf("store %s open: %v", store.Identity().VolumeID, openErr)
				continue
			}
			data, info, readErr := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{2}})
			h.Close()
			t.Logf("store %s data=%q info=%+v err=%v", store.Identity().VolumeID, data, info, readErr)
		}
		t.Fatal(got, err)
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelPhysicalAdmissionFailureRefundsExactPlan(t *testing.T) {
	s, b, _, va, _ := parallelAdmissionFixture(t, true, "physical", 128<<10)
	p := quotaPrincipal(t, s)
	actual := s.quotaAdmission(va, client.ID(va.Identity().VolumeID))
	var rejected atomic.Bool
	if err := va.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		protected, err := actual(change)
		if err == nil && rejected.CompareAndSwap(false, true) {
			return 0, volume.ErrPrecondition
		}
		return protected, err
	}); err != nil {
		t.Fatal(err)
	}
	before := va.IOStats()
	if _, err := b.Put(context.Background(), p, volume.ObjectID{2}, bytes.Repeat([]byte{'x'}, 80<<10), parallelOpts()); !errors.Is(err, volume.ErrPrecondition) {
		t.Fatal(err)
	}
	assertParallelReservationsEmpty(t, s, b)
	if _, err := b.Put(context.Background(), p, volume.ObjectID{2}, bytes.Repeat([]byte{'x'}, 80<<10), parallelOpts()); err != nil {
		t.Fatal("failed transaction leaked its exact physical plan", err)
	}
	if va.IOStats().SyncOps != before.SyncOps {
		t.Fatal("failure refund requested Sync")
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelAdmissionCloseWaitsForActivePublisher(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("publisher did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.RLock()
		closing := s.closed
		s.mu.RUnlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not start")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-closed:
		t.Fatal("Close passed a live shared publisher", err)
	case <-time.After(20 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	awaitParallel(t, closed)
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelAdmissionLeaseWaitsAndRevokesLaterWrites(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("publisher did not start")
	}
	_, epoch, err := s.leaseMembers()
	if err != nil {
		t.Fatal(err)
	}
	request := leaseRequest{Action: 1, Lease: bucketLease{Bucket: b.ID(), Epoch: epoch, Sequence: 1, Request: client.NewRequestID(), Token: client.NewRequestID(), Owner: s.control.ledger.node, Boot: s.boot, User: p.User.ID, Username: p.User.Name, ObjectIO: true, ReadOnly: true}}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	leased := make(chan error, 1)
	go func() {
		_, err := s.receiveBucketLease(context.Background(), body, s.control.ledger.node)
		leased <- err
	}()
	select {
	case err := <-leased:
		t.Fatal("lease passed active shared publisher", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	awaitParallel(t, leased)
	if _, err = b.Put(context.Background(), p, volume.ObjectID{130}, []byte("forbidden"), parallelOpts()); err == nil {
		t.Fatal("new publisher ignored installed read-only lease")
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelAdmissionMapChangeWaitsAndRevalidatesAuthority(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("publisher did not start")
	}
	changed := make(chan error, 1)
	go func() {
		s.opMu.Lock()
		defer s.opMu.Unlock()
		id := b.ID()
		guard := stripelock.Lock(stripelock.Identity(id[:]))
		defer guard.Close()
		patches := append([]client.MapPatch{}, s.currentSystem.Load().patches...)
		for i := range patches {
			if patches[i].Bucket == client.ID(b.ID()) {
				patches[i].Entries = append([]client.RangeEntry{}, s.placement.Load().bucketEntries(client.ID(b.ID()))...)
				for j := range patches[i].Entries {
					patches[i].Entries[j].OwnerEpoch++
				}
			}
		}
		image, err := buildPlacement(patches)
		if err == nil {
			s.placement.Store(image)
			s.dirtyVolumeAuthority()
		}
		changed <- err
	}()
	select {
	case err := <-changed:
		t.Fatal("map changed while old-scope publisher active", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	awaitParallel(t, first)
	awaitParallel(t, changed)
	s.opMu.RLock()
	ready := s.parallelMutationReady(b, p, volume.ObjectID{130})
	s.opMu.RUnlock()
	if ready {
		t.Fatal("stale authority proof admitted new map")
	}
	// Foreground admission cannot stage a whole authority plan. Explicit
	// administration/recovery publishes that proof before new writes resume.
	opts := parallelOpts()
	if _, err := b.Put(context.Background(), p, volume.ObjectID{130}, []byte("new epoch"), opts); statusOf(err) != 503 {
		t.Fatal("stale header admitted normal write", err)
	}
	if err := s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(context.Background(), p, volume.ObjectID{130}, []byte("new epoch"), opts); err != nil {
		t.Fatal(err)
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelInvalidUsageNeverScansUnderActiveVolumeHandle(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		first <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("publisher did not start")
	}
	b.usage.mu.Lock()
	b.usage.valid = false
	b.usage.mu.Unlock()
	stats := make(chan error, 1)
	go func() { _, err := b.logicalUsage(); stats <- err }()
	select {
	case err := <-stats:
		if statusOf(err) != 503 {
			t.Fatal("unknown usage must be explicit", err)
		}
	case <-time.After(time.Second):
		t.Fatal("usage scan inverted Volume and bucket locks")
	}
	release()
	awaitParallel(t, first)
	if _, err := b.Put(context.Background(), p, volume.ObjectID{130}, []byte("second"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if used, err := b.logicalUsage(); err != nil || used != 8+5+6 {
		t.Fatal("cold reconstruction lost committed bytes", used, err)
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelAmbiguousPhysicalPlanRemainsConservativeUntilExactObserver(t *testing.T) {
	s, b, _, va, _ := parallelAdmissionFixture(t, true, "physical", 128<<10)
	p := quotaPrincipal(t, s)
	actual := s.quotaAdmission(va, client.ID(va.Identity().VolumeID))
	if err := va.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		protected, err := actual(change)
		if err == nil {
			return 0, errors.Join(volume.ErrRecovery, volume.ErrFull)
		}
		return protected, err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(context.Background(), p, volume.ObjectID{2}, bytes.Repeat([]byte{'x'}, 80<<10), parallelOpts()); err == nil {
		t.Fatal("ambiguous failure ignored")
	}
	b.usage.mu.Lock()
	active, reserved := b.usage.activeAdmissions, b.usage.reservedGrowth
	b.usage.mu.Unlock()
	s.parallelQuota.mu.Lock()
	slots, held, quarantined := len(s.parallelQuota.slots), s.parallelQuota.physical[b.ID()], len(s.parallelQuota.quarantine)
	s.parallelQuota.mu.Unlock()
	if active != 0 || reserved != 0 || slots != 0 || held < 80<<10 || quarantined != 1 {
		t.Fatal("ambiguous state was treated as free capacity", active, reserved, slots, held, quarantined)
	}
	// A verified accounting publication replaces the uncertain charge. In real
	// backend failures SetAdmission itself is fenced until storage is recovered.
	id := va.Identity().VolumeID
	if err := va.SetAdmission(actual, func(usage volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(id, usage) }); err != nil {
		t.Fatal(err)
	}
	assertParallelReservationsEmpty(t, s, b)
	if _, err := b.Put(context.Background(), p, volume.ObjectID{2}, bytes.Repeat([]byte{'x'}, 80<<10), parallelOpts()); err != nil {
		t.Fatal("verified recovery kept stale reservation", err)
	}
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelAdmissionUnpinnedCohortUsesScopedPublication(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	s.opMu.Lock()
	patches := append([]client.MapPatch{}, s.currentSystem.Load().patches...)
	for i := range patches {
		if patches[i].Bucket == client.ID(b.ID()) {
			entries := append([]client.RangeEntry{}, s.placement.Load().bucketEntries(client.ID(b.ID()))...)
			for j := range entries {
				entries[j].Locations = append([]client.Location{}, entries[j].Locations...)
				entries[j].Locations[0].Volume = client.ID{}
			}
			patches[i].Entries = entries
		}
	}
	image, err := buildPlacement(patches)
	if err == nil {
		s.placement.Store(image)
		s.dirtyVolumeAuthority()
	}
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	s.opMu.RLock()
	ready := s.parallelMutationReady(b, p, volume.ObjectID{2})
	s.opMu.RUnlock()
	if ready {
		t.Fatal("absent/unknown physical lookup admitted parallel fast path")
	}
	// Real control publication installs ownership before admitting clients.
	// This fixture edits the placement directly, so perform that admin step
	// explicitly. Cold logical reconstruction now runs outside admission.
	s.opMu.Lock()
	err = s.refreshQuotaProtectionLocked()
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	waitLivenessUsage(t, s, b, 8)
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(context.Background(), p, volume.ObjectID{2}, 0x0102, 0, 5, gate, nil, parallelOpts())
		done <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("scoped publication never reached payload")
	}
	if !s.opMu.TryLock() {
		t.Fatal("multi-cohort publication retained node-wide admission")
	}
	s.opMu.Unlock()
	release()
	awaitParallel(t, done)
	assertParallelReservationsEmpty(t, s, b)
}

func TestParallelQuotaRecoveryDominatesExpectedFailureCodes(t *testing.T) {
	for _, err := range []error{volume.ErrPrecondition, volume.ErrFull, volume.ErrRange, volume.ErrNotFound, nil} {
		if mutationQuotaAmbiguous(err) {
			t.Fatalf("ordinary abort classified ambiguous: %v", err)
		}
	}
	for _, err := range []error{volume.ErrRecovery, errors.Join(volume.ErrRecovery, volume.ErrFull), errors.Join(volume.ErrRecovery, volume.ErrPrecondition), io.ErrUnexpectedEOF} {
		if !mutationQuotaAmbiguous(err) {
			t.Fatalf("uncertain publication donated quota: %v", err)
		}
	}
}

func TestParallelQuotaLogicalPublicationSurvivesLaterPhysicalCleanupFailure(t *testing.T) {
	// A successful DELETE can be followed by a failed tombstone-reclamation
	// transaction. Its logical result is known, even if the later physical plan
	// is ambiguous. Exercise the independent settlement outcomes directly.
	s := &Server{}
	b := &Bucket{server: s}
	b.usage.valid = true
	b.usage.bytes = 20
	b.usage.activeTickets = 1
	device := volume.ID{1}
	bucket := volume.ID{2}
	ticket := &mutationQuotaTicket{tag: 1, bucket: b, volume: device, physical: map[volume.ID]uint64{bucket: 100}}
	s.parallelQuota.slots = map[uint64]*mutationQuotaTicket{1: ticket}
	s.parallelQuota.physical = map[volume.ID]uint64{bucket: 100}
	s.finishMutationQuota(ticket, 10, 0, false, nil, errors.Join(volume.ErrRecovery, volume.ErrFull))
	if b.usage.bytes != 10 || b.usage.activeTickets != 0 {
		t.Fatal("later cleanup lost known logical publication", b.usage.bytes, b.usage.activeTickets)
	}
	if len(s.parallelQuota.slots) != 0 || s.parallelQuota.physical[bucket] != 100 || len(s.parallelQuota.quarantine) != 1 {
		t.Fatal("uncertain cleanup donated physical quota")
	}
}

func TestParallelAdmissionFixtureRequiresInheritedLogicalProof(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	ids := []volume.ObjectID{{2}, volume.ObjectID(client.ObjectReferenceRootID())}
	s.opMu.Lock()
	for _, id := range ids {
		if !s.parallelMutationCandidate(b, p, id) {
			s.opMu.Unlock()
			t.Fatal("missing positive eligibility control")
		}
	}
	b.mu.Lock()
	before := b.description
	linked := before
	linked.ClonePeers = []BucketClonePeer{{}}
	b.setDescription(linked)
	b.mu.Unlock()
	eligible := false
	for _, id := range ids {
		eligible = eligible || s.parallelMutationCandidate(b, p, id)
	}
	b.mu.Lock()
	b.setDescription(before)
	b.mu.Unlock()
	s.opMu.Unlock()
	if eligible {
		t.Fatal("linked COW bucket assumed local metadata equals inherited logical usage")
	}
}

// These tests isolate cross-volume quota admission from intended hash-stripe
// collisions. Prefix still picks the same range; low words distribute keys.
func quotaSpreadID(prefix byte) volume.ObjectID {
	id := volume.ObjectID{prefix}
	id[31] = prefix
	return id
}
func quotaStripeOptions(bucket volume.ID, id volume.ObjectID) volume.Options {
	opts := volume.Options{Accepted: true, RequestID: volume.ID{0x71}}
	binary.BigEndian.PutUint16(opts.RequestID[14:], uint16(stripelock.Object(bucket, id)))
	return opts
}

// Legacy readiness fixtures explicitly prepare scalar proofs during test setup.
// Production admission has no eligibility switch or exclusive-lock fallback.
type exclusiveMutationKey struct{}

func (s *Server) parallelMutationCandidate(b *Bucket, p principal, id volume.ObjectID) bool {
	if p.cowInternal || s.controller == nil || s.control == nil || s.replicas == nil || b.underMaintenance() {
		return false
	}
	d := b.storageDescription()
	// Ordinary inherited logical bytes require the exclusive COW proof. The
	// private unlimited reference root has no inherited contents or logical cap.
	if (len(d.ClonePeers) != 0 && !parallelReferenceCoordination(b, p, id)) || d.DesiredPolicy != nil || d.State != BucketActive || d.Policy.PlacementMode == "everywhere" {
		return false
	}
	entry, ok := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
	return ok && entry.State == 0 && len(entry.Locations) == 1 && entry.Locations[0].Role == 0 && entry.Locations[0].Node == s.control.ledger.node
}

// Caller holds shared admission: publication of a changed map, authority plan,
// hooks or policy requires exclusive admission. This check does no Volume I/O.
func (s *Server) parallelMutationReady(b *Bucket, p principal, id volume.ObjectID) bool {
	return s.parallelMutationReadyProof(b, p, id, b.membershipProof(b.storageDescription(), volume.Key{Bucket: b.ID(), Object: id}, volume.ID{}))
}
func (s *Server) parallelMutationReadyProof(b *Bucket, p principal, id volume.ObjectID, proof *cohortMembershipProof) bool {
	if !s.parallelMutationCandidate(b, p, id) {
		return false
	}
	a := s.authority
	if a == nil || a.wanted == nil || a.wantedRevision != a.revision.Load() || s.authorityPending(b.ID(), id) {
		return false
	}
	d := b.storageDescription()
	entry, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
	device := volume.ID(entry.Locations[0].Volume)
	if device == (volume.ID{}) {
		if len(proof.volumes) == 1 {
			device = proof.volumes[0].Identity().VolumeID
		} else if len(proof.possible) == 1 {
			device = proof.possible[0].Identity().VolumeID
		} else {
			return false
		}
	}
	s.mu.RLock()
	m := s.volumes[device.String()]
	s.mu.RUnlock()
	if m == nil || !s.quotaVolumeHooked(device, m.store) || !m.store.AccountingReady() {
		return false
	}
	image := s.quotaPolicies.Load()
	if image == nil {
		return false
	}
	if parallelUsageUnbounded(b, p, id) {
		return true
	}
	if d.PrefixOwnerID != "" && !s.parallelUserQuotaReady(d.PrefixOwnerID) {
		return false
	}
	u := &b.usage
	if !u.mu.TryLock() {
		return false
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	return u.valid && u.placement == placement && u.generation == revision && u.replicaProofValid && u.replicaProofSequence == s.replicas.sequence.Load() && u.replicaProofPlacement == placement && u.replicaProofRevision == d.Revision
}

// Called only under exclusive admission. A cold usage measurement sees no
// parallel publishers. Primary prepares increment sequence under exclusive
// admission; map changes invalidate the zero-pending proof as well. Followers
// cannot introduce primary growth without a placement publication.
func (s *Server) prepareParallelMutation(b *Bucket, p principal, id volume.ObjectID) error {
	if !s.parallelMutationCandidate(b, p, id) || parallelUsageUnbounded(b, p, id) {
		return nil
	}
	if owner := b.storageDescription().PrefixOwnerID; owner != "" {
		members, _, err := s.parallelUserQuotaMembers(owner)
		if err != nil {
			return err
		}
		for _, member := range members {
			if err := s.prepareParallelUsageProof(member); err != nil {
				return err
			}
		}
		return nil
	}
	return s.prepareParallelUsageProof(b)
}

func (s *Server) prepareParallelUsageProof(b *Bucket) error {
	if b.storageDescription().PrefixOwnerID != "" {
		if _, err := b.observedCOWLogicalUsage(); err != nil {
			return err
		}
	} else if _, err := b.observedLogicalUsage(); err != nil {
		return err
	}
	growth, err := s.pendingReplicaGrowth(b.ID())
	if err != nil {
		return err
	}
	u := &b.usage
	if !u.mu.TryLock() {
		return fail(503, "bucket logical usage is busy")
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	u.replicaProofSequence = s.replicas.sequence.Load()
	u.replicaProofPlacement, u.replicaProofRevision = placement, revision
	u.replicaProofValid = growth == 0
	return nil
}

// Shared callers must never run the all-volume refresh or authority planner.
// Any stale proof restarts before payload consumption under exclusive admission.
func parallelForcedExclusive(ctx context.Context) bool {
	forced, _ := ctx.Value(exclusiveMutationKey{}).(bool)
	return forced
}
