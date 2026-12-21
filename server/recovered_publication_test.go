// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type recoveredPublicationIO struct {
	volume.VolumeIO
	pause            atomic.Bool
	reads, writes    atomic.Uint64
	entered, release chan struct{}
}

func (d *recoveredPublicationIO) ReadAt(p []byte, off int64) (int, error) {
	d.reads.Add(1)
	if d.pause.CompareAndSwap(true, false) {
		close(d.entered)
		<-d.release
	}
	return d.VolumeIO.ReadAt(p, off)
}
func (d *recoveredPublicationIO) WriteAt(p []byte, off int64) (int, error) {
	d.writes.Add(1)
	return d.VolumeIO.WriteAt(p, off)
}

func recoveredPublicationFixture(t *testing.T, foreign bool) (*Server, *systemView, *volume.Volume, *recoveredPublicationIO) {
	t.Helper()
	s, _, _ := controlAdmissionFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	s.configPath = filepath.Join(t.TempDir(), "node.yaml")
	s.cfg.ClusterID = (volume.ID{7}).String()
	s.cfg.AllowSubnets = []string{}
	s.recoveryVolumes = make(map[volume.ID]*stagedRecoveryVolume)
	s.authority = &volumeAuthorityState{records: make(map[volume.ID]volumeAuthorityRecord)}
	path := filepath.Join(t.TempDir(), "rescued.stqr")
	v, err := volume.New(path, 8<<20, volume.HDD)
	if err != nil {
		t.Fatal(err)
	}
	node := volume.ID{1}
	if foreign {
		node = volume.ID{2}
	}
	if err := v.Bind(volume.ID{7}, node); err != nil {
		t.Fatal(err)
	}
	id := v.Identity().VolumeID
	bucket := client.ID{15: 73}
	before := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{2}, Volume: client.ID(id), Class: uint8(volume.HDD)}}}
	after := before
	after.OwnerEpoch = 2
	after.Locations = []client.Location{{Node: client.ID{1}, Volume: client.ID(id), Class: uint8(volume.HDD)}}
	origin := volumeRecoveryOrigin{ID: [32]byte{8}, Complete: true, Target: client.ID{1}, Volumes: []client.ID{client.ID(id)}, Before: client.MapPatch{Bucket: bucket, Entries: []client.RangeEntry{before}}, After: after}
	view := &systemView{root: volume.ObjectID{9}}
	view.manifest.VolumeRecoveries = []volumeRecoveryOrigin{origin}
	if foreign {
		record := volumeAuthorityRecord{Schema: 1, Cluster: client.ID{7}, Node: client.ID(node), Volume: client.ID(id), Entries: []volumeAuthorityEntry{{Bucket: bucket, Entry: before, Cohort: []client.ID{client.ID(id)}, Active: true}}}
		if err := writeVolumeAuthority(v, record); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	dev, err := volume.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	io := &recoveredPublicationIO{VolumeIO: dev, entered: make(chan struct{}), release: make(chan struct{})}
	v, err = volume.Open(io, volume.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	config := VolumeConfig{ID: id.String(), Name: "rescued", Path: path, State: "recovery", RecoveryOnly: true, OriginNode: node.String(), Class: "hdd", SizeBytes: 8 << 20}
	s.cfg.RecoveryVolumes = []VolumeConfig{config}
	s.recoveryVolumes[id] = &stagedRecoveryVolume{config: config, store: v}
	if foreign {
		takeover := &volumeTakeover{Target: client.ID{1}, Origins: [][32]byte{origin.ID}, Volumes: []client.ID{client.ID(id)}}
		claim := controlClaim{Exclusion: &controlExclusion{Restore: takeover}}
		s.control.ledger.slot = &controlSlot{Claim: claim, Proposal: &controlProposal{Claim: claim, Image: [32]byte(view.root)}, Committed: client.Proof{RecordSequence: 1}}
	}
	t.Cleanup(func() { cancel(); s.workers.Wait(); v.Close() })
	return s, view, v, io
}

func TestRecoveredPublicationNativePreparationOutsideInventory(t *testing.T) {
	s, view, v, dev := recoveredPublicationFixture(t, true)
	dev.pause.Store(true)
	type result struct {
		draft *recoveredVolumePublication
		err   error
	}
	done := make(chan result, 1)
	go func() {
		s.opMu.Lock()
		p, err := s.prepareRecoveredVolumes(view)
		s.opMu.Unlock()
		done <- result{p, err}
	}()
	select {
	case <-dev.entered:
	case <-time.After(5 * time.Second):
		close(dev.release)
		t.Fatal("native preparation did not reach actual storage")
	}
	// This is the EXACT stripe activation used to own before entering native
	// authority reads/writes. It remains free while native preparation is paused.
	acquired := make(chan struct{})
	go func() { g := s.lockInventoryPublication(); g.Close(); close(acquired) }()
	select {
	case <-acquired:
	case <-time.After(5 * time.Second):
		close(dev.release)
		t.Fatal("native preparation retained inventory W")
	}
	close(dev.release)
	var out result
	select {
	case out = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("native authority preparation stalled")
	}
	var wait *authorityWait
	if !errors.As(out.err, &wait) {
		if out.draft != nil {
			out.draft.Close()
		}
		t.Fatal("expected actual authority checkpoint", out.err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := wait.wait(ctx); err != nil {
		t.Fatal(err)
	}
	s.opMu.Lock()
	p, err := s.prepareRecoveredVolumes(view)
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if s.volumes[v.Identity().VolumeID.String()] != nil {
		t.Fatal("prepare exposed drive")
	}
	reads, writes := dev.reads.Load(), dev.writes.Load()
	guard := stripelock.Lock(s.inventoryStripe())
	err = p.Publish(guard)
	guard.Close()
	if err != nil {
		t.Fatal(err)
	}
	if dev.reads.Load() != reads || dev.writes.Load() != writes {
		t.Fatal("RAM publication performed native I/O")
	}
	if s.volumes[v.Identity().VolumeID.String()] == nil {
		t.Fatal("inventory not published")
	}
}

func TestRecoveredPublicationGuardValidationAndStoreLifetime(t *testing.T) {
	s, view, v, dev := recoveredPublicationFixture(t, false)
	p, err := s.prepareRecoveredVolumes(view)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(nil); err == nil {
		p.Close()
		t.Fatal("unprotected inventory publication accepted")
	}
	if len(s.volumes) != 0 || len(s.recoveryVolumes) != 1 {
		p.Close()
		t.Fatal("failed guard validation changed inventory")
	}
	reads, writes := dev.reads.Load(), dev.writes.Load()
	// Preparation already saved the activation config. RAM publication must not
	// try another filesystem operation while holding inventory W.
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, []byte("x"), 0600); err != nil {
		p.Close()
		t.Fatal(err)
	}
	s.configPath = filepath.Join(blocked, "node.yaml")
	// The caller can hold the complete pool: publication must not reacquire
	// even an unrelated native object stripe beneath its inherited mask.
	var all stripelock.Set
	for i := 0; i < stripelock.Count; i++ {
		all.Add(stripelock.Index(i), true)
	}
	g := stripelock.Acquire(all)
	err = p.Publish(g)
	g.Close()
	if err != nil {
		p.Close()
		t.Fatal(err)
	}
	p.Close()
	if dev.reads.Load() != reads || dev.writes.Load() != writes {
		t.Fatal("publish/Close performed native I/O")
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal("metadata draft closed published store", err)
	}
	h.Close()
	if len(s.cfg.RecoveryVolumes) != 0 || len(s.cfg.Volumes) != 1 || !s.cfg.Volumes[0].RecoveryOnly {
		t.Fatal("config activation lost quarantine")
	}
}

func TestRecoveredPublicationPendingRestoreRetryAfterInventoryCut(t *testing.T) {
	s, view, v, _ := recoveredPublicationFixture(t, false)
	bucket := volume.ID{15: 73}
	b, err := NewBucket(bucket, "rescued-pending")
	if err != nil {
		t.Fatal(err)
	}
	b.server = s
	s.bucketsByID = map[volume.ID]*Bucket{bucket: b}
	image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, ToEnd: true, Addresses: []client.NodeAddress{{Node: client.ID{1}, Addresses: []string{"http://127.0.0.1:7419"}}}, Bucket: client.ID(bucket), Entries: []client.RangeEntry{view.manifest.VolumeRecoveries[0].After}}})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	key := volume.Key{Bucket: bucket, Object: volume.ObjectID{31: 75}}
	request := volume.ID{15: 76}
	binding := volume.ReplicaBinding{Epoch: 2, Sequence: 1, SetHash: [32]byte{1}}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.PrepareMutation(1, key, 0, 3, bytes.NewReader([]byte("new")), nil, volume.Options{RequestID: request}, binding)
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.prepareRecoveredVolumes(view)
	if err != nil {
		t.Fatal(err)
	}
	followup, err := s.control.prepareFollowupAdmission(controlClaim{GlobalBarrier: true})
	if err != nil {
		p.Close()
		t.Fatal(err)
	}
	g := s.lockInventoryPublication()
	if err := s.control.publishFollowupAdmission(followup, g); err != nil {
		g.Close()
		p.Close()
		t.Fatal(err)
	}
	err = p.Publish(g)
	g.Close()
	if err != nil {
		p.Close()
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.RestorePending(cancelled); !errors.Is(err, context.Canceled) {
		p.Close()
		t.Fatal("restore did not preserve cancellation", err)
	}
	// Also interrupt inside the real quota restoration phase, after native
	// pending records were read, by contending the bounded logical counter cut.
	b.usage.mu.Lock()
	interrupted := p.RestorePending(context.Background())
	b.usage.mu.Unlock()
	if statusOf(interrupted) != 503 {
		p.Close()
		t.Fatal("expected retryable interrupted quota publication", interrupted)
	}
	if !s.controlBusy(client.ID(bucket), s.controlClaimWrites) {
		p.Close()
		t.Fatal("failed pending restore dropped global follow-up fence")
	}
	p.Close()
	if s.pendingMutationGrowth(bucket) != 0 {
		t.Fatal("failed restore invented growth")
	}
	retry, err := s.prepareRecoveredVolumes(view)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	if retry.additions || len(retry.entries) != 1 || retry.entries[0].store != v {
		t.Fatal("retry omitted already-published recovery store")
	}
	g = s.lockInventoryPublication()
	err = retry.Publish(g)
	g.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := retry.RestorePending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.pendingMutationGrowth(bucket); got != 3 {
		t.Fatal("accepted pending growth lost on retry", got)
	}
	if err := retry.RestorePending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.pendingMutationGrowth(bucket); got != 3 {
		t.Fatal("repeated restore double-counted", got)
	}
	s.control.clearFollowupAdmission(followup)
	if s.controlBusy(client.ID(bucket), s.controlClaimWrites) {
		t.Fatal("successful restored quota cut left global fence")
	}
	h, err = v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.AbortReplica(request, binding)
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !s.finishPendingMutationQuota(request, key, volume.Info{}, volume.ErrPrecondition) {
		t.Fatal("pending ticket was not retained")
	}
}

func TestRecoveredPublicationEmptyPlanDoesNotScanAllVolumes(t *testing.T) {
	s, _, v, dev := recoveredPublicationFixture(t, false)
	p, err := s.prepareRecoveredVolumes(&systemView{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	reads := dev.reads.Load()
	if err := p.Publish(nil); err != nil {
		t.Fatal(err)
	}
	if err := p.RestorePending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if dev.reads.Load() != reads {
		t.Fatal("empty recovery draft scanned unrelated devices")
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
}

func TestRecoveredPublicationMetadataBudget(t *testing.T) {
	s, view, v, dev := recoveredPublicationFixture(t, false)
	s.cfg.Peers = make([]PeerConfig, 1024)
	s.memoryBudgetPool().SetLimit(64 << 10)
	reads, writes := dev.reads.Load(), dev.writes.Load()
	draft, err := s.prepareRecoveredVolumes(view)
	if draft != nil {
		draft.Close()
	}
	if statusOf(err) != 503 {
		t.Fatal("config descriptor copies exceeded shared metadata budget", err)
	}
	if len(s.volumes) != 0 || len(s.recoveryVolumes) != 1 {
		t.Fatal("memory rejection changed inventory")
	}
	if dev.reads.Load() != reads || dev.writes.Load() != writes {
		t.Fatal("memory rejection performed native I/O")
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal("memory rejection closed staged store", err)
	}
	h.Close()
}
