// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func unboundLivenessFixture(t *testing.T, limit uint64) (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume) {
	t.Helper()
	s, a, b, va, vb := parallelAdmissionFixture(t, false, "logical", limit)
	s.opMu.Lock()
	patches := append([]client.MapPatch(nil), s.currentSystem.Load().patches...)
	for i := range patches {
		patches[i].Entries = append([]client.RangeEntry(nil), s.placement.Load().bucketEntries(patches[i].Bucket)...)
		if patches[i].Bucket != client.ID(a.ID()) {
			continue
		}
		entries := append([]client.RangeEntry(nil), s.placement.Load().bucketEntries(client.ID(a.ID()))...)
		for j := range entries {
			entries[j].Locations = append([]client.Location(nil), entries[j].Locations...)
			entries[j].Locations[0].Volume = client.ID{}
		}
		patches[i].Entries = entries
	}
	image, err := buildPlacement(patches)
	if err == nil {
		s.placement.Store(image)
		s.dirtyVolumeAuthority()
		err = s.refreshQuotaProtectionLocked()
	}
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	s.opMu.Lock()
	err = s.prepareParallelMutation(b, quotaPrincipal(t, s), volume.ObjectID{130})
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	a.usage.mu.Lock()
	a.usage.valid = false
	a.usage.mu.Unlock()
	return s, a, b, va, vb
}

func livenessUsageBody(s *Server, b *Bucket) []byte {
	e := client.Encoder{}
	e.U16(2)
	e.ID(client.ID(b.ID()))
	e.ID(client.ID{})
	e.Text("")
	stamp := inventoryStamp(s.placement.Load().bucketEntries(client.ID(b.ID())), s.control.ledger.node)
	e.B = append(e.B, stamp[:]...)
	return e.B
}

func waitLivenessUsage(t *testing.T, s *Server, b *Bucket, expected uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := s.receiveBucketUsage(context.Background(), livenessUsageBody(s, b), s.control.ledger.node)
		if err == nil {
			d := client.Decoder{B: raw}
			if n := d.U64(); n != expected || d.Done() != nil {
				t.Fatalf("usage = %d, expected %d", n, expected)
			}
			return
		}
		if statusOf(err) != 503 {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("coalesced legacy bootstrap never made usage available")
}

func TestStorageLivenessUnboundUsageBootstrapAndFiniteQuota(t *testing.T) {
	s, a, b, va, _ := unboundLivenessFixture(t, 12)
	// The census must run outside admission and have cancellable lock waits.
	h, err := va.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	done := make(chan error, 1)
	go func() {
		_, err := s.receiveBucketUsage(context.Background(), livenessUsageBody(s, a), s.control.ledger.node)
		done <- err
	}()
	select {
	case err = <-done:
		if statusOf(err) != 503 {
			t.Fatal("cold usage must be unknown", err)
		}
	case <-time.After(time.Second):
		t.Fatal("normal usage waited for full scan")
	}
	independent := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{130}, []byte("ok"), parallelOpts())
		independent <- err
	}()
	awaitParallel(t, independent)
	// Once the bucket-local census finishes, the exact scalar admits growth.
	h.Close()
	waitLivenessUsage(t, s, a, 4)
	if _, err = a.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{3}, []byte("allowed"), parallelOpts()); err != nil {
		t.Fatal("finite write after bootstrap", err)
	}
	if _, err = a.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{4}, []byte("too large"), parallelOpts()); !errors.Is(err, volume.ErrFull) {
		t.Fatal("finite quota bypass", err)
	}
	waitLivenessUsage(t, s, a, 11)
}

func TestStorageLivenessCanceledUsageAndColdUnlimitedStatFSDoNotScan(t *testing.T) {
	s, a, _, va, vb := unboundLivenessFixture(t, 0)
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.receiveBucketUsage(ctx, livenessUsageBody(s, a), s.control.ledger.node); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(a.ID()))
	raw, err := s.executeBucketStatFS(context.Background(), client.Message{Body: e.B}, quotaPrincipal(t, s))
	if err != nil || len(raw) == 0 {
		t.Fatal(err)
	}
	a.usage.mu.Lock()
	scheduled, valid, used := a.usage.backgroundScheduled, a.usage.valid, a.usage.bytes
	a.usage.mu.Unlock()
	if scheduled || !valid || used != 4 {
		t.Fatal("exact zero-candidate proof did not preserve logical usage without a census", scheduled, valid, used)
	}
	if testStorageReadOps(va.IOStats()) != testStorageReadOps(beforeA) || testStorageReadOps(vb.IOStats()) != testStorageReadOps(beforeB) {
		t.Fatal("capacity probe performed object IO")
	}
}

func TestStorageLivenessCanceledCensusVolumeWait(t *testing.T) {
	_, a, _, va, _ := unboundLivenessFixture(t, 128)
	h, err := va.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := a.scanLogicalObjectUsageContext(ctx); done <- err }()
	cancel()
	select {
	case err = <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("census context did not cancel volume lock wait")
	}
}

func TestStorageLivenessUnknownReplicaAndRecoveryNeverInventZero(t *testing.T) {
	for _, state := range []uint8{0, 4, 5} {
		t.Run(string(rune('0'+state)), func(t *testing.T) {
			s, a, _, va, vb := parallelAdmissionFixture(t, false, "logical", 128)
			s.opMu.Lock()
			patches := append([]client.MapPatch(nil), s.currentSystem.Load().patches...)
			for i := range patches {
				patches[i].Entries = append([]client.RangeEntry(nil), s.placement.Load().bucketEntries(patches[i].Bucket)...)
				if patches[i].Bucket != client.ID(a.ID()) {
					continue
				}
				for j := range patches[i].Entries {
					e := &patches[i].Entries[j]
					e.State = state
					if state == 0 {
						e.Locations = append(append([]client.Location(nil), e.Locations...), client.Location{Node: s.control.ledger.node, Volume: client.ID{98}, Role: 1})
					}
				}
			}
			image, err := buildPlacement(patches)
			if err == nil {
				s.placement.Store(image)
			}
			s.opMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			a.usage.mu.Lock()
			a.usage.invalidate()
			a.usage.mu.Unlock()
			beforeA, beforeB := va.IOStats(), vb.IOStats()
			raw, err := s.receiveBucketUsage(context.Background(), livenessUsageBody(s, a), s.control.ledger.node)
			if err == nil || len(raw) != 0 {
				t.Fatal("unknown ownership fabricated successful usage", raw, err)
			}
			a.usage.mu.Lock()
			scheduled := a.usage.backgroundScheduled
			a.usage.mu.Unlock()
			if scheduled {
				t.Fatal("unproven replica/recovery ownership scheduled a census")
			}
			if testStorageReadOps(va.IOStats()) != testStorageReadOps(beforeA) || testStorageReadOps(vb.IOStats()) != testStorageReadOps(beforeB) {
				t.Fatal("unknown ownership scanned objects")
			}
		})
	}
}

func TestDashboardUnboundDuplicateTotalsRemainUnknownUntilLogicalProof(t *testing.T) {
	id, node := client.NewRequestID(), client.NewRequestID()
	patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node}}}}, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://node:7419"}}}}
	placement, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	image := dashboardBucketUsage{controller: true, local: node, placement: placement, values: map[client.ID]map[client.ID]client.BucketStats{node: {id: {ID: id, LogicalBytes: 8}}}}
	d := BucketDescription{ID: id.String(), Policy: DefaultBucketPolicy()}
	if _, err = image.used(d); err == nil {
		t.Fatal("possibly duplicated physical logical counters became exact")
	}
	image.localLogical = map[client.ID]uint64{id: 4}
	if n, err := image.used(d); err != nil || n != 4 {
		t.Fatal("deduplicated scalar not used", n, err)
	}
}

func waitLivenessBootstrap(t *testing.T, b *Bucket, active bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b.usage.mu.Lock()
		running, scheduled := b.usage.bootstrapActive, b.usage.backgroundScheduled
		b.usage.mu.Unlock()
		if active && running || !active && !scheduled {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("bootstrap did not reach expected lifecycle state", active)
}

func TestStorageLivenessConcurrentAttachRejectsStaleCensus(t *testing.T) {
	s, a, _, va, vb := unboundLivenessFixture(t, 128)
	addLivenessAmbiguousZeroRecord(t, a, vb)
	// Prepare an attachable native file with pre-existing records. The public
	// AddVolume path must not wait on a different busy volume during hook setup.
	late, err := volume.New(filepath.Join(s.volumesDir, "late-census"), 4<<20, volume.HDD)
	if err != nil {
		t.Fatal(err)
	}
	lh, err := late.Open(true)
	if err != nil {
		late.Close()
		t.Fatal(err)
	}
	_, err = lh.Put(volume.Key{Bucket: a.ID(), Object: volume.ObjectID{}}, []byte("newdisk"), volume.Options{})
	lh.Close()
	if closeErr := late.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	h, err := va.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err = s.receiveBucketUsage(context.Background(), livenessUsageBody(s, a), s.control.ledger.node); statusOf(err) != 503 {
		t.Fatal(err)
	}
	a.usage.mu.Lock()
	a.scheduleLogicalUsageBootstrapLocked()
	a.usage.mu.Unlock()
	waitLivenessBootstrap(t, a, true)
	attached := make(chan error, 1)
	go func() {
		_, err := s.AddVolume(newID(), AddVolumeRequest{Name: "late-census", Class: "hdd", SizeBytes: 4 << 20})
		attached <- err
	}()
	select {
	case err = <-attached:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("attach waited for an unrelated old volume")
	}
	h.Close()
	waitLivenessBootstrap(t, a, false)
	a.usage.mu.Lock()
	valid := a.usage.valid
	a.usage.mu.Unlock()
	if valid {
		t.Fatal("topology changed while census was active but stale scalar was published")
	}
	waitLivenessUsage(t, s, a, 11)
}

func TestStorageLivenessBootstrapSurvivesUnrelatedWritesOnSameVolume(t *testing.T) {
	s, a, b, va, vb := unboundLivenessFixture(t, 16<<30)
	addLivenessAmbiguousZeroRecord(t, a, vb)
	s.opMu.Lock()
	patches := append([]client.MapPatch(nil), s.currentSystem.Load().patches...)
	for i := range patches {
		patches[i].Entries = append([]client.RangeEntry(nil), s.placement.Load().bucketEntries(patches[i].Bucket)...)
		if patches[i].Bucket == client.ID(b.ID()) {
			for j := range patches[i].Entries {
				patches[i].Entries[j].Locations = append([]client.Location(nil), patches[i].Entries[j].Locations...)
				patches[i].Entries[j].Locations[0].Volume = client.ID(va.Identity().VolumeID)
			}
		}
	}
	image, err := buildPlacement(patches)
	if err == nil {
		s.placement.Store(image)
		b.mu.Lock()
		d := b.description
		d.LocalVolumes = []string{va.Identity().VolumeID.String()}
		b.setDescription(d)
		b.mu.Unlock()
		s.dirtyVolumeAuthority()
		err = s.refreshQuotaProtectionLocked()
	}
	s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	p := quotaPrincipal(t, s)
	if _, err = b.Put(context.Background(), p, volume.ObjectID{129}, []byte("writer"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	h, err := va.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1024; i++ {
		key := volume.Key{Bucket: a.ID(), Object: volume.ObjectID{2, byte(i >> 8), byte(i)}}
		if _, err = h.Put(key, []byte{1}, volume.Options{Accepted: true}); err != nil {
			h.Close()
			t.Fatal(err)
		}
	}
	h.Close()
	a.usage.mu.Lock()
	a.usage.invalidate()
	a.usage.mu.Unlock()
	h, err = va.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err = s.receiveBucketUsage(context.Background(), livenessUsageBody(s, a), s.control.ledger.node); statusOf(err) != 503 {
		t.Fatal(err)
	}
	a.usage.mu.Lock()
	a.scheduleLogicalUsageBootstrapLocked()
	a.usage.mu.Unlock()
	waitLivenessBootstrap(t, a, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrote := make(chan error, 1)
	var writes atomic.Uint64
	go func() {
		for ctx.Err() == nil {
			if _, err := b.Put(ctx, p, volume.ObjectID{129}, []byte("writer"), parallelOpts()); err != nil {
				if ctx.Err() == nil {
					wrote <- err
					return
				}
				break
			}
			writes.Add(1)
			time.Sleep(time.Millisecond)
		}
		wrote <- nil
	}()
	h.Close()
	waitLivenessUsage(t, s, a, 1028)
	if writes.Load() == 0 {
		t.Fatal("independent bucket made no progress during census")
	}
	cancel()
	if err = <-wrote; err != nil {
		t.Fatal(err)
	}
}

func TestStorageLivenessMissingPinnedOwnerIsUnknownForBothAccountingModes(t *testing.T) {
	for _, accounting := range []string{"logical", "physical"} {
		t.Run(accounting, func(t *testing.T) {
			s, a, _, _, _ := parallelAdmissionFixture(t, false, "logical", 128)
			s.opMu.Lock()
			patches := append([]client.MapPatch(nil), s.currentSystem.Load().patches...)
			for i := range patches {
				patches[i].Entries = append([]client.RangeEntry(nil), s.placement.Load().bucketEntries(patches[i].Bucket)...)
				if patches[i].Bucket != client.ID(a.ID()) {
					continue
				}
				for j := range patches[i].Entries {
					patches[i].Entries[j].Locations = append([]client.Location(nil), patches[i].Entries[j].Locations...)
					patches[i].Entries[j].Locations[0].Volume = client.ID{99}
				}
			}
			image, err := buildPlacement(patches)
			if err == nil {
				s.placement.Store(image)
				err = s.refreshQuotaProtectionLocked()
			}
			s.opMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			a.usage.mu.Lock()
			a.usage.invalidate()
			a.usage.mu.Unlock()
			e := client.Encoder{}
			if accounting == "physical" {
				e.U16(3)
			} else {
				e.U16(2)
			}
			e.ID(client.ID(a.ID()))
			e.ID(client.ID{})
			e.Text("")
			stampNode := s.control.ledger.node
			if accounting == "physical" {
				stampNode = client.ID{}
			}
			stamp := inventoryStamp(s.placement.Load().bucketEntries(client.ID(a.ID())), stampNode)
			e.B = append(e.B, stamp[:]...)
			if accounting == "physical" {
				e.U8(1)
			}
			raw, err := s.receiveBucketUsage(context.Background(), e.B, s.control.ledger.node)
			if statusOf(err) != 503 || len(raw) != 0 {
				t.Fatal("missing owner was counted as an empty bucket", raw, err)
			}
		})
	}
}

func TestStorageLivenessColdReplicatedFiniteQuotaBootstraps(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "replica-census", "hdd", 8<<20)
	addTestVolume(t, target.node, "replica-census", "hdd", 8<<20)
	deadline := time.Now().Add(10 * time.Second)
	for {
		destinations, _ := source.node.scopes.destinations(BucketDescription{Policy: DefaultBucketPolicy()})
		if len(destinations) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing replica destinations")
		}
		time.Sleep(10 * time.Millisecond)
	}
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	id := client.NewRequestID()
	e := client.Encoder{}
	e.U16(1)
	e.ID(id)
	e.Text("cold-finite-replicas")
	e.ID(client.ID(group))
	e.U8(0)
	e.U64(0)
	e.Bool(false)
	e.U64(12)
	e.U32(540)
	if _, status, reply := adminBucketMessage(t, source.node, client.BucketCreateInGroup, e.B); status != 201 {
		t.Fatal(status, reply)
	}
	entry, ok := source.node.placement.Load().lookup(id, client.ObjectID{})
	if !ok || len(entry.Locations) != 2 {
		t.Fatal("replica map missing", entry)
	}
	primary := source.node
	if entry.Locations[0].Node == target.node.control.ledger.node {
		primary = target.node
	}
	b, err := primary.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	// A new cold empty replicated namespace also recovers without an admin scan.
	waitLivenessUsage(t, primary, b, 0)
	p := quotaPrincipal(t, primary)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	put := func(object volume.ObjectID, data []byte) error {
		opts := parallelOpts()
		for {
			_, err := b.Put(ctx, p, object, data, opts)
			if statusOf(err) != 503 {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	if err = put(volume.ObjectID{1}, []byte("seed")); err != nil {
		t.Fatal(err)
	}
	// Model loss of the volatile scalar across restart with durable replicas kept.
	b.usage.mu.Lock()
	b.usage.invalidate()
	b.usage.mu.Unlock()
	if _, err = primary.receiveBucketUsage(ctx, livenessUsageBody(primary, b), primary.control.ledger.node); statusOf(err) != 503 {
		t.Fatal("cold replica usage was fabricated", err)
	}
	waitLivenessUsage(t, primary, b, 4)
	if err = put(volume.ObjectID{2}, []byte("allowed")); err != nil {
		t.Fatal("finite replica write remained unavailable after census", err)
	}
	waitLivenessUsage(t, primary, b, 11)
	if err = put(volume.ObjectID{3}, []byte("too large")); !errors.Is(err, volume.ErrFull) {
		t.Fatal("replica quota bypass", err)
	}
}

func TestStorageLivenessAttachInvalidatesPreviouslyKnownLogicalUsage(t *testing.T) {
	s, a, _, _, _ := unboundLivenessFixture(t, 128)
	waitLivenessUsage(t, s, a, 4)
	late, err := volume.New(filepath.Join(s.volumesDir, "late-known"), 4<<20, volume.HDD)
	if err != nil {
		t.Fatal(err)
	}
	h, err := late.Open(true)
	if err != nil {
		late.Close()
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: a.ID(), Object: volume.ObjectID{}}, []byte("newdisk"), volume.Options{})
	h.Close()
	late.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.AddVolume(newID(), AddVolumeRequest{Name: "late-known", Class: "hdd", SizeBytes: 4 << 20}); err != nil {
		t.Fatal(err)
	}
	a.usage.mu.Lock()
	valid := a.usage.valid
	a.usage.mu.Unlock()
	if valid {
		t.Fatal("native attach left old finite-quota scalar valid")
	}
	waitLivenessUsage(t, s, a, 11)
}

func TestDashboardMissingPinnedVolumeDoesNotBecomeZero(t *testing.T) {
	id, node := client.NewRequestID(), client.NewRequestID()
	patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node, Volume: client.ID{99}}}}}, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://node:7419"}}}}
	placement, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	image := dashboardBucketUsage{controller: true, local: node, placement: placement, values: map[client.ID]map[client.ID]client.BucketStats{node: {id: {ID: id}}}, ownerVolumes: map[client.ID]map[client.ID]bool{node: {}}}
	for _, accounting := range []string{"logical", "physical"} {
		d := BucketDescription{ID: id.String(), Policy: DefaultBucketPolicy()}
		d.Policy.Limits.Accounting = accounting
		if _, err = image.used(d); err == nil {
			t.Fatal("missing disk telemetry fabricated empty bucket", accounting)
		}
	}
}

// A zero-byte ordinary record owns metadata, so two candidate volumes remain
// ambiguous even though their payload totals would happen to add up here.
func addLivenessAmbiguousZeroRecord(t *testing.T, b *Bucket, v *volume.Volume) {
	t.Helper()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{17}}, nil, volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	b.usage.mu.Lock()
	b.usage.invalidate()
	b.usage.mu.Unlock()
	if _, exact, err := b.pinnedLogicalUsageReady(); err != nil || exact {
		t.Fatal("fixture did not require a deduplicating census", exact, err)
	}
}
