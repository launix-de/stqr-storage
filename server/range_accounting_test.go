// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestRangeAccountingObservationSeedsExistingTransferRecords(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	r.server.cfg.Node.ID = r.node.String()
	r.server.controller = &clusterController{}
	if err := r.server.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	left, _, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	p := rangePlan{Before: patch, Moving: left}
	before := v.IOStats()
	seed, err := observeRangeAccounting(v, p, true)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(seed.token)
	if !seed.needed {
		t.Fatal("nonempty unknown child was invented")
	}
	after := v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) {
		t.Fatal("observation scanned storage", before, after)
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := p.scanObjects(h, nil, 128)
	if err != nil {
		h.Close()
		t.Fatal(err)
	}
	for _, record := range rows {
		row, e := h.AccountingForObject(record.Key)
		if e != nil {
			h.Close()
			t.Fatal(e)
		}
		seed.add(row)
	}
	h.Close()
	if err = v.SeedAccountingRange(seed.token, seed.totals); err != nil {
		t.Fatal(err)
	}
	totals, known, err := v.QueryAccountingRange(seed.token.Range)
	if err != nil || !known || totals.Ordinary.Objects != 1 || totals.Ordinary.Logical != 8 || totals.Ordinary.ReplicaRecords != 0 {
		t.Fatal(totals, known, err)
	}
	// A preexisting exact baseline must never be replaced with partial transfer
	// accounting, including its retained replica metadata.
	again, err := observeRangeAccounting(v, p, true)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(again.token)
	if again.needed {
		t.Fatal("recounted a known child")
	}
}

func TestRangeAccountingUnknownTargetFailsClosedWithoutScan(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	r.server.cfg.Node.ID = r.node.String()
	r.server.controller = &clusterController{}
	if err := r.server.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	left, _, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	if _, err = observeRangeAccounting(v, rangePlan{Before: patch, Moving: left}, false); statusOf(err) != 503 {
		t.Fatal("unknown target invented empty accounting", err)
	}
	if testStorageReadOps(before) != testStorageReadOps(v.IOStats()) {
		t.Fatal("unknown target scanned storage")
	}
}

func TestRangeAccountingUnknownChildNeverDropsTerminalReplicaMetadata(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	r.server.cfg.Node.ID = r.node.String()
	r.server.controller = &clusterController{}
	if err := r.server.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	record := volume.ReplicaRecord{State: volume.ReplicaAborted, AbortStatus: 507, Binding: volume.ReplicaBinding{Epoch: 1, Sequence: 4, SetHash: [32]byte{1}}, Request: volume.RequestRecord{ID: volume.ID{77}, Key: volume.Key{Bucket: volume.ID(patch.Bucket), Object: volume.ObjectID{1}}, Fingerprint: [32]byte{5}}}
	err = h.RestoreReplicaAbort(record, volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	left, _, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	if _, err = observeRangeAccounting(v, rangePlan{Before: patch, Moving: left}, true); statusOf(err) != 503 {
		t.Fatal("terminal metadata was silently omitted", err)
	}
	if testStorageReadOps(before) != testStorageReadOps(v.IOStats()) {
		t.Fatal("terminal metadata caused a census")
	}
}

func TestRangeAccountingCapacityRefusalKeepsIncompleteChildUnknown(t *testing.T) {
	testRangeAccountingCapacityRefusal(t, false)
}
func TestRangeAccountingCancelledTransferDoesNotSeedPartialCounters(t *testing.T) {
	testRangeAccountingCapacityRefusal(t, true)
}
func testRangeAccountingCapacityRefusal(t *testing.T, cancelDuringImport bool) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "accounting-source", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "accounting-skew")
	for i := byte(1); i <= 140; i++ {
		if _, err := b.Put(context.Background(), userPrincipal(t, source.node), volume.ObjectID{0x10, i}, bytes.Repeat([]byte{i}, 1<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	dst := addReplicaDataVolume(t, target.node, "accounting-target", "hdd", 16<<20)
	awaitReplicaDestinations(t, source.node, 2)
	awaitReplicaDestinations(t, target.node, 2)
	plan, ok := publishedPressure(t, source, target, b, volume.ObjectID{0x10, 1}, 1<<20)
	if !ok || plan.Moving.PrefixBits == 0 {
		t.Fatal("missing pressure split")
	}
	var err error
	r := source.node.scopes
	if err = r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err = r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
		t.Fatal(err)
	}
	// Refuse the second actual import through the normal volume admission
	// contract. This happens after source enumeration/transfer has begun.
	var imports atomic.Int32
	err = dst.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		if imports.Add(1) > 1 {
			if cancelDuringImport {
				cancel()
			}
			return 0, volume.ErrFull
		}
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.preparePlacementDiff(ctx, plan)
	if err == nil || !cancelDuringImport && statusOf(err) != 507 {
		t.Fatal("failed transfer acknowledged or wrong status", err)
	}
	if imports.Load() != 2 {
		t.Fatal("continued importing after refusal", imports.Load())
	}
	if _, known, e := src.QueryAccountingRange(accountingPrefix(plan)); e != nil || known {
		t.Fatal("partial page became an exact baseline", known, e)
	}
	if cancelDuringImport {
		return
	}
	if err = dst.SetAdmission(nil); err != nil {
		t.Fatal(err)
	}
	if _, err = r.preparePlacementDiff(ctx, plan); err != nil {
		t.Fatal("resume", err)
	}
	totals, known, err := src.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Objects != 140 || totals.Ordinary.Logical != 140<<10 {
		t.Fatal("completed transfer missing skewed child", totals, known, err)
	}
}

func TestRangeAccountingActivationRequiresProofBeforeEveryQuotaMode(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	r.server.cfg.Node.ID = r.node.String()
	r.server.controller = &clusterController{}
	if err := r.server.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	left, right, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	left.Locations = []client.Location{{Node: client.ID{9}, Volume: client.ID{8}}}
	p := rangePlan{Before: patch, Moving: left, After: patch}
	p.After.Entries = []client.RangeEntry{left, right}
	before := v.IOStats()
	if err = r.checkAccountingActivation(p); statusOf(err) != 503 {
		t.Fatal("unknown ownership could publish before quota validation", err)
	}
	if testStorageReadOps(before) != testStorageReadOps(v.IOStats()) {
		t.Fatal("activation preflight scanned metadata")
	}
	// Unchanged ownership, even across a split, requires no child baseline.
	p.After.Entries[0].Locations = patch.Entries[0].Locations
	if err = r.checkAccountingActivation(p); err != nil {
		t.Fatal("unchanged owner needed child census", err)
	}
}

func TestRangeAccountingUnknownParentUsesOnlyRootTerminalZeroProof(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	r.server.cfg.Node.ID = r.node.String()
	r.server.controller = &clusterController{}
	if err := r.server.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	parent, _, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	child, _, err := client.SplitRange(parent)
	if err != nil {
		t.Fatal(err)
	}
	patch.Entries = []client.RangeEntry{parent}
	p := rangePlan{Before: patch, Moving: child}
	if _, known, err := v.QueryAccountingRange(volume.AccountingRange{Bucket: volume.ID(patch.Bucket), PrefixBits: 1}); err != nil || known {
		t.Fatal("parent should be unmeasured", known, err)
	}
	before := v.IOStats()
	seed, err := observeRangeAccounting(v, p, true)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(seed.token)
	if !seed.needed || seed.totals != (volume.AccountingRangeTotals{}) {
		t.Fatal("root counts were substituted for unknown child", seed)
	}
	if testStorageReadOps(before) != testStorageReadOps(v.IOStats()) {
		t.Fatal("root terminal zero proof scanned storage")
	}
}

func TestRangeAccountingResumedSplitCountsNewOwnerWriteOnce(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "changing-source", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "changing-range")
	actor := userPrincipal(t, source.node)
	for i := byte(1); i <= 8; i++ {
		if _, err := b.Put(context.Background(), actor, volume.ObjectID{0: i, 31: i}, bytes.Repeat([]byte{i}, 1<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	dst := addReplicaDataVolume(t, target.node, "changing-target", "hdd", 16<<20)
	awaitReplicaDestinations(t, source.node, 2)
	awaitReplicaDestinations(t, target.node, 2)
	plan, ok := publishedPressure(t, source, target, b, volume.ObjectID{1, 31: 1}, 1<<20)
	if !ok || plan.Moving.PrefixBits == 0 {
		t.Fatal("missing pressure split")
	}
	var err error
	r := source.node.scopes
	if err = r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err = r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
		t.Fatal(err)
	}
	// Release one key before interrupting the transfer. Accounting must
	// finish the split without reimporting that key over the new write.
	r.mu.Lock()
	tx := r.txns[plan.id()]
	r.mu.Unlock()
	first := volume.ObjectID{1, 31: 1}
	h, err := src.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := plan.scanObjects(h, nil, 1)
	h.Close()
	if err != nil || len(rows) != 1 || rows[0].Key.Object != first {
		t.Fatal(rows, err)
	}
	if err = r.transferPage(ctx, plan, tx, src, rows, &keyCut{Through: first}); err != nil {
		t.Fatal(err)
	}
	if _, known, err := src.QueryAccountingRange(accountingPrefix(plan)); err != nil || known {
		t.Fatal("incomplete page seeded counters", known, err)
	}
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	changed := []byte("changed during copy")
	if _, err = incoming.Put(ctx, actor, first, changed, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if err = r.move(ctx, plan); err != nil {
		t.Fatal("resume", err)
	}
	totals, known, err := dst.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Logical+totals.Imported.Logical != 7*1024+uint64(len(changed)) || totals.Ordinary.Objects+totals.Imported.Objects != 8 {
		t.Fatal(totals, known, err)
	}
	for i := byte(1); i <= 8; i++ {
		want := bytes.Repeat([]byte{i}, 1<<10)
		if i == 1 {
			want = changed
		}
		h, e := dst.Open(false)
		if e != nil {
			t.Fatal(e)
		}
		got, _, e := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0: i, 31: i}})
		h.Close()
		if e != nil || !bytes.Equal(got, want) {
			t.Fatalf("resumed target object %d: got %q, want %q: %v", i, got, want, e)
		}
	}
}

func localRangeAccountingFixture(t *testing.T, extraShadow bool) (*Server, *volume.Volume, *Bucket, rangePlan) {
	t.Helper()
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil)
	store := addReplicaDataVolume(t, node.node, "local-inventory", "hdd", 8<<20)
	dst := addReplicaDataVolume(t, node.node, "local-destination", "hdd", 8<<20)
	group := volume.ID(client.NewRequestID())
	restrictPlacement(t, node.node, group, 0, node.node, store)
	bucket := centralBucket(t, node.node, group, "local-inventory", 1<<20)
	key := volume.ObjectID{0x90}
	if _, err := bucket.Put(context.Background(), userPrincipal(t, node.node), key, []byte("canonical"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Append(context.Background(), userPrincipal(t, node.node), key, nil, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if extraShadow {
		h, err := dst.Open(true)
		if err != nil {
			t.Fatal(err)
		}
		err = h.Restore(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{0x91}}, volume.Info{Length: 1}, func(yield func(uint64, io.Reader, uint64) error) error {
			return yield(0, bytes.NewReader([]byte("x")), 1)
		}, volume.Options{Accepted: true, ImportShadow: true})
		h.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	restrictPlacement(t, node.node, group, 1, node.node, dst)
	publishGroup(t, node.node, group)
	return node.node, dst, bucket, publishedMove(t, node.node, bucket)
}

func TestRangeAccountingLocalInventoryPinsExistingBytesWithoutReimport(t *testing.T) {
	node, dst, bucket, plan := localRangeAccountingFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := node.scopes.move(ctx, plan); err != nil {
		t.Fatal(err)
	}
	before := dst.IOStats()
	if err := node.scopes.move(ctx, plan); err != nil {
		t.Fatal("repeated handoff", err)
	}
	if after := dst.IOStats(); after.WriteBytes != before.WriteBytes {
		t.Fatal("reimported completed range", before, after)
	}
	data, _, err := bucket.Get(ctx, userPrincipal(t, node), volume.ObjectID{0x90})
	if err != nil || string(data) != "canonical" {
		t.Fatal(data, err)
	}
	totals, known, err := dst.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Logical+totals.Imported.Logical != 9 || totals.Ordinary.Objects+totals.Imported.Objects != 1 {
		t.Fatal(totals, known, err)
	}
	node.scopes.mu.Lock()
	used := node.scopes.txns[plan.id()].logicalUsed
	node.scopes.mu.Unlock()
	if used != 9 {
		t.Fatal("wrong logical charge", used)
	}
}

func TestRangeAccountingLocalInventoryRejectsOrphanImportedBytes(t *testing.T) {
	node, store, bucket, plan := localRangeAccountingFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := node.scopes.move(ctx, plan); err == nil {
		t.Fatal("orphan shadow became canonical without source proof")
	}
	current, ok := node.routingPatch(bucket.ID(), volume.ObjectID{0x90})
	if !ok || !sameRangeAuthority(current.Entries[0], plan.Before.Entries[0]) {
		t.Fatal("failed inventory published new authority")
	}
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := h.ImportShadow(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{0x91}})
	h.Close()
	if err != nil || !shadow {
		t.Fatal("unproven shadow was promoted", shadow, err)
	}
}

func TestRangeAccountingLocalInventoryDeduplicatesRetainedReceiptCopies(t *testing.T) {
	node, dst, _, plan := localRangeAccountingFixture(t, false)
	store := node.scopes.sourceVolumes(plan)[0]
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	records, err := h.ScanRequestRecords(nil, 1)
	h.Close()
	if err != nil || len(records) != 1 {
		t.Fatal(records, err)
	}
	record := records[0]
	h, err = dst.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.RestoreRequestWithOptions(record, volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = node.scopes.move(ctx, plan); err != nil {
		t.Fatal(err)
	}
	for _, v := range []*volume.Volume{dst, store} {
		h, err = v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := h.ScanRequestRecords(nil, 128)
		h.Close()
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, row := range rows {
			if row.ID == record.ID {
				count++
				if row != record {
					t.Fatal("receipt changed")
				}
			}
		}
		if v == dst && count != 1 || v == store && count != 0 {
			t.Fatal("wrong retry ownership", v.Identity().VolumeID, count)
		}
	}
}
