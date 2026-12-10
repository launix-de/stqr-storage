// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"path/filepath"
	"sync"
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

func TestRangeAccountingLearnedHintSurvivesAbortAndReleasesOnParentChange(t *testing.T) {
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
	seed, err := observeRangeAccounting(v, p, true)
	if err != nil {
		t.Fatal(err)
	}
	r.retainAccountingHint(p, v, seed)
	if !seed.retained || len(r.learned) != 1 {
		t.Fatal("lost capacity hint")
	}
	r.pruneAccountingHints()
	if len(r.learned) != 1 || len(r.activity.Load().Accounting) != 1 {
		t.Fatal("abort/stable parent lost hint")
	}
	moved := patch
	moved.Entries = append([]client.RangeEntry(nil), patch.Entries...)
	moved.Entries[0].OwnerEpoch++
	image, err := buildPlacement([]client.MapPatch{moved})
	if err != nil {
		t.Fatal(err)
	}
	r.server.placement.Store(image)
	r.pruneAccountingHints()
	if len(r.learned) != 0 || len(r.activity.Load().Accounting) != 0 {
		t.Fatal("retired parent retained planning history")
	}
	if err = v.ReleaseAccountingRange(seed.token); err != volume.ErrPrecondition {
		t.Fatal("hint token not released exactly once", err)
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

func TestRangeAccountingCapacityRefusalLearnsSkewedChild(t *testing.T) {
	testRangeAccountingCapacityRefusal(t, false)
}
func TestRangeAccountingCancelledTransferDoesNotSeedPartialCounters(t *testing.T) {
	testRangeAccountingCapacityRefusal(t, true)
}
func testRangeAccountingCapacityRefusal(t *testing.T, cancelDuringImport bool) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "accounting-source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "accounting-target", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "accounting-skew")
	for i := byte(1); i <= 140; i++ {
		if _, err := b.Put(context.Background(), userPrincipal(t, source.node), volume.ObjectID{0x10, i}, bytes.Repeat([]byte{i}, 1<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	before, ok := source.node.routingPatch(b.ID(), volume.ObjectID{0x10, 1})
	if !ok {
		t.Fatal("no source map")
	}
	left, _, err := client.SplitRange(before.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planRangeMove(before, left, target.node.control.ledger.node, dst.Identity().VolumeID, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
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
	_, _, err = r.sendSnapshot(ctx, plan, false)
	if cancelDuringImport {
		if err == nil {
			t.Fatal("cancelled transfer succeeded")
		}
		if _, known, e := src.QueryAccountingRange(accountingPrefix(plan)); e != nil || known {
			t.Fatal("cancelled pass seeded partial counters", known, e)
		}
		if len(r.learned) != 0 {
			t.Fatal("cancelled pass retained a learned hint")
		}
		return
	}
	if statusOf(err) != 507 {
		t.Fatal("expected actual target capacity refusal", err)
	}
	totals, known, err := src.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Objects != 140 || totals.Ordinary.Logical != 140<<10 {
		t.Fatal("failed transfer did not learn exact skewed child", totals, known, err)
	}
	if imports.Load() != 2 {
		t.Fatal("continued importing after capacity refusal", imports.Load())
	}
	if err = r.cancelBeforeFence(ctx, plan, volume.ErrFull); statusOf(err) != 507 {
		t.Fatal(err)
	}
	if err = source.node.refreshQuotaOwnership(src); err != nil {
		t.Fatal(err)
	}
	if _, known, err = src.QueryAccountingRange(accountingPrefix(plan)); err != nil || !known {
		t.Fatal("abort pruned learned child before planner reuse", known, err)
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

// rangeAccountingBulkContext pauses at the source's cooperative I/O boundary,
// where waitForUserIO reads rangeExecutionKey before taking native locks or
// object stripes. Unlike a target admission callback, this boundary can safely
// wait for an independent source mutation to finish.
type rangeAccountingBulkContext struct {
	context.Context
	imported atomic.Bool
	once     sync.Once
	paused   chan struct{}
	resume   chan struct{}
}

func (c *rangeAccountingBulkContext) Value(key any) any {
	if _, ok := key.(rangeExecutionKey); ok && c.imported.Load() {
		c.once.Do(func() {
			close(c.paused)
			select {
			case <-c.resume:
			case <-c.Done():
			}
		})
	}
	return c.Context.Value(key)
}

func TestRangeAccountingConcurrentBulkWriteInvalidatesOnlyOptionalSeed(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "changing-source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "changing-target", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "changing-range")
	actor := userPrincipal(t, source.node)
	for i := byte(1); i <= 8; i++ {
		if _, err := b.Put(context.Background(), actor, volume.ObjectID{0: i, 31: i}, bytes.Repeat([]byte{i}, 1<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	before, ok := source.node.routingPatch(b.ID(), volume.ObjectID{0: 1, 31: 1})
	if !ok {
		t.Fatal("no source map")
	}
	left, _, err := client.SplitRange(before.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planRangeMove(before, left, target.node.control.ledger.node, dst.Identity().VolumeID, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	r := source.node.scopes
	if err = r.reserve(plan); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err = r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
		t.Fatal(err)
	}
	bulk := &rangeAccountingBulkContext{Context: ctx, paused: make(chan struct{}), resume: make(chan struct{})}
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(bulk.resume) }) }
	defer resume()
	// Admission only signals. Reentering the source synchronously here would
	// recursively acquire the process-global stripe held for this target key.
	err = dst.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		bulk.imported.Store(true)
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	copied := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, _, e := r.sendSnapshot(bulk, plan, false)
		copied <- e
	}()
	defer func() {
		cancel()
		resume()
		<-finished
	}()
	select {
	case <-bulk.paused:
	case e := <-copied:
		t.Fatal("bulk completed before concurrent mutation barrier", e)
	case <-ctx.Done():
		t.Fatal("bulk did not reach concurrent mutation barrier", ctx.Err())
	}
	// The first object has been copied, but later objects and the optional
	// accounting seed are still pending. No import lock survives this barrier.
	h, err := dst.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	initial, _, err := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0: 1, 31: 1}})
	h.Close()
	if err != nil || !bytes.Equal(initial, bytes.Repeat([]byte{1}, 1<<10)) {
		t.Fatal("first object not copied before concurrent mutation", err)
	}
	changed := []byte("changed during copy")
	if _, err = b.Put(ctx, actor, volume.ObjectID{0: 1, 31: 1}, changed, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-copied:
		t.Fatal("bulk escaped the concurrent mutation barrier", e)
	default:
	}
	resume()
	select {
	case err = <-copied:
		if err != nil {
			t.Fatal("concurrent write aborted bulk progress", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, known, err := src.QueryAccountingRange(accountingPrefix(plan)); err != nil || known {
		t.Fatal("invalidated bulk observation became an exact baseline", known, err)
	}
	if err = r.fence(plan.id()); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.sendSnapshot(ctx, plan, true); err != nil {
		t.Fatal("frozen pass could not establish exact accounting", err)
	}
	totals, known, err := src.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Logical != 7*1024+uint64(len(changed)) || totals.Ordinary.Objects != 8 {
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
			t.Fatalf("frozen target object %d: got %q, want %q: %v", i, got, want, e)
		}
	}
}

func localRangeAccountingFixture(t *testing.T, extraShadow bool) (*Server, *volume.Volume, *Bucket, rangePlan) {
	t.Helper()
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil)
	store := addReplicaDataVolume(t, node.node, "local-inventory", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, node.node, "local-inventory")
	key := volume.ObjectID{0x90}
	if _, err := bucket.Put(context.Background(), userPrincipal(t, node.node), key, []byte("canonical"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Append(context.Background(), userPrincipal(t, node.node), key, nil, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if extraShadow {
		h, err := store.Open(true)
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
	before, ok := node.node.routingPatch(bucket.ID(), key)
	if !ok {
		t.Fatal("no local map")
	}
	if before.Entries[0].Locations[0].Volume != (client.ID{}) {
		t.Fatal("fixture needs unbound local source")
	}
	_, moving, err := client.SplitRange(before.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planRangeMove(before, moving, node.node.control.ledger.node, store.Identity().VolumeID, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return node.node, store, bucket, plan
}

func TestRangeAccountingLocalInventoryPinsExistingBytesWithoutReimport(t *testing.T) {
	node, store, bucket, plan := localRangeAccountingFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := node.scopes.move(ctx, plan); err != nil {
		t.Fatal("local unbound-to-pinned handoff failed", err)
	}
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	key := volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{0x90}}
	data, _, err := h.Get(key)
	shadow, e := h.ImportShadow(key)
	h.Close()
	if err != nil || e != nil || shadow || !bytes.Equal(data, []byte("canonical")) {
		t.Fatal("local canonical bytes were purged/reimported", string(data), shadow, err, e)
	}
	totals, known, err := store.QueryAccountingRange(accountingPrefix(plan))
	if err != nil || !known || totals.Ordinary.Logical != 9 || totals.Ordinary.Objects != 1 || totals.Imported.Records != 0 {
		t.Fatal(totals, known, err)
	}
	node.scopes.mu.Lock()
	used := node.scopes.txns[plan.id()].logicalUsed
	node.scopes.mu.Unlock()
	if used != 9 {
		t.Fatal("local canonical object omitted from commit usage", used)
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
	node, store, _, plan := localRangeAccountingFixture(t, false)
	duplicate := addReplicaDataVolume(t, node, "retained-receipt", "hdd", 8<<20)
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
	h, err = duplicate.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.RestoreRequestWithOptions(record, volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	owner, err := node.scopes.snapshotReceiptOwner(plan, record)
	if err != nil || owner != store {
		t.Fatal("selected a duplicate receipt instead of canonical owner", owner == store, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = node.scopes.move(ctx, plan); err != nil {
		t.Fatal("duplicate receipt changed transfer digest", err)
	}
	h, err = store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	actual, found, err := snapshotRequest(h, record.ID)
	h.Close()
	if err != nil || !found || actual != record {
		t.Fatal("canonical retry result was lost", actual, found, err)
	}
	h, err = duplicate.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	_, found, err = snapshotRequest(h, record.ID)
	h.Close()
	if err != nil || found {
		t.Fatal("retired duplicate was not cleaned", found, err)
	}
}
