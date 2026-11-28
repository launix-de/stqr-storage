// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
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
	plan, err := planRangeMove(before, left, target.node.control.ledger.node, dst.Identity().VolumeID, uint8(volume.HDD), volume.Raw, 1<<20)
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

func TestRangeAccountingConcurrentBulkWriteInvalidatesOnlyOptionalSeed(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	src := addReplicaDataVolume(t, source.node, "changing-source", "hdd", 16<<20)
	dst := addReplicaDataVolume(t, target.node, "changing-target", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "changing-range")
	actor := userPrincipal(t, source.node)
	for i := byte(1); i <= 8; i++ {
		if _, err := b.Put(context.Background(), actor, volume.ObjectID{i}, bytes.Repeat([]byte{i}, 1<<10), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	before, ok := source.node.routingPatch(b.ID(), volume.ObjectID{1})
	if !ok {
		t.Fatal("no source map")
	}
	left, _, err := client.SplitRange(before.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planRangeMove(before, left, target.node.control.ledger.node, dst.Identity().VolumeID, uint8(volume.HDD), volume.Raw, 1<<20)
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
	var once sync.Once
	changed := make(chan error, 1)
	err = dst.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		once.Do(func() {
			_, e := b.Put(ctx, actor, volume.ObjectID{1}, []byte("changed during copy"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
			changed <- e
		})
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.sendSnapshot(ctx, plan, false); err != nil {
		t.Fatal("concurrent write aborted bulk progress", err)
	}
	if err = <-changed; err != nil {
		t.Fatal(err)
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
	if err != nil || !known || totals.Ordinary.Logical != 7*1024+uint64(len("changed during copy")) {
		t.Fatal(totals, known, err)
	}
}
