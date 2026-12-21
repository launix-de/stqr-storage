// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type plannerRangeFixture struct {
	totals   map[volume.AccountingRange]volume.AccountingRangeTotals
	physical map[volume.AccountingRange]uint64
	reads    int
	err      error
}

func (f *plannerRangeFixture) QueryAccountingRange(r volume.AccountingRange) (volume.AccountingRangeTotals, bool, error) {
	f.reads++
	v, ok := f.totals[r]
	return v, ok, f.err
}
func (f *plannerRangeFixture) QueryAccountingRangeUsage(r volume.AccountingRange, _ bool) (volume.BucketStorage, bool, error) {
	f.reads++
	n, ok := f.physical[r]
	return volume.BucketStorage{Bucket: r.Bucket, Physical: n}, ok, f.err
}

func TestRangePlanningUsesExactCountersAndIncludesEmptyRecords(t *testing.T) {
	r := volume.AccountingRange{Bucket: volume.ID{1}, Start: volume.ObjectID{0x80}, PrefixBits: 1}
	f := &plannerRangeFixture{totals: map[volume.AccountingRange]volume.AccountingRangeTotals{r: {Ordinary: volume.AccountingTotals{Payload: 50, Metadata: 10, Records: 3}, Imported: volume.AccountingTotals{Payload: 7, Metadata: 5, Records: 2}}}, physical: map[volume.AccountingRange]uint64{r: 99}}
	cost, count, err := planningRangeCost(f, r, false)
	if err != nil || cost != 99 || count != 5 {
		t.Fatal(cost, count, err)
	}
	reclaimed, count, err := planningRangeCost(f, r, true)
	if err != nil || reclaimed != 72 || count != 5 {
		t.Fatal(reclaimed, count, err)
	}
	if f.reads != 3 {
		t.Fatal("known scope performed more than direct aggregate queries", f.reads)
	}
}
func TestRangePlanningUnknownChildIsAdvisoryAndKeepsCountUpperBound(t *testing.T) {
	root := volume.AccountingRange{Bucket: volume.ID{2}}
	f := &plannerRangeFixture{totals: map[volume.AccountingRange]volume.AccountingRangeTotals{root: {Ordinary: volume.AccountingTotals{Payload: 101, Records: 7}}}, physical: map[volume.AccountingRange]uint64{root: 101}}
	child := volume.AccountingRange{Bucket: root.Bucket, Start: volume.ObjectID{0x80}, PrefixBits: 2}
	cost, count, err := planningRangeCost(f, child, false)
	if err != nil || cost != 26 || count != 7 {
		t.Fatal(cost, count, err)
	}
	// The estimate must not create false absence at deep hash refinements.
	child.Start = volume.ObjectID{}
	child.PrefixBits = 256
	cost, count, err = planningRangeCost(f, child, false)
	if err != nil || cost != 1 || count != 7 {
		t.Fatal(cost, count, err)
	}
}
func TestRangePlanningUnknownAndErrorsNeverBecomeEmpty(t *testing.T) {
	f := &plannerRangeFixture{}
	if _, _, err := planningRangeCost(f, volume.AccountingRange{}, false); !errors.Is(err, volume.ErrAccountingNotReady) {
		t.Fatal(err)
	}
	f.err = volume.ErrRecovery
	if _, _, err := planningRangeCost(f, volume.AccountingRange{}, false); !errors.Is(err, volume.ErrRecovery) {
		t.Fatal(err)
	}
	if got := planningFraction(math.MaxUint64, 1); got != uint64(1)<<63 {
		t.Fatal(got)
	}
	if _, err := costAdd(math.MaxUint64, 1); !errors.Is(err, volume.ErrRange) {
		t.Fatal(err)
	}
}
func TestRangePlanningVolumeQueriesDoNotReadObjectMetadata(t *testing.T) {
	v, err := volume.NewRAM(16 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err := v.SetAdmission(nil); err != nil {
		t.Fatal(err)
	}
	r := volume.AccountingRange{Bucket: volume.ID{3}}
	token, err := v.ObserveAccountingRange(r)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(token)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 256; i++ {
		_, err = h.Put(volume.Key{Bucket: r.Bucket, Object: volume.ObjectID{byte(i), byte(i + 1)}}, []byte{1, 2, 3}, volume.Options{Accepted: true})
		if err != nil {
			h.Close()
			t.Fatal(err)
		}
	}
	h.Close()
	before := v.IOStats()
	for i := 0; i < 128; i++ {
		cost, count, e := planningRangeCost(v, r, false)
		if e != nil || cost == 0 || count != 256 {
			t.Fatal(cost, count, e)
		}
	}
	after := v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || testStorageReadBytes(after) != testStorageReadBytes(before) || after.SyncOps != before.SyncOps {
		t.Fatal("planning read storage or requested Sync", before, after)
	}
}

// More objects than the metadata cache can hold makes a census visible even
// after the write workload warmed the volume. Both mmap views and ordinary
// reads count; native storage being cached by the OS is not a no-scan proof.
func TestRangePlannerDoesNotEnumerateStoredObjects(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
	addTestVolume(t, s, "aggregate-planning", "hdd", 32<<20)
	v := replaceTestVolumeIO(t, s, "aggregate-planning", func(dev volume.VolumeIO) volume.VolumeIO { return dev })
	b, _ := createProtocolBucket(t, s, "aggregate-planning")
	token, err := v.ObserveAccountingRange(volume.AccountingRange{Bucket: b.ID()})
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(token)
	p := quotaPrincipal(t, s)
	for i := 0; i < 1024; i++ {
		id := volume.ObjectID(sha256.Sum256([]byte(strconv.Itoa(i))))
		if _, err := b.Put(context.Background(), p, id, []byte{1, 2, 3}, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	patch, ok := s.routingPatch(b.ID(), volume.ObjectID{})
	if !ok {
		t.Fatal("bucket map absent")
	}
	measure, closeMeasure := s.scopes.rangeCosts(patch)
	defer closeMeasure()
	// Commit setup once: an old census must not hide inside the unsynced
	// dirty-page overlay. Persistence is explicitly requested by this test,
	// never by the planner under observation.
	if err := v.CheckpointThrough(v.Header().Generation); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	cost, count, err := measure(patch.Entries[0], nil)
	if err != nil || cost == 0 || count < 1024 {
		t.Fatal(cost, count, err)
	}
	after := v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || testStorageReadBytes(after) != testStorageReadBytes(before) || after.SyncOps != before.SyncOps {
		t.Fatal("placement enumerated native metadata or requested Sync", before, after)
	}
	virtual := patch
	virtual.Entries = append([]client.RangeEntry(nil), patch.Entries...)
	virtual.Entries[0].Locations = append([]client.Location(nil), patch.Entries[0].Locations...)
	virtual.Entries[0].Locations[0].Volume = client.ID{}
	if len(s.scopes.sourceVolumes(rangePlan{Before: virtual, Moving: virtual.Entries[0]})) == 0 {
		t.Fatal("draining fixture must inspect a local virtual range")
	}
	before = v.IOStats()
	if !s.scopes.placementRequired(b.Describe(), patch.Entries[0], 1, map[client.ID]bool{}, nil) {
		t.Fatal("live records on draining volume were treated as empty")
	}
	after = v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || testStorageReadBytes(after) != testStorageReadBytes(before) {
		t.Fatal("draining planner enumerated objects or receipts", before, after)
	}
}

type fastPlannerRangeFixture struct {
	view  volume.AccountingRangeView
	known bool
	err   error
	calls int
}

func (f *fastPlannerRangeFixture) QueryAccountingRange(volume.AccountingRange) (volume.AccountingRangeTotals, bool, error) {
	panic("advisory planner called expensive exact range proof")
}
func (f *fastPlannerRangeFixture) QueryAccountingRangeUsage(volume.AccountingRange, bool) (volume.BucketStorage, bool, error) {
	panic("advisory planner called expensive exact usage proof")
}
func (f *fastPlannerRangeFixture) QueryAccountingRangeBasis(volume.AccountingRange) (volume.AccountingRangeView, bool, error) {
	f.calls++
	return f.view, f.known, f.err
}
func TestRangePlannerUsesBoundedStoredBasis(t *testing.T) {
	scope := volume.AccountingRange{Bucket: volume.ID{9}, Start: volume.ObjectID{0x80}, PrefixBits: 256}
	f := &fastPlannerRangeFixture{known: true, view: volume.AccountingRangeView{
		Scope:  volume.AccountingRange{Bucket: scope.Bucket, Start: volume.ObjectID{0x80}, PrefixBits: 1},
		Totals: volume.AccountingRangeTotals{Ordinary: volume.AccountingTotals{Payload: 41, Metadata: 3, Records: 7}, Imported: volume.AccountingTotals{Payload: 11, Metadata: 2, Records: 2}},
		Usage:  volume.BucketStorage{Physical: 99, Logical: 63},
	}}
	physical, logical, records, err := planningRangeEstimate(f, scope)
	if err != nil || physical != 1 || logical != 1 || records != 9 {
		t.Fatal(physical, logical, records, err)
	}
	physical, records, err = planningRangeCost(f, scope, true)
	if err != nil || physical != 1 || records != 9 || f.calls != 2 {
		t.Fatal(physical, records, f.calls, err)
	}
	f.known = false
	if _, _, err = planningRangeCost(f, scope, false); !errors.Is(err, volume.ErrAccountingNotReady) {
		t.Fatal(err)
	}
	f.err = volume.ErrCorrupt
	if _, _, err = planningRangeCost(f, scope, true); !errors.Is(err, volume.ErrCorrupt) {
		t.Fatal(err)
	}
	f.err, f.known = nil, true
	f.view.Scope.Bucket = volume.ID{10}
	if _, _, err = planningRangeCost(f, scope, false); !errors.Is(err, volume.ErrRange) {
		t.Fatal(err)
	}
}
