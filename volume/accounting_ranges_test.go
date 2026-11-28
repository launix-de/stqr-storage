// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"
)

type exactRangeStamp struct {
	bucket             ID
	split, excludeLeft bool
}

func (s exactRangeStamp) AccountingRanges() []AccountingRange {
	if !s.split {
		return []AccountingRange{{Bucket: s.bucket}}
	}
	return []AccountingRange{{Bucket: s.bucket, PrefixBits: 1}, {Bucket: s.bucket, Start: ObjectID{0x80}, PrefixBits: 1}}
}
func (s exactRangeStamp) OwnershipForRange(r AccountingRange) (bool, bool, bool) {
	if r.Bucket != s.bucket {
		return false, false, true
	}
	if !s.excludeLeft {
		return true, true, true
	}
	if r.PrefixBits == 0 {
		return false, false, false
	}
	own := r.Start[0] >= 0x80
	return own, own, true
}
func (s exactRangeStamp) OwnershipForEntireBucket(id ID) (bool, bool) {
	if id != s.bucket {
		return false, true
	}
	return !s.excludeLeft, !s.excludeLeft
}
func (s exactRangeStamp) ChangedOwnershipRanges(previous any) ([]AccountingOwnershipChange, bool) {
	old, ok := previous.(exactRangeStamp)
	if !ok || old.bucket != s.bucket {
		return nil, false
	}
	if old.excludeLeft == s.excludeLeft {
		return nil, true
	}
	return []AccountingOwnershipChange{{Range: AccountingRange{Bucket: s.bucket, PrefixBits: 1}, BeforeOrdinary: !old.excludeLeft, BeforeImported: !old.excludeLeft, AfterOrdinary: !s.excludeLeft, AfterImported: !s.excludeLeft}}, true
}
func (s exactRangeStamp) include(k Key, _ bool) bool {
	return k.Bucket == s.bucket && (!s.excludeLeft || k.Object[0] >= 0x80)
}
func rangeOracle(t *testing.T, v *Volume, r AccountingRange) AccountingRangeTotals {
	t.Helper()
	v.mu.RLock()
	defer v.mu.RUnlock()
	var result AccountingRangeTotals
	err := v.walkIndex(func(x indexEntry) error {
		record, err := v.accountRecordAt(x)
		if err != nil {
			return err
		}
		if record.key.Bucket != r.Bucket || !accountingRangeContains(r, record.key.Object) {
			return nil
		}
		part := &result.Ordinary
		if record.imported {
			part = &result.Imported
		}
		*part, err = addAccounting(*part, publicAccountingRecord(record))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}
func TestRangeOwnershipCommitUsesExactSeedWithoutCensus(t *testing.T) {
	v, err := New("ranges", 8<<20, RAM)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	bucket := testID(900)
	stamp := exactRangeStamp{bucket: bucket}
	for i := 0; i < 32; i++ {
		for _, high := range []byte{0, 0x80} {
			key := Key{Bucket: bucket, Object: ObjectID{high, byte(i)}}
			if _, err = testPut(v, key, bytes.Repeat([]byte{high}, i+1), Options{Accepted: true, RequestID: testID(uint64(1000+i) + uint64(high)*100)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err = v.SetOwnershipFilter(stamp, stamp.include); err != nil {
		t.Fatal(err)
	}
	left := AccountingRange{Bucket: bucket, PrefixBits: 1}
	if _, known, err := v.QueryAccountingRange(left); err != nil || known {
		t.Fatal("nonempty parent invented child totals", known, err)
	}
	token, err := v.ObserveAccountingRange(left)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(token)
	exact := rangeOracle(t, v, left)
	if err = v.SeedAccountingRange(token, exact); err != nil {
		t.Fatal(err)
	}
	v.SetCacheLimits(0, 0)
	before := v.IOStats()
	next := exactRangeStamp{bucket: bucket, split: true, excludeLeft: true}
	if err = v.SetOwnershipFilter(next, next.include); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.ReadOps != before.ReadOps || after.ViewReadBytes != before.ViewReadBytes || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("normal ownership transition accessed storage", before, after)
	}
	if got, known, err := v.QueryAccountingRange(left); err != nil || !known || got != exact {
		t.Fatal("seed lost", got, known, err)
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	want, err := h.StorageUsageWhere(next.includeKey(), true)
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	usage := v.storageSnapshot(v.accounting, v.owned, v.sb)
	var got uint64
	for _, row := range usage.Owned {
		got += row.Physical
	}
	if got != want {
		t.Fatal("incremental ownership quota differs from explicit oracle", got, want)
	}
}
func (s exactRangeStamp) includeKey() func(Key) bool {
	return func(k Key) bool { return s.include(k, false) }
}
func TestRangeObservationRejectsMutationAndReleaseABA(t *testing.T) {
	v, err := New("observations", 4<<20, RAM)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	bucket := testID(910)
	stamp := exactRangeStamp{bucket: bucket}
	if err = v.SetOwnershipFilter(stamp, stamp.include); err != nil {
		t.Fatal(err)
	}
	r := AccountingRange{Bucket: bucket, PrefixBits: 1}
	a, err := v.ObserveAccountingRange(r)
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.ObserveAccountingRange(r)
	if err != nil {
		t.Fatal(err)
	}
	if err = v.ReleaseAccountingRange(a); err != nil {
		t.Fatal(err)
	}
	if err = v.ReleaseAccountingRange(a); !errors.Is(err, ErrPrecondition) {
		t.Fatal("duplicate release consumed another pin", err)
	}
	if _, err = testPut(v, Key{Bucket: bucket, Object: ObjectID{1}}, []byte("new"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = v.SeedAccountingRange(b, AccountingRangeTotals{}); !errors.Is(err, ErrBusy) {
		t.Fatal("mutated range accepted stale seed", err)
	}
	if err = v.ReleaseAccountingRange(b); err != nil {
		t.Fatal(err)
	}
	got, known, err := v.QueryAccountingRange(r)
	if err != nil || !known || got.Ordinary.Logical != 3 || got.Ordinary.Objects != 1 {
		t.Fatal("zero-derived range not incrementally maintained", got, known, err)
	}
}
