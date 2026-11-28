// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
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
	// Establish a canonical backend so the old fallback's reads are measurable,
	// rather than hidden in the still-accepted dirty overlay.
	if err = v.Sync(); err != nil {
		t.Fatal(err)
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
	predicateCalls := 0
	if err = v.SetOwnershipFilter(next, func(k Key, imported bool) bool { predicateCalls++; return next.include(k, imported) }); err != nil {
		t.Fatal(err)
	}
	if predicateCalls != 0 {
		t.Fatal("normal ownership transition enumerated records", predicateCalls)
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

func (s exactRangeStamp) OwnershipCheckpointKey() [32]byte {
	b := append([]byte("exact-range-test-v1"), s.bucket[:]...)
	if s.excludeLeft {
		b = append(b, 1)
	}
	return sha256.Sum256(b)
}
func TestRangeAccountingCacheRestartAndOneTimeV1Bootstrap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	cache := filepath.Join(t.TempDir(), "cache")
	v, err := New(path, 8<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	bucket := testID(930)
	stamp := exactRangeStamp{bucket: bucket, split: true}
	cfg := AccountingOptions{CachePath: cache, Stamp: stamp, Include: stamp.include}
	if ready, err := v.ConfigureAccounting(cfg); err != nil || !ready {
		t.Fatal(ready, err)
	}
	if _, err = testPut(v, Key{Bucket: bucket, Object: ObjectID{1}}, []byte("cached"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	left := AccountingRange{Bucket: bucket, PrefixBits: 1}
	want, known, err := v.QueryAccountingRange(left)
	if err != nil || !known {
		t.Fatal(known, err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(cache)
	if err != nil || string(raw[:8]) != "STQRAC02" {
		t.Fatal("new cache schema missing", err)
	}
	w, err := New(path, 0, SSD)
	if err != nil {
		t.Fatal(err)
	}
	before := w.IOStats()
	if ready, err := w.ConfigureAccounting(cfg); err != nil || !ready {
		t.Fatal("v2 exact counter cache missed", ready, err)
	}
	got, known, err := w.QueryAccountingRange(left)
	if err != nil || !known || got != want || w.IOStats() != before {
		t.Fatal("restart reread records or lost exact partition", got, known, err)
	}
	wantQuota := accountingUsage(t, w)
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	// Build a valid old cache with the same header/ownership proof, but no range
	// counters. Startup must explicitly bootstrap once, never infer zeros.
	n, m := diskOrder.Uint64(raw[88:]), diskOrder.Uint64(raw[96:])
	end := accountingCacheHeader + int(n+m)*accountingCacheEntry
	old := append([]byte(nil), raw[:end]...)
	copy(old, "STQRAC01")
	sum := sha256.Sum256(old)
	old = append(old, sum[:]...)
	if err = os.WriteFile(cache, old, 0600); err != nil {
		t.Fatal(err)
	}
	x, err := New(path, 0, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	before = x.IOStats()
	if ready, err := x.ConfigureAccounting(cfg); err != nil || !ready {
		t.Fatal("legacy exact quota cache was discarded", ready, err)
	}
	if !reflect.DeepEqual(accountingUsage(t, x), wantQuota) || x.IOStats() != before {
		t.Fatal("legacy quota load became a census or lost exact counters")
	}
	if _, known, err := x.QueryAccountingRange(left); err != nil || known {
		t.Fatal("legacy cache invented prefix counters", known, err)
	}
	if err = x.WarmAccounting(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, known, err = x.QueryAccountingRange(left)
	if err != nil || !known || got != want {
		t.Fatal("explicit bootstrap lost allocation", got, known, err)
	}
	upgraded, err := os.ReadFile(cache)
	if err != nil || string(upgraded[:8]) != "STQRAC02" {
		t.Fatal("one-time bootstrap not cached", err)
	}
}

func TestRangeSplitUsesExactComplementAndZeroExclusion(t *testing.T) {
	v, err := New("range-complements", 4<<20, RAM)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	bucket := testID(940)
	stamp := exactRangeStamp{bucket: bucket}
	if err = v.SetOwnershipFilter(stamp, stamp.include); err != nil {
		t.Fatal(err)
	}
	deep := AccountingRange{Bucket: bucket, Start: ObjectID{0x40}, PrefixBits: 3}
	token, err := v.ObserveAccountingRange(deep)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, Key{Bucket: bucket, Object: ObjectID{0x45}}, []byte("copied only here"), Options{Accepted: true, RequestID: testID(940)}); err != nil {
		t.Fatal(err)
	}
	if err = v.ReleaseAccountingRange(token); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	for _, outside := range []AccountingRange{{Bucket: bucket, PrefixBits: 2}, {Bucket: bucket, Start: ObjectID{0x60}, PrefixBits: 3}, {Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}} {
		got, known, err := v.QueryAccountingRange(outside)
		if err != nil || !known || got != (AccountingRangeTotals{}) {
			t.Fatal("empty sibling of imported deep prefix became unknown", outside, got, known, err)
		}
	}
	if v.IOStats() != before {
		t.Fatal("exact empty complement read storage")
	}
}

func TestRangeRegistryPrunesRetiredEmptyBucketAndHonorsPins(t *testing.T) {
	v, err := New("range-retirement", 4<<20, RAM)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	old := exactRangeStamp{bucket: testID(950)}
	if err = v.SetOwnershipFilter(old, old.include); err != nil {
		t.Fatal(err)
	}
	r := AccountingRange{Bucket: old.bucket, PrefixBits: 3}
	token, err := v.ObserveAccountingRange(r)
	if err != nil {
		t.Fatal(err)
	}
	next := exactRangeStamp{bucket: testID(951)}
	if err = v.SetOwnershipFilter(next, next.include); err != nil {
		t.Fatal(err)
	}
	if v.rangeAccounting.rows[r] == nil || v.rangeAccounting.rows[AccountingRange{Bucket: old.bucket}] == nil {
		t.Fatal("active observation lost its zero-root proof")
	}
	if err = v.ReleaseAccountingRange(token); err != nil {
		t.Fatal(err)
	}
	next.split = true
	if err = v.SetOwnershipFilter(next, next.include); err != nil {
		t.Fatal(err)
	}
	for key := range v.rangeAccounting.rows {
		if key.Bucket == old.bucket {
			t.Fatal("retired empty bucket retained historical prefix counters", key)
		}
	}
}

func TestRangeEmptyComplementCombinesDisjointMaintainedPrefixes(t *testing.T) {
	v, err := New(filepath.Join(t.TempDir(), "multi-prefix.stqr"), 4<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	bucket := testID(971)
	stamp := exactRangeStamp{bucket: bucket}
	if err = v.SetOwnershipFilter(stamp, stamp.include); err != nil {
		t.Fatal(err)
	}
	for _, r := range []AccountingRange{
		{Bucket: bucket, PrefixBits: 2},
		{Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1},
		// This overlapping child must not be counted again.
		{Bucket: bucket, PrefixBits: 3},
	} {
		token, err := v.ObserveAccountingRange(r)
		if err != nil {
			t.Fatal(err)
		}
		defer v.ReleaseAccountingRange(token)
	}
	for i, object := range []ObjectID{{0x10}, {0x90}, {0xe0}} {
		if _, err = testPut(v, Key{Bucket: bucket, Object: object}, []byte("canonical bytes"), Options{Accepted: true, RequestID: testID(uint64(972 + i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	for _, start := range []byte{0x40, 0x60} {
		got, known, err := v.QueryAccountingRange(AccountingRange{Bucket: bucket, Start: ObjectID{start}, PrefixBits: 3})
		if err != nil || !known || got != (AccountingRangeTotals{}) {
			t.Fatal("disjoint maintained prefixes did not prove empty remainder", got, known, err)
		}
	}
	if v.IOStats() != before {
		t.Fatal("empty-complement query read mmap/storage or synced")
	}
}

func TestRangeEmptyComplementDoesNotDoubleCountOrIgnoreResidualKinds(t *testing.T) {
	bucket := testID(975)
	requested := AccountingRange{Bucket: bucket, Start: ObjectID{0x40}, PrefixBits: 3}
	one := AccountingTotals{Logical: 7, Payload: 8, Metadata: 9, Records: 1, Objects: 1}
	two, err := addAccounting(one, one)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"overlapping-parent-and-child", "imported-residual", "terminal-replica-residual", "partial-outside-cover"} {
		t.Run(name, func(t *testing.T) {
			a := newAccountingRangeIndex()
			put := func(r AccountingRange, totals AccountingRangeTotals) {
				row := a.add(r)
				row.known, row.totals = true, totals
			}
			root := AccountingRangeTotals{Ordinary: two}
			put(AccountingRange{Bucket: bucket, PrefixBits: 2}, AccountingRangeTotals{Ordinary: one})
			if name == "overlapping-parent-and-child" {
				put(AccountingRange{Bucket: bucket, PrefixBits: 3}, AccountingRangeTotals{Ordinary: one})
			} else if name != "partial-outside-cover" {
				put(AccountingRange{Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}, AccountingRangeTotals{Ordinary: one})
				if name == "imported-residual" {
					root.Imported = AccountingTotals{Payload: 3, Metadata: 4, Records: 1, Objects: 1}
				} else {
					root.Ordinary.Records++
					root.Ordinary.Metadata++
					root.Ordinary.ReplicaRecords++
				}
			}
			put(AccountingRange{Bucket: bucket}, root)
			_, known, err := a.query(requested)
			if err != nil || known {
				t.Fatal("incomplete proof invented empty range", known, err)
			}
		})
	}
}

func TestRangeEmptyComplementRejectsCounterOverflow(t *testing.T) {
	a := newAccountingRangeIndex()
	bucket := testID(976)
	for _, r := range []AccountingRange{{Bucket: bucket}, {Bucket: bucket, PrefixBits: 2}, {Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}} {
		row := a.add(r)
		row.known = true
		row.totals.Ordinary = AccountingTotals{Logical: ^uint64(0), Records: 1, Objects: 1}
	}
	_, known, err := a.query(AccountingRange{Bucket: bucket, Start: ObjectID{0x40}, PrefixBits: 3})
	if !errors.Is(err, ErrCorrupt) || known {
		t.Fatal("overflow accepted as accounting proof", known, err)
	}
}

func TestRangeEmptyComplementIncludesImportedAndReplicaCounters(t *testing.T) {
	a := newAccountingRangeIndex()
	bucket := testID(977)
	part := AccountingRangeTotals{
		Ordinary: AccountingTotals{Logical: 2, Payload: 3, Metadata: 4, Records: 2, Objects: 1, ReplicaRecords: 1},
		Imported: AccountingTotals{Logical: 5, Payload: 6, Metadata: 7, Records: 3, Objects: 2, ReplicaRecords: 1},
	}
	total, err := addRangeAccounting(part, part)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []AccountingRange{{Bucket: bucket}, {Bucket: bucket, PrefixBits: 2}, {Bucket: bucket, PrefixBits: 3}, {Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}} {
		row := a.add(r)
		row.known, row.totals = true, part
		if r.PrefixBits == 0 {
			row.totals = total
		}
	}
	got, known, err := a.query(AccountingRange{Bucket: bucket, Start: ObjectID{0x60}, PrefixBits: 3})
	if err != nil || !known || got != (AccountingRangeTotals{}) {
		t.Fatal(got, known, err)
	}
}

// Scope registration may be incomplete before the range journal is replayed,
// while the ownership predicate itself is unchanged and its cache key is valid.
type stagedRangeStamp struct{ exactRangeStamp }

func (s stagedRangeStamp) OwnershipCheckpointKey() [32]byte {
	return sha256.Sum256([]byte("staged-range-startup-same-owner"))
}
func (s stagedRangeStamp) ChangedOwnershipRanges(previous any) ([]AccountingOwnershipChange, bool) {
	old, ok := previous.(stagedRangeStamp)
	if !ok {
		return nil, false
	}
	return s.exactRangeStamp.ChangedOwnershipRanges(old.exactRangeStamp)
}
func TestRangeStartupConfigurationPreservesCachedActiveScope(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	cache := filepath.Join(t.TempDir(), "cache")
	v, err := New(path, 8<<20, HDD)
	if err != nil {
		t.Fatal(err)
	}
	bucket := testID(1050)
	full := stagedRangeStamp{exactRangeStamp{bucket: bucket, split: true}}
	early := stagedRangeStamp{exactRangeStamp{bucket: bucket}}
	cfg := AccountingOptions{CachePath: cache, Stamp: full, Include: full.include}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	for _, id := range []ObjectID{{0x10}, {0x90}} {
		if _, e := testPut(v, Key{Bucket: bucket, Object: id}, []byte("restart exact child"), Options{Accepted: true}); e != nil {
			t.Fatal(e)
		}
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	child := AccountingRange{Bucket: bucket, PrefixBits: 1}
	want, known, err := v.QueryAccountingRange(child)
	if err != nil || !known {
		t.Fatal(known, err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	w, err := New(path, 0, HDD)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	before := w.IOStats()
	earlyCfg := cfg
	earlyCfg.Stamp = early
	earlyCfg.Include = early.include
	if ready, e := w.ConfigureAccounting(earlyCfg); e != nil || !ready {
		t.Fatal("early owner cache miss", ready, e)
	}
	if got, known, e := w.QueryAccountingRange(child); e != nil || !known || got != want {
		t.Fatal("early startup pruned cached fact before replay", got, known, e)
	}

	if ready, e := w.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("replayed owner cache miss", ready, e)
	}
	got, known, err := w.QueryAccountingRange(child)
	if err != nil || !known || got != want || w.IOStats() != before {
		t.Fatal("startup discarded active prefix or reread native records", got, known, err, before, w.IOStats())
	}
	if err = w.SetOwnershipFilter(early, early.include); err != nil {
		t.Fatal(err)
	}
	if _, known, err = w.QueryAccountingRange(child); err != nil || known {
		t.Fatal("normal completed partition retained obsolete scope", known, err)
	}
}

func TestRangeAccountingBasisUsesStoredAncestorsAndExactUsage(t *testing.T) {
	v, err := New(filepath.Join(t.TempDir(), "basis.stqr"), 4<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	bucket := testID(980)
	stamp := exactRangeStamp{bucket: bucket}
	if err = v.SetOwnershipFilter(stamp, stamp.include); err != nil {
		t.Fatal(err)
	}
	right := AccountingRange{Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}
	token, err := v.ObserveAccountingRange(right)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(token)
	if _, err = testPut(v, Key{Bucket: bucket, Object: ObjectID{0x10}}, []byte("ordinary"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = testRestore(v, Key{Bucket: bucket, Object: ObjectID{0x90}}, Info{}, func(func(uint64, io.Reader, uint64) error) error { return nil }, Options{Accepted: true, ImportShadow: true}); err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	for _, scope := range []AccountingRange{{Bucket: bucket, Start: ObjectID{0x99}, PrefixBits: 256}, {Bucket: bucket, Start: ObjectID{0x20}, PrefixBits: 256}, right} {
		view, known, err := v.QueryAccountingRangeBasis(scope)
		if err != nil || !known {
			t.Fatal(view, known, err)
		}
		wantScope := AccountingRange{Bucket: bucket}
		if scope.Start[0] >= 0x80 {
			wantScope = right
		}
		want, exact, err := v.QueryAccountingRangeUsage(wantScope, false)
		if err != nil || !exact || view.Scope != wantScope || view.Usage != want {
			t.Fatal(view, wantScope, want, exact, err)
		}
		if wantScope == right && view.Totals.Imported.Records != 1 {
			t.Fatal("imported counts omitted", view)
		}
		if view.Usage.Physical <= view.Totals.Ordinary.Payload+view.Totals.Imported.Payload {
			t.Fatal("metadata omitted", view)
		}
	}
	if v.IOStats() != before {
		t.Fatal("basis lookup read mmap/storage or synced")
	}
	point := AccountingRange{Bucket: bucket, Start: ObjectID{0x90}, PrefixBits: 256}
	p, err := v.ObserveAccountingRange(point)
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(p)
	// Observation is unknown, so the nearest STORED known ancestor stays right;
	// a known point can subsequently be seeded without changing hard queries.
	counts := rangeOracle(t, v, point)
	if err = v.SeedAccountingRange(p, counts); err != nil {
		t.Fatal(err)
	}
	view, known, err := v.QueryAccountingRangeBasis(point)
	if err != nil || !known || view.Scope != point || view.Totals != counts {
		t.Fatal(view, known, err)
	}
}

func TestRangeAccountingBasisRejectsUnknownCorruptAndInvalid(t *testing.T) {
	v, err := NewRAM(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	r := AccountingRange{Bucket: testID(981)}
	v.mu.Lock()
	v.accounting = nil
	v.mu.Unlock()
	if _, known, err := v.QueryAccountingRangeBasis(r); err != nil || known {
		t.Fatal(known, err)
	}
	v.mu.Lock()
	v.accounting = make(map[ID]bucketAllocation)
	v.rangeAccounting = newAccountingRangeIndex()
	v.mu.Unlock()
	if view, known, err := v.QueryAccountingRangeBasis(r); err != nil || !known || view.Scope != r || view.Totals != (AccountingRangeTotals{}) {
		t.Fatal(view, known, err)
	}
	v.mu.Lock()
	v.accounting[r.Bucket] = bucketAllocation{records: 1}
	v.mu.Unlock()
	if _, known, err := v.QueryAccountingRangeBasis(r); err != nil || known {
		t.Fatal(known, err)
	}
	v.mu.Lock()
	row := v.rangeAccounting.add(r)
	row.known = true
	row.totals.Ordinary = AccountingTotals{Payload: ^uint64(0), Metadata: 1, Records: 1}
	v.mu.Unlock()
	if _, known, err := v.QueryAccountingRangeBasis(r); !errors.Is(err, ErrCorrupt) || known {
		t.Fatal(known, err)
	}
	r.PrefixBits = 257
	if _, _, err := v.QueryAccountingRangeBasis(r); !errors.Is(err, ErrRange) {
		t.Fatal(err)
	}
}
