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

type cacheRangeRebindStamp struct {
	exactRangeStamp
	revision                       byte
	ordinaryOnly, invalidPartition bool
}

func (s cacheRangeRebindStamp) OwnershipCheckpointKey() [32]byte {
	b := append([]byte(nil), s.bucket[:]...)
	b = append(b, s.revision)
	for _, value := range []bool{s.split, s.excludeLeft, s.ordinaryOnly, s.invalidPartition} {
		if value {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	}
	return sha256.Sum256(b)
}
func (s cacheRangeRebindStamp) OwnershipForRange(r AccountingRange) (bool, bool, bool) {
	ordinary, imported, exact := s.exactRangeStamp.OwnershipForRange(r)
	return ordinary, imported && !s.ordinaryOnly, exact
}
func (s cacheRangeRebindStamp) include(k Key, imported bool) bool {
	return s.exactRangeStamp.include(k, imported) && (!s.ordinaryOnly || !imported)
}
func (s cacheRangeRebindStamp) AccountingRanges() []AccountingRange {
	if s.invalidPartition {
		return []AccountingRange{{Bucket: s.bucket, PrefixBits: 257}}
	}
	return s.exactRangeStamp.AccountingRanges()
}

func rangeCacheRebindFixture(t *testing.T, split bool) (*Volume, string, string, cacheRangeRebindStamp) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data")
	cache := filepath.Join(t.TempDir(), "accounting")
	v, err := New(path, 8<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	stamp := cacheRangeRebindStamp{exactRangeStamp: exactRangeStamp{bucket: testID(2400), split: split}, revision: 1}
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: stamp, Include: stamp.include}); err != nil || !ready {
		t.Fatal(ready, err)
	}
	for _, id := range []ObjectID{{0x10}, {0x90}} {
		if _, err := testPut(v, Key{Bucket: stamp.bucket, Object: id}, []byte("ordinary"), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := testRestore(v, Key{Bucket: stamp.bucket, Object: ObjectID{0xa0}}, Info{Length: 3}, func(write func(uint64, io.Reader, uint64) error) error {
		return write(0, bytes.NewReader([]byte("imp")), 3)
	}, Options{Accepted: true, ImportShadow: true}); err != nil {
		t.Fatal(err)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	return v, path, cache, stamp
}

func TestAccountingCacheReprojectsChangedOwnerWithoutObjectReads(t *testing.T) {
	v, path, cache, stamp := rangeCacheRebindFixture(t, true)
	wantAll := accountingUsage(t, v).All
	right := v.rangeAccounting.rows[AccountingRange{Bucket: stamp.bucket, Start: ObjectID{0x80}, PrefixBits: 1}].totals.Ordinary
	wantOwned := v.ownedUsage(map[ID]bucketAllocation{stamp.bucket: privateAccounting(right)}, v.accounting, v.sb)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	next := stamp
	next.revision, next.excludeLeft, next.ordinaryOnly = 2, true, true
	before := v.IOStats()
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: next, Include: next.include}); err != nil || !ready {
		t.Fatal("exact range facts could not rebind ownership", ready, err)
	}
	if after := v.IOStats(); after != before {
		t.Fatal("ownership rebind read/synced native storage", before, after)
	}
	got := accountingUsage(t, v)
	if !reflect.DeepEqual(got.All, wantAll) || !reflect.DeepEqual(got.Owned, wantOwned) {
		t.Fatal("old owned totals leaked through changed predicate", got, wantOwned)
	}
}

func TestAccountingCacheUnknownSplitRetainsFactsButStaysCold(t *testing.T) {
	v, path, cache, stamp := rangeCacheRebindFixture(t, false)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	next := stamp
	next.revision, next.excludeLeft, next.split = 2, true, true
	before := v.IOStats()
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: next, Include: next.include}); err != nil || ready || v.AccountingReady() {
		t.Fatal("unknown split became authoritative", ready, err)
	}
	if v.accounting == nil || v.rangeAccounting == nil || v.owned != nil {
		t.Fatal("validated physical facts were discarded or ownership guessed")
	}
	if total, known, err := v.QueryAccountingRange(AccountingRange{Bucket: stamp.bucket}); err != nil || !known || total.Ordinary.Records == 0 {
		t.Fatal("validated root facts were lost", total, known, err)
	}
	after := v.IOStats()
	if startupAccountingReadOps(after)-startupAccountingReadOps(before) > 1 || after.SyncOps != before.SyncOps {
		t.Fatal("configuration performed census/sync")
	}
	if err := v.WarmAccounting(context.Background()); err != nil || !v.AccountingReady() {
		t.Fatal("cold fallback failed", err)
	}
}

func TestAccountingCacheRebindRollbackOnInvalidPartition(t *testing.T) {
	v, path, cache, stamp := rangeCacheRebindFixture(t, true)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: stamp, Include: stamp.include}); err != nil || !ready {
		t.Fatal(ready, err)
	}
	oldRanges, oldEpoch, oldStamp := v.rangeAccounting, v.accountEpoch, v.ownerStamp
	want := accountingUsage(t, v)
	bad := stamp
	bad.revision, bad.invalidPartition = 3, true
	observed := false
	if _, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: bad, Include: bad.include, Observer: func(StorageSnapshot) { observed = true }}); !errors.Is(err, ErrRange) {
		t.Fatal("invalid partition was accepted", err)
	}
	if observed || !v.AccountingReady() || v.rangeAccounting != oldRanges || v.accountEpoch != oldEpoch || v.ownerStamp != oldStamp || !reflect.DeepEqual(accountingUsage(t, v), want) {
		t.Fatal("failed rebind damaged prior accounting or published observer")
	}
}

func TestAccountingCacheCorruptFactsCannotRebindOwnership(t *testing.T) {
	for _, badHeader := range []bool{false, true} {
		t.Run(map[bool]string{false: "checksum", true: "header"}[badHeader], func(t *testing.T) {
			v, path, cache, stamp := rangeCacheRebindFixture(t, true)
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(cache)
			if err != nil {
				t.Fatal(err)
			}
			if badHeader {
				b[8] ^= 1
				sum := sha256.Sum256(b[:len(b)-32])
				copy(b[len(b)-32:], sum[:])
			} else {
				b[len(b)-1] ^= 1
			}
			if err = os.WriteFile(cache, b, 0600); err != nil {
				t.Fatal(err)
			}
			v = reopenAccountingFile(t, path)
			stamp.revision++
			if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: stamp, Include: stamp.include}); err != nil || ready || v.accounting != nil || v.owned != nil {
				t.Fatal("invalid facts reused", ready, err)
			}
		})
	}
}

func TestAccountingCacheEmptyOptionalCutRestoresSidecarWithoutReads(t *testing.T) {
	v, path, cache, want := accountingCacheFixture(t)
	// Keep the already published sidecar, but model a cold close without an
	// embedded aggregate witness. The optional cut then contains no changed pages.
	v.mu.Lock()
	v.accountCachePath = ""
	v.mu.Unlock()
	if fact, err := v.CloseWithWritebackToken(ID{1}); err != nil || !fact.Complete || fact.AcceptedGeneration != fact.BaseCanonicalGeneration {
		t.Fatal(fact, err)
	}
	v = reopenAccountingFile(t, path)
	if v.deferred == nil || v.deferred.store.count != 0 || len(v.writebackAccounting) != 0 {
		t.Fatal("fixture did not restore an empty cut")
	}
	before := v.IOStats()
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || !ready {
		t.Fatal("empty cut hid exact sidecar", ready, err)
	}
	if after := v.IOStats(); after != before {
		t.Fatal("empty cut sidecar restore touched native storage", before, after)
	}
	if got := accountingUsage(t, v); !reflect.DeepEqual(got, want) {
		t.Fatal(got, want)
	}
}

func TestAccountingCacheNonemptyOptionalCutCannotUseCanonicalSidecar(t *testing.T) {
	v, path, cache, _ := accountingCacheFixture(t)
	v.mu.Lock()
	v.accountCachePath = ""
	v.mu.Unlock()
	if _, err := testPut(v, testKey(4900), []byte("unconfirmed tail"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.CloseWithWritebackToken(ID{2}); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	if v.deferred == nil || v.deferred.store.count == 0 || len(v.writebackAccounting) != 0 {
		t.Fatal("fixture lacks a changed accepted cut")
	}
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || ready || v.AccountingReady() {
		t.Fatal("changed cut reused canonical counts", ready, err)
	}
}

func TestAccountingCacheEmptyCutRejectsHiddenSameGenerationEdits(t *testing.T) {
	for _, kind := range []string{"free-page", "header"} {
		t.Run(kind, func(t *testing.T) {
			v, path, cache, _ := accountingCacheFixture(t)
			v.mu.Lock()
			v.accountCachePath = ""
			v.mu.Unlock()
			if _, err := v.CloseWithWritebackToken(ID{3}); err != nil {
				t.Fatal(err)
			}
			v = reopenAccountingFile(t, path)
			if v.sb.Generation != v.durableGeneration || v.deferred == nil || v.deferred.store.count != 0 {
				t.Fatal("fixture did not restore an unchanged empty cut")
			}
			v.mu.Lock()
			if kind == "header" {
				v.sb.Sequence++
			} else {
				err := v.deferred.store.put(v.limit-PageSize, make([]byte, PageSize), 1)
				if err != nil {
					v.mu.Unlock()
					t.Fatal(err)
				}
			}
			v.mu.Unlock()
			if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || ready || v.AccountingReady() {
				t.Fatal("generation alone authorized a changed cut", ready, err)
			}
		})
	}
}
