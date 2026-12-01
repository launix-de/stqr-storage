// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"reflect"
	"testing"
)

func TestAccountingCacheNormalizesEmptyOwnedBucketAfterPhysicalRemoval(t *testing.T) {
	v, path, cache, want := accountingCacheFixture(t)
	empty := testID(99991)
	v.mu.Lock()
	if _, exists := v.accounting[empty]; exists {
		t.Fatal("fixture bucket unexpectedly exists")
	}
	v.owned[empty] = bucketAllocation{}
	v.mu.Unlock()
	// The current writer drops this row so future caches remain compatible with
	// older readers. Reinsert its exact legacy representation for the read test.
	if err := v.SaveAccountingCache(); err != nil {
		t.Fatal(err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	n, m := binary.LittleEndian.Uint64(b[88:96]), binary.LittleEndian.Uint64(b[96:104])
	if m != uint64(len(v.owned)-1) {
		t.Fatal("writer retained redundant empty owned row", m, len(v.owned))
	}
	end := accountingCacheHeader + int(n+m)*accountingCacheEntry
	entry := make([]byte, accountingCacheEntry)
	copy(entry, empty[:])
	b = append(b[:end], append(entry, b[end:len(b)-32]...)...)
	binary.LittleEndian.PutUint64(b[96:104], m+1)
	sum := sha256.Sum256(b)
	b = append(b, sum[:]...)
	if err = os.WriteFile(cache, b, 0600); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	before := v.IOStats()
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || !ready {
		t.Fatal("redundant empty owned row discarded exact cache", ready, err)
	}
	if v.IOStats() != before {
		t.Fatal("empty-row normalization read or synced native storage", before, v.IOStats())
	}
	if _, remains := v.owned[empty]; remains {
		t.Fatal("empty orphan owned row was not normalized")
	}
	if got := accountingUsage(t, v); !reflect.DeepEqual(got, want) {
		t.Fatal("normalization changed accounting", got, want)
	}
}

func TestAccountingCacheEmptyOwnedRowCannotHideNonzeroRangeFacts(t *testing.T) {
	v, path, cache, _ := accountingCacheFixture(t)
	empty := testID(99991)
	v.mu.Lock()
	v.owned[empty] = bucketAllocation{}
	row := v.rangeAccounting.add(AccountingRange{Bucket: empty})
	row.totals.Ordinary = AccountingTotals{Logical: 1, Payload: 1, Records: 1, Objects: 1}
	v.rangeAccounting.setKnown(row, true)
	v.mu.Unlock()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || ready || v.accounting != nil || v.owned != nil {
		t.Fatal("contradictory nonzero range facts accepted", ready, err)
	}
}

func TestAccountingCacheRejectsNonemptyOwnedBucketWithoutPhysicalRow(t *testing.T) {
	for _, kind := range []string{"logical", "payload", "metadata", "records", "objects"} {
		t.Run(kind, func(t *testing.T) {
			v, path, cache, _ := accountingCacheFixture(t)
			a := bucketAllocation{}
			switch kind {
			case "logical":
				a.logical = 1
			case "payload":
				a.payload = 1
			case "metadata":
				a.metadata = 1
			case "records":
				a.records = 1
			case "objects":
				a.objects = 1
			}
			v.mu.Lock()
			v.owned[testID(99991)] = a
			v.mu.Unlock()
			if err := v.SaveAccountingCache(); err != nil {
				t.Fatal(err)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
			v = reopenAccountingFile(t, path)
			if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || ready || v.accounting != nil || v.owned != nil {
				t.Fatal("nonempty unmatched ownership accepted", ready, err)
			}
		})
	}
}

func TestAccountingCacheEmptyOwnedNormalizationDoesNotPermitDuplicateIDs(t *testing.T) {
	v, path, cache, _ := accountingCacheFixture(t)
	v.mu.Lock()
	v.owned[testID(99991)] = bucketAllocation{}
	v.mu.Unlock()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	n, m := binary.LittleEndian.Uint64(b[88:96]), binary.LittleEndian.Uint64(b[96:104])
	if m < 2 {
		t.Fatal("fixture lacks two owned rows")
	}
	first := accountingCacheHeader + int(n)*accountingCacheEntry
	copy(b[first+accountingCacheEntry:first+accountingCacheEntry+16], b[first:first+16])
	sum := sha256.Sum256(b[:len(b)-32])
	copy(b[len(b)-32:], sum[:])
	if err = os.WriteFile(cache, b, 0600); err != nil {
		t.Fatal(err)
	}
	v = reopenAccountingFile(t, path)
	if ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}); err != nil || ready || v.accounting != nil || v.owned != nil {
		t.Fatal("duplicate cache IDs accepted", ready, err)
	}
}
