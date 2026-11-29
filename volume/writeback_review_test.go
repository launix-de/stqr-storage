// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"reflect"
	"testing"
)

func TestReviewOptionalWritebackDoesNotMaskCanonicalRootCorruption(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, testKey(1), []byte("confirmed"), Options{}); err != nil {
		t.Fatal(err)
	}
	root := v.Header().ObjectRoot
	if _, err = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, testKey(2), []byte("new accepted object"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = v.CloseWithWritebackToken(ID{9}); err != nil {
		t.Fatal(err)
	}
	positive, openErr := Open(&crashIO{live: bytes.Clone(d.live)}, OpenOptions{})
	if openErr != nil {
		t.Fatal("positive optional restore", openErr)
	}
	defer positive.Close()
	if _, ok := positive.RestoredWritebackFact(); !ok {
		t.Fatal("positive control did not restore optional cut")
	}
	// The optional payload is intact. Damage only a strict canonical root byte.
	d.live[root] ^= 0x40
	control := &crashIO{live: bytes.Clone(d.live)}
	clear(control.live[2*PageSize : 4*PageSize])
	if _, err = Open(control, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatal("negative control lacks strict root failure", err)
	}
	recovered, err := Open(d, OpenOptions{})
	if err == nil {
		fact, ok := recovered.RestoredWritebackFact()
		t.Fatalf("optional cut masked strict canonical root corruption: fact=%+v restored=%v", fact, ok)
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestReviewOptionalWritebackPreservesOpenCacheLimits(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = v.CloseWithWritebackToken(ID{2}); err != nil {
		t.Fatal(err)
	}
	for _, entries := range []int{2, -1} {
		opts := OpenOptions{CacheEntries: entries, CacheBytes: 8192}
		expected := newVolume(d, v.sb, opts).nodes
		restored, err := Open(&crashIO{live: bytes.Clone(d.live)}, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()
		if _, ok := restored.RestoredWritebackFact(); !ok {
			t.Fatal("optional restore missing")
		}
		if restored.nodes.limit != expected.limit {
			t.Fatalf("Open cache configuration lost: entries=%d got limit=%d want limit=%d", entries, restored.nodes.limit, expected.limit)
		}
	}
}

func TestReviewAccountingBootstrapRetriesAfterObservation(t *testing.T) {
	v, name, path, _ := accountingCacheFixture(t)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	n := binary.LittleEndian.Uint64(raw[88:]) + binary.LittleEndian.Uint64(raw[96:])
	raw = bytes.Clone(raw[:104+56*n])
	copy(raw, "STQRAC01")
	sum := sha256.Sum256(raw)
	raw = append(raw, sum[:]...)
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	v, err = New(name, 0, HDD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	include := func(k Key, imported bool) bool {
		calls++
		if calls == 1 {
			cancel()
		}
		return cacheInclude(k, imported)
	}
	ready, err := v.ConfigureAccounting(AccountingOptions{CachePath: path, Stamp: cacheOwnershipStamp(1), Include: include})
	if err != nil || !ready {
		t.Fatal("legacy quota startup", ready, err)
	}
	first, err := v.ObserveAccountingRange(AccountingRange{Bucket: testID(1), PrefixBits: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(first)
	if err = v.WarmAccounting(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation fixture", err)
	}
	before := accountingUsage(t, v)
	if v.accountProgress == nil {
		t.Fatal("cancelled bootstrap did not retain progress")
	}
	second, err := v.ObserveAccountingRange(AccountingRange{Bucket: testID(2), PrefixBits: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(second)
	for attempt := 0; attempt < 3; attempt++ {
		err = v.WarmAccounting(context.Background())
		if err == nil {
			for _, scope := range []AccountingRange{first.Range, second.Range} {
				if _, known, queryErr := v.QueryAccountingRange(scope); queryErr != nil || !known {
					t.Fatal("retry did not rebuild observation", scope, known, queryErr)
				}
			}
			if !reflect.DeepEqual(accountingUsage(t, v), before) {
				t.Fatal("retry changed exact quota")
			}
			return
		}
		if !errors.Is(err, ErrBusy) {
			t.Fatal(err)
		}
	}
	t.Fatal("bootstrap remains permanently busy after an observation changed its scope")
}
