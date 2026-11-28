// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"math/rand"
	"path/filepath"
	"testing"
)

// Enumerate the canonical index independently after mixed record mutations.
// The maintained queries themselves must not read any backend metadata. Include
// ownership flips, terminal replica receipts and loss of an unsynced tail so
// ordinary and imported/replica kinds cannot silently disappear from the proof.
func TestRangeAccountingMixedPublicationAndCrashOracle(t *testing.T) {
	disk := newCrash(16 << 20)
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { v.Close() }()
	bucket := testID(1800)
	stamp := exactRangeStamp{bucket: bucket, split: true}
	cache := filepath.Join(t.TempDir(), "accounting")
	configure := func() {
		t.Helper()
		ready, e := v.ConfigureAccounting(AccountingOptions{CachePath: cache, Stamp: stamp, Include: stamp.include})
		if e != nil || !ready {
			t.Fatalf("exact cache/configuration: ready=%t err=%v", ready, e)
		}
	}
	configure()
	scopes := []AccountingRange{{Bucket: bucket}, {Bucket: bucket, PrefixBits: 1}, {Bucket: bucket, Start: ObjectID{0x80}, PrefixBits: 1}}
	check := func(step int) {
		t.Helper()
		for _, scope := range scopes {
			before := v.IOStats()
			got, known, e := v.QueryAccountingRange(scope)
			if e != nil || !known {
				t.Fatalf("step%d scope%+v unknown: %v", step, scope, e)
			}
			if after := v.IOStats(); after.ReadOps != before.ReadOps || after.ViewReadBytes != before.ViewReadBytes || after.SyncOps != before.SyncOps {
				t.Fatal("range query performed I/O", before, after)
			}
			want := rangeOracle(t, v, scope)
			if got != want {
				t.Fatalf("step%d scope%+v maintained=%+v canonical=%+v", step, scope, got, want)
			}
		}
		h, e := v.Open(false)
		if e != nil {
			t.Fatal(e)
		}
		want, e := h.StorageUsageWhere(stamp.includeKey(), true)
		h.Close()
		if e != nil {
			t.Fatal(e)
		}
		var got uint64
		for _, row := range v.storageSnapshot(v.accounting, v.owned, v.sb).Owned {
			got += row.Physical
		}
		if got != want {
			t.Fatalf("step%d owned quota=%d canonical=%d", step, got, want)
		}
	}
	rng := rand.New(rand.NewSource(180))
	for step := 0; step < 80; step++ {
		key := Key{Bucket: bucket, Object: ObjectID{byte(rng.Intn(8) * 32)}}
		id := testID(uint64(180000 + step))
		opt := Options{Accepted: true, RequestID: id}
		payload := bytes.Repeat([]byte{byte(step + 1)}, rng.Intn(96)+1)
		h, e := v.Open(true)
		if e != nil {
			t.Fatal(e)
		}
		switch step % 8 {
		case 0:
			_, e = h.Put(key, payload, opt)
		case 1:
			_, e = h.PutRange(key, uint64(rng.Intn(32)), payload, opt)
		case 2:
			_, e = h.Append(key, payload, opt)
		case 3:
			_, e = h.Trunc(key, uint64(rng.Intn(128)), opt)
		case 4:
			var old []byte
			old, _, e = h.Get(key)
			if errors.Is(e, ErrNotFound) {
				_, e = h.Put(key, payload, opt)
			} else if e == nil {
				opt.WholeObject = true
				_, e = h.CAS(key, 0, old, payload, opt)
			}
		case 5:
			e = h.Delete(key, opt)
		case 6:
			e = h.Purge(key)
		case 7:
			e = h.RestoreReplicaAbort(ReplicaRecord{State: ReplicaAborted, AbortStatus: 507, Binding: ReplicaBinding{Epoch: 1, Sequence: uint64(step + 1), SetHash: [32]byte{1}}, Request: RequestRecord{ID: id, Key: key, Fingerprint: [32]byte{byte(step + 1)}}}, Options{})
		}
		h.Close()
		if e != nil && !errors.Is(e, ErrNotFound) {
			t.Fatalf("step%d mutation%d: %v", step, step%8, e)
		}
		if step%11 == 10 {
			h, e = v.Open(true)
			if e != nil {
				t.Fatal(e)
			}
			e = h.ForgetRequest(testID(uint64(180000 + step - 3)))
			h.Close()
			if e != nil {
				t.Fatal(e)
			}
		}
		if step%16 == 15 {
			stamp.excludeLeft = !stamp.excludeLeft
			if e = v.SetOwnershipFilter(stamp, stamp.include); e != nil {
				t.Fatal(e)
			}
		}
		check(step)
		if step%40 == 39 {
			if e = v.Sync(); e != nil {
				t.Fatal(e)
			}
			if _, e = testPut(v, Key{Bucket: bucket, Object: ObjectID{0xff, byte(step)}}, []byte("unconfirmed tail"), Options{Accepted: true}); e != nil {
				t.Fatal(e)
			}
			if e = v.Close(); e != nil {
				t.Fatal(e)
			}
			disk = disk.crash()
			v, e = Open(disk, OpenOptions{})
			if e != nil {
				t.Fatal(e)
			}
			configure()
			check(step)
		}
	}
}
