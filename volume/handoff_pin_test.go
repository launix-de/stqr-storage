// SPDX-License-Identifier: GPL-3.0-only
package volume

import "testing"

func TestHandoffPinTracksOnlyItsKey(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	a, b := testKey(1), testKey(2)
	put := func(k Key, data string) {
		t.Helper()
		if _, err := testPut(v, k, []byte(data), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	put(a, "old")
	pin, err := v.PinRead(a, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	put(b, "new")
	if !pin.Valid() {
		t.Fatal("unrelated write invalidated transfer")
	}
	put(a, "new")
	if pin.Valid() {
		t.Fatal("same-size overwrite left a stale transfer valid")
	}
	put(a, "old")
	if pin.Valid() {
		t.Fatal("restoring the bytes revived an old transfer")
	}
}

func TestLiveHandoffPrioritizesWritesAndKeepsRacingUpdates(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	k := testKey(88)
	put := func(s string) {
		t.Helper()
		if _, err := testPut(v, k, []byte(s), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	put("old")
	token, err := v.ObserveAccountingRange(AccountingRange{Bucket: k.Bucket})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.ReleaseAccountingRange(token); err != nil {
			t.Error(err)
		}
	}()
	if err = v.WatchRangeChanges(token); err != nil {
		t.Fatal(err)
	}
	put("before")
	put("pinned")
	if hot, n, ok := v.NextRangeChange(token); !ok || hot != k.Object || n.Previous != 3 {
		t.Fatal(hot, n, ok)
	}
	put("racing")
	v.SentRangeObject(&token, k.Object, 6)
	changed, err := v.TakeRangeChanges(&token)
	if err != nil || len(changed) != 1 || changed[k.Object].Previous != 6 {
		t.Fatal(changed, err)
	}
	if !v.AccountingRangeUnchanged(token) {
		t.Fatal("invalid observation")
	}
	put("latest")
	if v.AccountingRangeUnchanged(token) {
		t.Fatal("accepted obsolete snapshot")
	}
}
