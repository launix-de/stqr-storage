// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

// A new small mutation must not walk every pending page (direct or retained)
// just to predict Close headroom; only point lookups are allowed.
func TestOptionalWritebackAdmissionDoesNotEnumeratePendingTail(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(32 << 20)}
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0x6d}, 6<<20)
	if _, err = testPut(v, testKey(1), payload, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	store := v.deferred.store
	if store.count < 1024 {
		t.Fatal("fixture must leave a large pending tail", store.count)
	}
	walks := store.walks
	syncs := d.syncs
	_, mutationErr := testPut(v, testKey(2), []byte("independent small write"), Options{Accepted: true})
	if store.walks != walks {
		t.Fatal("ordinary admission enumerated the pending tail", store.walks-walks)
	}
	if mutationErr != nil {
		t.Fatal("ordinary admission enumerated pending tail", mutationErr)
	}
	if d.syncs != syncs {
		t.Fatal("admission requested Sync")
	}
	fact, err := v.CloseWithWritebackToken(ID{0x44})
	if err != nil || !fact.Complete {
		t.Fatal("Close after bounded admission", fact, err)
	}
	if d.syncs != syncs {
		t.Fatal("ordinary Close requested Sync")
	}
	reopened, err := Open(d, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	mustGet(t, reopened, testKey(1), payload)
	mustGet(t, reopened, testKey(2), []byte("independent small write"))
}
