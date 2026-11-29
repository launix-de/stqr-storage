// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"os"
	"testing"
)

// Make enumeration of the existing pending tail impossible while retaining
// point reads, indexed flag lookups and append-only bookkeeping. A new small
// mutation must not reread every pending page just to predict Close headroom.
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
	if store.log == nil || store.count <= uint64(deferredPageLimit) {
		t.Fatal("fixture must spill beyond bounded cache", store.count)
	}
	original := store.log
	appendOnly, err := os.OpenFile(original.Name(), os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	store.log = appendOnly
	t.Cleanup(func() {
		if !v.closed {
			store.log = original
			_, _ = original.Seek(0, io.SeekEnd)
			_ = appendOnly.Close()
			_ = v.Close()
		}
	})
	// Prove that a real full pending-page iterator cannot work through this FD.
	if err = store.eachSorted(func(uint64, byte, []byte) error { return nil }); err == nil {
		t.Fatal("fixture allowed forbidden pending enumeration")
	}
	syncs := d.syncs
	_, mutationErr := testPut(v, testKey(2), []byte("independent small write"), Options{Accepted: true})
	store.log = original
	if _, err = original.Seek(0, io.SeekEnd); err != nil {
		t.Fatal(err)
	}
	if err = appendOnly.Close(); err != nil {
		t.Fatal(err)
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
