// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"testing"
)

func TestInheritedReservationRetryDropsPackedNeighbourProof(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	neighbour, key := testKey(1130), testKey(1131)
	if _, err := testPut(v, neighbour, []byte("old"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	opts := Options{Accepted: true}
	r, err := v.BeginPayload(key, PayloadPut, 0, 3, opts, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if _, err = r.WriteAt([]byte("new"), 0); err != nil {
		t.Fatal(err)
	}
	if err = r.Seal(); err != nil {
		t.Fatal(err)
	}
	opts = opts.WithPayloadReservation(r)
	reject := false
	if err = v.SetAdmission(func(StorageChange) (uint64, error) {
		if reject {
			return 0, &StripeRequirementsError{Writes: []stripelock.Index{17}}
		}
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	reject = true
	guard := stripelock.Lock(stripelock.Object(key.Bucket, key.Object))
	h, err := v.OpenGuarded(true, guard)
	if err != nil {
		guard.Close()
		t.Fatal(err)
	}
	_, err = h.PutReader(key, io.NewSectionReader(r, 0, 3), 3, opts)
	h.Close()
	guard.Close()
	var required *StripeRequirementsError
	if !errors.As(err, &required) {
		t.Fatal("expected inherited mask unwind", err)
	}
	r.mu.Lock()
	stale := r.preparedTail != nil || r.preparedHead != nil || r.preparedTailGuard != nil || r.preparedTailCredit != nil
	r.mu.Unlock()
	if stale {
		t.Fatal("guard-bound packed-page proof survived inherited retry")
	}
	reject = false
	if _, err = testPutRange(v, neighbour, 0, []byte("NOW"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Publish(nil); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, neighbour, []byte("NOW"))
	mustGet(t, v, key, []byte("new"))
}
