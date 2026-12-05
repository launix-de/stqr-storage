// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestPayloadReservationSkipsPendingCheckpointPage(t *testing.T) {
	v, _ := mappedTestVolume(t, 32<<20)
	v.mu.Lock()
	if err := v.beginDeferred(); err != nil {
		v.mu.Unlock()
		t.Fatal(err)
	}
	tx := v.transaction()
	_, _, blocked, err := tx.findSpace(PageSize, PageSize, false, dataStart)
	tx.close()
	if err == nil {
		err = v.deferred.store.put(blocked, bytes.Repeat([]byte{'O'}, PageSize), dirtyFree)
	}
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	r, err := v.BeginPayload(testKey(2390), PayloadPut, 0, PageSize, Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if overlap(r.region, allocation{off: blocked, n: PageSize}) {
		t.Fatalf("reserved payload on pending checkpoint page %d", blocked)
	}
}

func TestPayloadReservationSkipsInFlightCheckpointPage(t *testing.T) {
	v, _ := mappedTestVolume(t, 32<<20)
	v.mu.Lock()
	tx := v.transaction()
	_, _, blocked, err := tx.findSpace(PageSize, PageSize, false, dataStart)
	tx.close()
	if err == nil {
		v.fence = &writeFence{reserved: []allocation{{off: blocked, n: PageSize}}}
	}
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	r, err := v.BeginPayload(testKey(2391), PayloadPut, 0, PageSize, Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if overlap(r.region, allocation{off: blocked, n: PageSize}) {
		t.Fatalf("reserved payload on in-flight checkpoint page %d", blocked)
	}
}
