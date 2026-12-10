// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"testing"
)

func TestKeyMembershipMissingReceiptsAvoidIndexReads(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	defer v.Close()
	if _, err := testAppend(v, testKey(1), []byte("live"), Options{Accepted: true, RequestID: testID(1)}); err != nil {
		t.Fatal(err)
	}
	// Materialize the fixture's index so the negative control measures actual
	// backend reads rather than reads satisfied by private accepted pages.
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	probe := func(id ID) {
		t.Helper()
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if _, found, err := h.OperationStatus(id); err != nil || found {
			t.Fatalf("receipt: found=%v err=%v", found, err)
		}
		if _, found, err := h.ReplicaStatus(id); err != nil || found {
			t.Fatalf("replica: found=%v err=%v", found, err)
		}
	}
	reads := func() uint64 {
		s := v.IOStats()
		return s.ReadBytes + s.ViewReadBytes
	}
	before := reads()
	probe(testID(999))
	if reads() == before {
		t.Fatal("unknown membership skipped the authoritative index")
	}
	if err := v.WarmKeyMembership(context.Background()); err != nil {
		t.Fatal(err)
	}
	before = reads()
	for i := uint64(1000); i < 1128; i++ {
		probe(testID(i))
	}
	if delta := reads() - before; delta != 0 {
		t.Fatalf("proven-absent receipts read %d backend bytes", delta)
	}
	// False positives are conservative: they must still perform real lookups.
	for i := range v.keyMembership.Load().words {
		v.keyMembership.Load().words[i].Store(^uint64(0))
	}
	before = reads()
	probe(testID(999))
	if reads() == before {
		t.Fatal("positive hint skipped the authoritative index")
	}
	v.invalidateKeyMembership()
	before = reads()
	probe(testID(999))
	if reads() == before {
		t.Fatal("invalidated membership skipped the authoritative index")
	}
}

func TestKeyMembershipReceiptLookupsTrackPublishedWrites(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	defer v.Close()
	if err := v.WarmKeyMembership(context.Background()); err != nil {
		t.Fatal(err)
	}
	request := testID(22)
	key := testKey(2)
	if _, err := testAppend(v, key, []byte("accepted"), Options{Accepted: true, RequestID: request}); err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if result, found, err := h.OperationStatus(request); err != nil || !found || result.Info.Length != 8 {
		t.Fatalf("published receipt: %+v found=%v err=%v", result, found, err)
	}
	record := ReplicaRecord{State: ReplicaAborted, AbortStatus: 507,
		Binding: ReplicaBinding{Epoch: 1, Sequence: 4, SetHash: [32]byte{1}},
		Request: RequestRecord{ID: testID(23), Key: key, Fingerprint: [32]byte{5}}}
	if err := h.RestoreReplicaAbort(record, Options{}); err != nil {
		t.Fatal(err)
	}
	if result, found, err := h.ReplicaStatus(record.Request.ID); err != nil || !found || result.State != ReplicaAborted || result.AbortStatus != 507 {
		t.Fatalf("published replica: %+v found=%v err=%v", result, found, err)
	}
}
