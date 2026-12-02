// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestPendingReplicaScanRetainsAbortedOutboxThroughRestart(t *testing.T) {
	v, disk := memoryVolume(t, 8<<20)
	defer func() { v.Close() }()
	key, id := testKey(17), testID(81)
	binding := ReplicaBinding{Epoch: 1, Sequence: 2, SetHash: [32]byte{3}}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.PrepareMutation(opPut, key, 0, 3, bytes.NewReader([]byte("new")), nil, Options{RequestID: id}, binding)
	if err == nil {
		err = h.AbortReplicaPending(id, binding, 409)
	}
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	for iteration := 0; iteration < 2; iteration++ {
		h, err = v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		err = h.ScanPendingReplicas(func(record ReplicaRecord) error {
			count++
			if record.Request.ID != id || record.State != ReplicaAborted || record.AbortStatus != 409 {
				t.Fatalf("lost aborted outbox: %+v", record)
			}
			// The consumer may reenter the same handle; no metadata/handle lock
			// survives the bounded scan page into a caller callback.
			_, found, e := h.ReplicaStatus(id)
			if e == nil && !found {
				t.Fatal("outbox receipt missing")
			}
			return e
		})
		h.Close()
		if err != nil || count != 1 {
			t.Fatal("valid pending abort rejected", iteration, count, err)
		}
		if iteration == 0 {
			v = reopen(t, v, disk)
		}
	}
	h, err = v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.FinishReplicaAbort(id, binding)
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	count := 0
	err = h.ScanPendingReplicas(func(ReplicaRecord) error { count++; return nil })
	if err != nil || count != 0 {
		t.Fatal("finished outbox retained", count, err)
	}
}
