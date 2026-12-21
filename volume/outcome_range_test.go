// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"fmt"
	"testing"
)

func TestRangeOutcomesSurviveReplay(t *testing.T) {
	for _, count := range []int{0, 512} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			v, d := memoryVolume(t, 16<<20)
			key := testKey(9)
			r := AccountingRange{Bucket: key.Bucket, Start: key.Object, PrefixBits: 256}
			for i := 1; i <= count; i++ {
				k := testKey(uint64(i + 10))
				if i%2 == 0 {
					k.Bucket = testID(uint64(i + 20))
				}
				if _, err := testAppend(v, k, []byte("other"), Options{RequestID: testID(uint64(i))}); err != nil {
					t.Fatal(err)
				}
			}
			req := Options{RequestID: testID(1001)}
			result, err := testAppend(v, key, []byte("once"), req)
			if err != nil {
				t.Fatal(err)
			}
			h, _ := v.Open(true)
			abort := ReplicaRecord{State: ReplicaAborted, AbortStatus: 507, Binding: ReplicaBinding{Epoch: 1, Sequence: 4, SetHash: [32]byte{1}}, Request: RequestRecord{ID: testID(1002), Key: key, Fingerprint: [32]byte{5}}}
			if err = h.RestoreReplicaAbort(abort, Options{}); err != nil {
				t.Fatal(err)
			}
			h.Close()
			v = reopen(t, v, d)
			h, _ = v.Open(true)
			before := v.IOStats()
			rows, err := h.ScanRequestRange(r, nil, 64)
			if err != nil || len(rows) != 1 || rows[0].ID != req.RequestID {
				t.Fatal(rows, err)
			}
			failures, err := h.ScanAbortRange(r, nil, 64)
			if err != nil || len(failures) != 1 || failures[0].AbortStatus != 507 {
				t.Fatal(failures, err)
			}
			after := v.IOStats()
			reads := after.ReadOps + after.ViewReadOps - before.ReadOps - before.ViewReadOps
			t.Logf("unrelated=%d reads=%d", count, reads)
			if reads > 16 {
				t.Fatal("range lookup read unrelated descriptors")
			}
			if again, err := h.Append(key, []byte("once"), req); err != nil || again != result {
				t.Fatal(again, err)
			}
			if err = h.ForgetRequests([]ID{req.RequestID, abort.Request.ID}); err != nil {
				t.Fatal(err)
			}
			h.Close()
			v = reopen(t, v, d)
			h, _ = v.Open(false)
			defer h.Close()
			if rows, err = h.ScanRequestRange(r, nil, 64); err != nil || len(rows) != 0 {
				t.Fatal(rows, err)
			}
			if failures, err = h.ScanAbortRange(r, nil, 64); err != nil || len(failures) != 0 {
				t.Fatal(failures, err)
			}
		})
	}
}

func TestOutcomeBackfillAfterUpgrade(t *testing.T) {
	v, d := memoryVolume(t, 16<<20)
	old := v.Header()
	old.Format = 7
	v.mu.Lock()
	err := v.publish(old)
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 130; i++ {
		if _, err = testAppend(v, testKey(uint64(i)), []byte("before"), Options{RequestID: testID(uint64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	v = reopen(t, v, d)
	if v.Header().OutcomeRoot != 0 || v.Header().OutcomeBackfill == 0 {
		t.Fatal("unexpected startup inventory")
	}
	if _, err = testAppend(v, testKey(1), []byte("after"), Options{RequestID: testID(131)}); err != nil {
		t.Fatal(err)
	}
	if err = v.EnsureOutcomeIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	v = reopen(t, v, d)
	h, _ := v.Open(false)
	defer h.Close()
	r := AccountingRange{Bucket: testKey(1).Bucket}
	var after *RequestRecord
	n := 0
	for {
		page, err := h.ScanRequestRange(r, after, 13)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		n += len(page)
		after = &page[len(page)-1]
	}
	if n != 131 {
		t.Fatal(n)
	}
}
