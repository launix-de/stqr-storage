// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"errors"
	"testing"
)

func TestScanBucketContextAcceptedPageAndBounds(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	defer v.Close()
	bucket := testID(71)
	for _, b := range []ID{bucket, testID(72)} {
		for _, n := range []byte{0, 1, 2, 127, 255} {
			if _, err := testPut(v, Key{Bucket: b, Object: ObjectID{n}}, []byte{n}, Options{Accepted: true}); err != nil {
				t.Fatal(err)
			}
		}
	}
	before := v.IOStats()
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	rows, err := h.ScanBucketObjectsContext(context.Background(), bucket, nil, 2)
	if err != nil || len(rows) != 2 || rows[0].Key.Object[0] != 0 || rows[1].Key.Object[0] != 1 {
		t.Fatal(rows, err)
	}
	after := rows[1].Key.Object
	rows, err = h.ScanBucketRangeContext(context.Background(), bucket, ObjectID{1}, ObjectID{128}, false, &after, 10)
	if err != nil || len(rows) != 2 || rows[0].Key.Object[0] != 2 || rows[1].Key.Object[0] != 127 {
		t.Fatal(rows, err)
	}
	for _, r := range rows {
		info, e := h.Stat(r.Key)
		if e != nil || info != r.Info {
			t.Fatal(info, r, e)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	beforeCancelled := v.IOStats()
	if rows, err = h.ScanBucketObjectsContext(ctx, bucket, nil, 10); !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatal(rows, err)
	}
	afterCancelled := v.IOStats()
	if afterCancelled.ReadOps != beforeCancelled.ReadOps || afterCancelled.ViewReadOps != beforeCancelled.ViewReadOps {
		t.Fatal("already cancelled scan touched storage", beforeCancelled, afterCancelled)
	}
	if rows, err = h.ScanBucketObjectsContext(nil, bucket, nil, 10); !errors.Is(err, ErrRange) || rows != nil {
		t.Fatal(rows, err)
	}
	// Cancellation never steals the caller's handle or requests persistence.
	if _, err = h.Stat(Key{Bucket: bucket, Object: ObjectID{2}}); err != nil {
		t.Fatal(err)
	}
	current := v.IOStats()
	if current.SyncOps != before.SyncOps || current.WriteOps != before.WriteOps {
		t.Fatal("scan wrote/synced", before, current)
	}
}
