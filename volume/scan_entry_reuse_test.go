// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
)

func TestNativeScanReusesLocatedEntries(t *testing.T) {
	const count = 192 // Deliberately exceeds both the cache and one B-tree leaf.
	for _, mode := range []string{"objects", "bucket", "requests"} {
		t.Run(mode, func(t *testing.T) {
			v, _ := memoryVolume(t, 8<<20)
			defer v.Close()
			want := make(map[Key]Info)
			for i := uint64(1); i <= count; i++ {
				k := testKey(i)
				info, err := testAppend(v, k, []byte{byte(i)}, Options{RequestID: testID(i)})
				if err != nil {
					t.Fatal(err)
				}
				want[k] = info.Info
			}
			v.SetCacheLimits(2, 1024)
			before := v.IOStats()
			h, err := v.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "requests" {
				rows, err := h.ScanRequestRecords(nil, count+1)
				if err != nil || len(rows) != count {
					t.Fatalf("requests=%d err=%v", len(rows), err)
				}
				seen := make(map[ID]bool)
				for _, row := range rows {
					if seen[row.ID] || want[row.Key] != row.Result.Info || row.Fingerprint == ([32]byte{}) {
						t.Fatalf("incorrect receipt: %+v", row)
					}
					seen[row.ID] = true
				}
			} else {
				var rows []ObjectRecord
				if mode == "bucket" {
					rows, err = h.ScanBucketObjects(testKey(1).Bucket, nil, count+1)
				} else {
					rows, err = h.ScanObjects(nil, count+1)
				}
				if err != nil || len(rows) != count {
					t.Fatalf("objects=%d err=%v", len(rows), err)
				}
				for _, row := range rows {
					if info, ok := want[row.Key]; !ok || info != row.Info {
						t.Fatalf("incorrect object: %+v", row)
					}
					delete(want, row.Key)
				}
				if len(want) != 0 {
					t.Fatal("missing objects")
				}
			}
			h.Close()
			after := v.IOStats()
			accessed := after.ReadBytes - before.ReadBytes + after.ViewReadBytes - before.ViewReadBytes
			// One traversal plus native descriptors fits comfortably. Repeating a
			// two-level lookup for every located record exceeds 1 MiB here.
			if accessed > 256<<10 {
				t.Fatalf("scan reread located entries: %d backend/view bytes", accessed)
			}
			t.Logf("%d records: %d backend/view bytes", count, accessed)
		})
	}
}

func TestLocatedScanStillRejectsCorruptDescriptors(t *testing.T) {
	for _, mode := range []string{"objects", "bucket", "requests"} {
		t.Run(mode, func(t *testing.T) {
			v, d := memoryVolume(t, 1<<20)
			defer v.Close()
			k := testKey(1)
			if _, err := testAppend(v, k, []byte("x"), Options{RequestID: testID(1)}); err != nil {
				t.Fatal(err)
			}
			v.SetCacheLimits(-1, 1)
			key := objectKey(k)
			pointer, err := v.lookup(key)
			if mode == "requests" {
				pointer, err = v.receiptPointer(testID(1))
			}
			if err != nil || pointer == 0 {
				t.Fatal(pointer, err)
			}
			if _, err = d.WriteAt([]byte("BAD!"), int64(pointer)); err != nil {
				t.Fatal(err)
			}
			h, err := v.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			switch mode {
			case "objects":
				_, err = h.ScanObjects(nil, 8)
			case "bucket":
				_, err = h.ScanBucketObjects(k.Bucket, nil, 8)
			case "requests":
				_, err = h.ScanRequestRecords(nil, 8)
			}
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("corrupt descriptor accepted: %v", err)
			}
		})
	}
}

func TestScanValidatesDescriptorOutsideCache(t *testing.T) {
	for _, size := range []int{8, 4096} {
		v, d := memoryVolume(t, 4<<20)
		k := testKey(1)
		if _, err := testPut(v, k, make([]byte, size), Options{}); err != nil {
			t.Fatal(err)
		}
		o, err := v.loadObject(k)
		if err != nil {
			t.Fatal(err)
		}
		// Change a byte covered by the descriptor CRC after warming the LRU.
		at := o.Base + o.Size - 1
		var b [1]byte
		if _, err = d.ReadAt(b[:], int64(at)); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 1
		if _, err = d.WriteAt(b[:], int64(at)); err != nil {
			t.Fatal(err)
		}
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = h.ScanObjects(nil, 1); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("size %d: %v", size, err)
		}
		h.Close()
		v.Close()
	}
}
