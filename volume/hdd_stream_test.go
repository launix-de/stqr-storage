// SPDX-License-Identifier: GPL-3.0-only
package volume

import "testing"

func streamDisk(t *testing.T, size int64) *Volume {
	t.Helper()
	d, err := NewMemory(size)
	if err != nil {
		t.Fatal(err)
	}
	v, err := Format(d, FormatOptions{Class: HDD})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestHDDStreamLayout(t *testing.T) {
	v := streamDisk(t, 144<<20)
	data := make([]byte, BlockSize)
	var start, prev uint64
	var gaps, inside int
	for i := uint64(0); i < 68; i++ {
		key := testKey(68 - i)
		data[0] = byte(i + 1)
		if _, err := testPut(v, key, data, Options{Accepted: true}); err != nil {
			t.Fatal(i, err)
		}
		obj, err := v.loadObject(key)
		if err != nil || len(obj.Spans) == 0 {
			t.Fatal(i, err)
		}
		loc := obj.Spans[0].Location
		if i == 0 {
			start = loc
		} else if loc != prev+BlockSize {
			gaps++
		}
		if obj.Base >= start && obj.Base < start+hddWindow {
			inside++
		}
		prev = loc
	}
	t.Logf("68 MiB, gaps=%d descriptors inside first 64 MiB=%d", gaps, inside)
	if gaps != 0 || inside != 0 {
		t.Fail()
	}
}

func TestHDDReservationWrap(t *testing.T) {
	v := streamDisk(t, 8<<20)
	reserve := func(i uint64) *PayloadReservation {
		r, err := v.BeginPayload(testKey(i), PayloadPut, 0, BlockSize, Options{Accepted: true}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	a := reserve(1)
	first := a.region
	if err := a.Abort(); err != nil {
		t.Fatal(err)
	}
	b := reserve(2)
	defer b.Abort()
	if b.region.off != first.off+first.n {
		t.Fatal("reused earlier hole", b.region, first)
	}
	v.payloadNext, v.payloadEnd = v.Identity().Size, v.Identity().Size
	c := reserve(3)
	defer c.Abort()
	if c.region.off != first.off || overlap(c.region, b.region) {
		t.Fatal(c.region, b.region, first)
	}
}

func TestHDDPhysicalReadPage(t *testing.T) {
	v := streamDisk(t, 8<<20)
	for i := uint64(3); i > 0; i-- {
		if _, err := testPut(v, testKey(i), make([]byte, 128<<10), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	page := func(after *ObjectID) []ObjectRecord {
		rows, err := h.ScanBucketObjects(testKey(1).Bucket, after, 2)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	rows := page(nil)
	if len(rows) != 2 || rows[0].Key != testKey(1) || rows[1].Key != testKey(2) {
		t.Fatal(rows)
	}
	cursor := rows[1].Key.Object
	rows = append(rows, ObjectRecord{Key: testKey(4)})
	OrderForRead(rows)
	if rows[0].Key != testKey(4) || rows[1].Key != testKey(2) || rows[2].Key != testKey(1) {
		t.Fatal(rows)
	}
	if rest := page(&cursor); len(rest) != 1 || rest[0].Key != testKey(3) {
		t.Fatal(rest)
	}
}

func TestHDDWindowDoesNotReserveCapacity(t *testing.T) {
	v := streamDisk(t, 8<<20)
	tx := v.transaction()
	defer tx.close()
	// The window covers all candidate bytes. A metadata allocation must still fit.
	v.payloadNext, v.payloadEnd = dataStart, v.Identity().Size
	before := tx.sb.FreeBytes
	off, err := tx.alloc(PageSize, true)
	if err != nil || off < dataStart || tx.sb.FreeBytes != before-PageSize {
		t.Fatalf("offset=%d charged=%d err=%v", off, before-tx.sb.FreeBytes, err)
	}
}
