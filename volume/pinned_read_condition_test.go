// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestPinnedReadConditionPrecedesShrunkRangeAndReleasesPins(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	defer v.Close()
	pool := memorybudget.New(16 << 20)
	if err := v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	key := testKey(0x651)
	old := bytes.Repeat([]byte("o"), 2*PageSize)
	if _, err := testPut(v, key, old, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := testPut(v, key, []byte("new"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	warm, err := v.PinRead(key, 0, math.MaxUint64, nil)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if _, err = warm.WriteTo(&output); err != nil {
		t.Fatal(err)
	}
	warm.Close()
	oldLength, currentLength := uint64(len(old)), uint64(3)
	cases := []struct {
		name   string
		off, n uint64
		opts   Options
		want   error
		data   string
	}{
		{name: "stale-length", off: PageSize, n: PageSize, opts: Options{ExpectedLength: &oldLength}, want: ErrPrecondition},
		{name: "stale-bytes", off: PageSize, n: PageSize, opts: Options{Compare: []byte("old")}, want: ErrPrecondition},
		{name: "stale-compare-bounds", off: PageSize, n: PageSize, opts: Options{CompareOffset: PageSize, Compare: []byte("o")}, want: ErrPrecondition},
		{name: "stale-before-offset-overflow", off: math.MaxUint64, n: 1, opts: Options{ExpectedLength: &oldLength}, want: ErrPrecondition},
		{name: "matching-condition-invalid-range", off: PageSize, n: PageSize, opts: Options{ExpectedLength: &currentLength, Compare: []byte("new")}, want: ErrRange},
		{name: "ordinary-invalid-range", off: PageSize, n: PageSize, want: ErrRange},
		{name: "matching-prefix", n: PageSize, opts: Options{ExpectedLength: &currentLength, Compare: []byte("new")}, data: "new"},
		{name: "ordinary-readable-part", off: 1, n: PageSize, data: "ew"},
		{name: "at-eof", off: 3, n: PageSize},
	}
	beforeIO := v.IOStats()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before, _ := pool.Usage()
			pin, err := v.PinReadChecked(key, tc.off, tc.n, tc.opts, nil)
			if !errors.Is(err, tc.want) {
				if pin != nil {
					pin.Close()
				}
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if tc.want != nil && pin != nil {
				pin.Close()
				t.Fatal("failed condition/range returned live pin")
			}
			if pin != nil {
				var data bytes.Buffer
				n, e := pin.WriteTo(&data)
				if e != nil || data.String() != tc.data || n != int64(len(tc.data)) || pin.Length() != uint64(len(tc.data)) {
					pin.Close()
					t.Fatal(data.String(), n, pin.Length(), e)
				}
				if err := pin.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if v.readPins.any() {
				t.Fatal("conditional/range outcome leaked read pin")
			}
			if after, _ := pool.Usage(); after != before {
				t.Fatalf("conditional/range outcome leaked credit: before%d after%d", before, after)
			}
		})
	}
	if v.IOStats().SyncOps != beforeIO.SyncOps {
		t.Fatal("read condition requested Sync")
	}
}

func TestRecordRangePinOwnsOnlyVisibleBytes(t *testing.T) {
	obj := &object{Info: Info{Length: 100}, Spans: []dataSpan{
		{Offset: 3, Location: 1000, Skip: 7, Length: 20, Stored: 40},
		{Offset: 70, Location: 3000, Skip: 9, Length: 30, Stored: 45},
	}}
	got := payloadRangeAllocations(obj, 13, 70)
	if len(got) != 2 || got[0].off != 1017 || got[0].n != 10 || got[1].off != 3009 || got[1].n != 13 {
		t.Fatal(got)
	}
	if got := payloadRangeAllocations(obj, 33, 30); len(got) != 0 {
		t.Fatal(got)
	}
	if got := payloadRangeAllocations(obj, 95, math.MaxUint64); len(got) != 1 || got[0].off != 3034 || got[0].n != 5 {
		t.Fatal(got)
	}
}

func TestRecordRangePinSurvivesOverwrite(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	defer v.Close()
	k := testKey(0x653)
	data := bytes.Repeat([]byte{1}, 16*PageSize)
	for i := range 16 {
		data[i*PageSize] = byte(i)
	}
	if _, err := testPut(v, k, data, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := testPutRange(v, k, 0, []byte("check"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	off := 8*PageSize - 3
	for _, opts := range []Options{{}, {Compare: []byte("check")}} {
		pin, _, err := v.PinReadRecord(k, uint64(off), 13, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = testPutRange(v, k, uint64(off), bytes.Repeat([]byte{99}, 13), Options{Accepted: true}); err != nil {
			pin.Close()
			t.Fatal(err)
		}
		var got [13]byte
		n, err := pin.ReadAt(got[:], 0)
		pin.Close()
		if err != nil || n != 13 || !bytes.Equal(got[:], data[off:off+13]) {
			t.Fatal(n, got, err)
		}
		if _, err = testPutRange(v, k, uint64(off), data[off:off+13], Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if p, _, err := v.PinReadRecord(k, uint64(off), 13, Options{Compare: []byte("wrong")}, nil); p != nil || !errors.Is(err, ErrPrecondition) {
		t.Fatal(err)
	}
}
