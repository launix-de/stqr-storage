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
