// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"
)

func BenchmarkPointRead(b *testing.B) {
	v, err := New(filepath.Join(b.TempDir(), "index"), 64<<20, HDD)
	if err != nil {
		b.Fatal(err)
	}
	defer v.Close()
	h, err := v.Open(true)
	if err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 128)
	for i := 1; i <= 4096; i++ {
		if _, err = h.Put(testKey(uint64(i)), data, Options{Accepted: true}); err != nil {
			b.Fatal(err)
		}
	}
	h.Close()
	if err = v.Sync(); err != nil {
		b.Fatal(err)
	}
	h, err = v.Open(false)
	if err != nil {
		b.Fatal(err)
	}
	defer h.Close()
	for _, tc := range []struct {
		name string
		size uint64
	}{{"hot", 64}, {"spread", 4096}, {"small-cache", 4096}} {
		b.Run(tc.name, func(b *testing.B) {
			if tc.name == "small-cache" {
				v.SetCacheLimits(8, 1<<20)
			}
			before := v.IOStats()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := testKey(1 + (uint64(i)*137)%tc.size)
				if n, err := h.CopyTo(k, 0, 128, io.Discard); err != nil || n != 128 {
					b.Fatal(n, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(testReadWorkBytes(v.IOStats())-testReadWorkBytes(before))/float64(b.N), "backend-B/op")
		})
	}
}

func TestPublishedPointReadReusesOnlyMatchingIndexPages(t *testing.T) {
	for _, format := range []uint16{8, FormatVersion} {
		t.Run(fmt.Sprintf("format%d", format), func(t *testing.T) { checkPublishedPointRead(t, format) })
	}
}
func checkPublishedPointRead(t *testing.T, format uint16) {
	v, _ := memoryVolume(t, 16<<20)
	v.sb.Format = format
	h := mustOpenHandle(t, v, true)
	for i := uint64(1); i <= 160; i++ {
		if _, err := h.Put(testKey(i), []byte("original"), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	k := testKey(37)
	read := func(want string) uint64 {
		t.Helper()
		before := testReadWorkBytes(v.IOStats())
		got, _, err := h.Get(k)
		if err != nil || string(got) != want {
			t.Fatalf("got %q, want %q (%v)", got, want, err)
		}
		return testReadWorkBytes(v.IOStats()) - before
	}
	read("original")
	if n := read("original"); format >= 9 {
		if n < 2*PageSize || n >= 3*PageSize {
			t.Fatalf("expected direct root and leaf views, got %d bytes", n)
		}
	} else if n >= PageSize {
		t.Fatalf("warm read fetched index pages: %d bytes", n)
	}
	if err := h.Delete(k, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.Get(k); !errors.Is(err, ErrNotFound) {
		t.Fatal("stale record after delete", err)
	}
	if _, err := h.Put(k, []byte("recreated"), Options{Accepted: true, CreateOnly: true}); err != nil {
		t.Fatal(err)
	}
	read("recreated")
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	read("recreated")
	// Two cache slots cannot hold the leaves of a 160-object tree.
	// The branch stays hot while the leaf is searched in place.
	v.SetCacheLimits(2, 1<<20)
	read("recreated")
	if n := read("recreated"); format >= 9 {
		if n < 2*PageSize || n >= 3*PageSize {
			t.Fatalf("unexpected root and leaf reads %d", n)
		}
	} else if n < PageSize || n >= 2*PageSize {
		t.Fatalf("small cache read %d bytes, want one raw leaf plus payload", n)
	}
	v.SetCacheLimits(-1, 1)
	if n := read("recreated"); n < PageSize {
		t.Fatalf("disabled cache hid index reads: %d bytes", n)
	}
}
