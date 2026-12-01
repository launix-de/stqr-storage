// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"testing"
)

// The writeback directory has no file-backed index anymore. Sparse direct
// addresses must still answer exact flags with holes, without retaining pages.
func TestDirtyIndexMappedGrowthAndHoles(t *testing.T) {
	s := newDirtyStore(1, false)
	defer s.close()
	for _, at := range []uint64{3, 5000, 1 << 20} {
		if err := s.put(at*PageSize, nil, dirtyDirect); err != nil {
			t.Fatal(err)
		}
		for _, prior := range []uint64{3, 5000, 1 << 20} {
			got, err := s.flag(prior * PageSize)
			want := byte(0)
			if prior <= at {
				want = dirtyDirect
			}
			if err != nil || got != want {
				t.Fatalf("at=%d prior=%d flag=%d want=%d err=%v", at, prior, got, want, err)
			}
		}
		for _, hole := range []uint64{0, 4, 4999, 5001, (1 << 20) + 1, 1 << 40} {
			got, err := s.flag(hole * PageSize)
			if err != nil || got != 0 {
				t.Fatalf("hole=%d flag=%d err=%v", hole, got, err)
			}
		}
	}
	if s.held != 0 {
		t.Fatal("direct addresses retained pages")
	}
	if err := s.put(3*PageSize, make([]byte, PageSize), dirtyFree); err != nil {
		t.Fatal(err)
	}
	if got, err := s.flag(3 * PageSize); err != nil || got != dirtyFree || s.held != 1 {
		t.Fatal("retained rewrite of a direct page", got, err)
	}
	s.close()
	if _, err := s.flag(3 * PageSize); err != ErrClosed {
		t.Fatal("closed store answered", err)
	}
}

// Checkpoint views read flags while the owner is blocked; reads only happen
// under the owning lock, so concurrent readers of a stable store never race.
func TestDirtyIndexMappingConcurrentReadsAndGrowth(t *testing.T) {
	s := newDirtyStore(1, false)
	defer s.close()
	for i := uint64(1); i < 32; i++ {
		if err := s.put(i*1024*PageSize, nil, dirtyDirect); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{}, 4)
	for n := 0; n < 4; n++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := 0; i < 4000; i++ {
				if got, err := s.flag(1024 * PageSize); err != nil || got != dirtyDirect {
					t.Errorf("concurrent read %d %v", got, err)
					return
				}
			}
		}()
	}
	for n := 0; n < 4; n++ {
		<-done
	}
}

func BenchmarkDirtyIndexFlag(b *testing.B) {
	s := newDirtyStore(1, false)
	defer s.close()
	for i := uint64(0); i < 8192; i++ {
		if err := s.put(i*PageSize, nil, dirtyDirect); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.flag(uint64(i%8192) * PageSize); err != nil {
			b.Fatal(err)
		}
	}
}
