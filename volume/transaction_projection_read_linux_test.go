// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func projectionReadView(tx *transaction) *Volume {
	return &Volume{dev: tx.v.dev, sb: tx.sb, limit: tx.v.limit, overlay: tx, cache: newCache(-1, 1), nodes: newNodeCache(-1, 1)}
}

func TestTransactionProjectionBorrowsBaselinePages(t *testing.T) {
	for _, mode := range []string{"mmap", "ram", "deferred", "grown-mmap"} {
		t.Run(mode, func(t *testing.T) {
			var v *Volume
			if mode == "mmap" || mode == "grown-mmap" {
				v, _ = mappedTestVolume(t, 16<<20)
			} else {
				var err error
				v, err = NewRAM(16 << 20)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { v.Close() })
			}
			if mode == "deferred" {
				if _, err := testPut(v, testKey(1), []byte("pending"), Options{Accepted: true}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "grown-mmap" {
				if err := v.Grow(32 << 20); err != nil {
					t.Fatal(err)
				}
			}
			v.mu.Lock()
			defer v.mu.Unlock()
			tx := v.transaction()
			defer tx.close()
			view := projectionReadView(tx)
			off := tx.sb.ObjectRoot
			reference, err := v.readOnlyPage(off)
			if err != nil {
				t.Fatal(err)
			}
			got, err := view.readOnlyPage(off)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, reference) || &got[0] != &reference[0] {
				t.Fatal("readonly projection copied an immutable baseline page")
			}
			if n := testing.AllocsPerRun(100, func() {
				p, e := view.readOnlyPage(off)
				if e != nil || &p[0] != &reference[0] {
					panic("projection lost baseline")
				}
			}); n != 0 {
				t.Fatalf("readonly baseline allocated %.0f times", n)
			}
			// The existing writable accessor still owns a copy; do not route editors
			// through the new read-only capability.
			owned, err := tx.page(off)
			if err != nil {
				t.Fatal(err)
			}
			if &owned[0] == &reference[0] {
				t.Fatal("mutable page aliases published bytes")
			}
			owned[8] ^= 1
			if !bytes.Equal(got, reference) {
				t.Fatal("mutable page changed published baseline")
			}
			before := bytes.Clone(reference)
			if err := tx.patch(off+8, []byte{reference[8] ^ 1}); err != nil {
				t.Fatal(err)
			}
			changed, err := view.readOnlyPage(off)
			if err != nil || changed[8] == reference[8] {
				t.Fatal("projection missed private editor", err)
			}
			if !bytes.Equal(reference, before) {
				t.Fatal("private editor changed held baseline")
			}
			// Drop private state without commit; rollback must preserve the visible root.
			tx.close()
			tx.pages = nil
			again, err := v.readOnlyPage(off)
			if err != nil || !bytes.Equal(again, before) {
				t.Fatal("rollback changed published bytes", err)
			}
		})
	}
}

func TestTransactionProjectionLocalOverlayPrecedence(t *testing.T) {
	for _, mode := range []string{"dirty", "accepted", "accepted-hot", "spilled", "accepted-spill"} {
		t.Run(mode, func(t *testing.T) {
			v, err := NewRAM(16 << 20)
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			v.mu.Lock()
			defer v.mu.Unlock()
			tx := v.transaction()
			defer tx.close()
			view := projectionReadView(tx)
			off := tx.sb.ObjectRoot
			baseline, err := v.readOnlyPage(off)
			if err != nil {
				t.Fatal(err)
			}
			page := bytes.Clone(baseline)
			page[8]++
			diskOrder.PutUint32(page[PageSize-4:], checksum(page[:PageSize-4]))
			want := page
			borrowed := true
			switch mode {
			case "dirty":
				tx.pages[off] = page
			case "accepted", "accepted-hot", "accepted-spill":
				tx.acceptedPages = newDirtyStore(1, false)
				if err := tx.acceptedPages.put(off, page, 1); err != nil {
					t.Fatal(err)
				}
				if mode == "accepted-hot" {
					want = bytes.Clone(page)
					want[8]++
					diskOrder.PutUint32(want[PageSize-4:], checksum(want[:PageSize-4]))
					tx.pages[off] = want
				}
				if mode == "accepted-spill" {
					if err := tx.acceptedPages.put(off+PageSize, bytes.Clone(page), 1); err != nil {
						t.Fatal(err)
					}
					if tx.acceptedPages.data == nil {
						t.Fatal("did not force spill")
					}
					borrowed = false
				}
			case "spilled":
				file, err := os.CreateTemp(t.TempDir(), "transaction-page")
				if err != nil {
					t.Fatal(err)
				}
				tx.spool = &encodedSpool{file: file}
				if _, err := tx.spool.Write(page); err != nil {
					t.Fatal(err)
				}
				tx.spilled = map[uint64]int64{off: 0}
				borrowed = false
			}
			got, err := view.readOnlyPage(off)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal("local overlay precedence", err)
			}
			if borrowed && &got[0] != &want[0] {
				t.Fatal("local RAM overlay copied")
			}
			if _, err := parseRawTreePage(got, v.sb.Identity.VolumeID); err != nil {
				t.Fatal("valid local metadata rejected", err)
			}
			bad := bytes.Clone(want)
			bad[32] ^= 1
			tx.pages[off] = bad
			if _, err := view.rawTreePage(off); !errors.Is(err, ErrCorrupt) {
				t.Fatal("corrupt local metadata accepted", err)
			}
			tx.pages = nil
			if tx.acceptedPages != nil {
				tx.acceptedPages.failed = ErrCorrupt
				if _, err := view.readOnlyPage(off); !errors.Is(err, ErrCorrupt) {
					t.Fatal("local store error bypassed", err)
				}
			}
			for _, at := range []uint64{v.limit, v.limit - 1} {
				if _, _, _, err := view.visibleRegion(at, PageSize); !errors.Is(err, ErrCorrupt) {
					t.Fatal("out-of-bounds projection accepted", at, err)
				}
			}
		})
	}
}

func TestTransactionProjectionBorrowsFrozenFencePage(t *testing.T) {
	v, gate := newCheckpointGate(t)
	if _, err := testPut(v, testKey(1), []byte("pending"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	cut := v.Header().Generation
	entered, release := gate.arm(nil)
	defer release()
	done := make(chan error, 1)
	go func() { done <- v.CheckpointThrough(cut) }()
	<-entered
	v.mu.Lock()
	tx := v.transaction()
	view := projectionReadView(tx)
	off := tx.sb.ObjectRoot
	reference, err := v.readOnlyPage(off)
	if err != nil {
		v.mu.Unlock()
		t.Fatal(err)
	}
	got, err := view.readOnlyPage(off)
	if err != nil || &got[0] != &reference[0] {
		v.mu.Unlock()
		t.Fatal("projection copied/bypassed frozen fence", err)
	}
	before := bytes.Clone(reference)
	if err := tx.patch(off+8, []byte{reference[8] ^ 1}); err != nil {
		v.mu.Unlock()
		t.Fatal(err)
	}
	if !bytes.Equal(reference, before) {
		v.mu.Unlock()
		t.Fatal("private patch changed active checkpoint")
	}
	tx.close()
	v.mu.Unlock()
	release()
	awaitCheckpointTest(t, done)
	mustGet(t, v, testKey(1), []byte("pending"))
}

func BenchmarkTransactionProjectionBaselinePage(b *testing.B) {
	v, err := NewRAM(16 << 20)
	if err != nil {
		b.Fatal(err)
	}
	defer v.Close()
	v.mu.Lock()
	defer v.mu.Unlock()
	tx := v.transaction()
	defer tx.close()
	view := projectionReadView(tx)
	off := tx.sb.ObjectRoot
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := view.readOnlyPage(off); err != nil {
			b.Fatal(err)
		}
	}
}

func TestTransactionProjectionUnsupportedFallbackAndSpillErrors(t *testing.T) {
	memory, err := NewMemory(16 << 20)
	if err != nil {
		t.Fatal(err)
	}
	// Expose only VolumeIO, deliberately hiding the backend's borrowing method.
	backend := struct{ VolumeIO }{memory}
	v, err := Format(backend, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	v.mu.Lock()
	defer v.mu.Unlock()
	tx := v.transaction()
	defer tx.close()
	view := projectionReadView(tx)
	off := tx.sb.ObjectRoot
	got, err := view.readOnlyPage(off)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := v.readOnlyPage(off)
	if err != nil || !bytes.Equal(got, expected) {
		t.Fatal("unsupported fallback changed bytes", err)
	}
	allocations := testing.AllocsPerRun(100, func() {
		if _, err := view.readOnlyPage(off); err != nil {
			panic(err)
		}
	})
	if allocations != 1 {
		t.Fatalf("fallback must own one bounded page, got %.0f allocations", allocations)
	}
	file, err := os.CreateTemp(t.TempDir(), "broken-spill")
	if err != nil {
		t.Fatal(err)
	}
	tx.spool = &encodedSpool{file: file}
	if _, err := tx.spool.Write(expected); err != nil {
		t.Fatal(err)
	}
	tx.spilled = map[uint64]int64{off: 0}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := view.readOnlyPage(off); err == nil {
		t.Fatal("failed transaction spill silently fell back to baseline")
	}
}

type projectionPartialDevice struct {
	VolumeIO
	size int64
}

func (d *projectionPartialDevice) Size() (int64, error) { return d.size, nil }

func TestTransactionProjectionPartialPhysicalTail(t *testing.T) {
	// Public NewMemory/Grow deliberately align sizes. Format/Rescan also accept
	// raw/custom devices whose actual size ends inside the final4KiB page.
	memory, err := NewMemory(16 << 20)
	if err != nil {
		t.Fatal(err)
	}
	device := &projectionPartialDevice{VolumeIO: memory, size: (8 << 20) + 17}
	v, err := Format(device, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	check := func(off uint64, length int) {
		t.Helper()
		pattern := bytes.Repeat([]byte{0x6d}, PageSize)
		if _, err := memory.WriteAt(pattern, int64(off)); err != nil {
			t.Fatal(err)
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		tx := v.transaction()
		defer tx.close()
		view := projectionReadView(tx)
		full, err := tx.readOnlyPage(off)
		if err != nil {
			t.Fatal("partial physical tail rejected", err)
		}
		if len(full) != PageSize || !bytes.Equal(full[:length], pattern[:length]) || !bytes.Equal(full[length:], make([]byte, PageSize-length)) {
			t.Fatal("partial tail not zero padded")
		}
		got, n, _, err := view.visibleRegion(off, length)
		if err != nil || n != length || !bytes.Equal(got, pattern[:length]) {
			t.Fatal("read projection lost physical tail", n, err)
		}
		if _, _, _, err := view.visibleRegion(off, length+1); !errors.Is(err, ErrCorrupt) {
			t.Fatal("projection exposed bytes beyond physical limit", err)
		}
		if _, err := view.rawTreePage(off); !errors.Is(err, ErrCorrupt) {
			t.Fatal("partial physical tail accepted as complete Btree page", err)
		}
	}
	check(8<<20, 17)
	device.size = (9 << 20) + 23
	if size, err := v.Rescan(); err != nil || size != uint64(device.size) {
		t.Fatal("adopt partial raw growth", size, err)
	}
	check(9<<20, 23)
}
