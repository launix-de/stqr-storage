// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

// Include both data and allocator pages in the partition. No range may be
// absent, appear twice, or silently survive an allocation on a later link.
func verifyList(t *testing.T, v *Volume, live []allocation) int {
	t.Helper()
	all := append([]allocation(nil), live...)
	var free uint64
	var end uint64
	if err := treeWalk(v.node, v.sb.FreeRoot, func(x treeEntry) error {
		off := keyOffset(x.key)
		if off <= end || x.value == 0 {
			t.Fatal("unmerged or unordered spans", off, end)
		}
		end = off + x.value
		free += x.value
		all = append(all, allocation{off: off, n: x.value})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if free != v.sb.FreeBytes {
		t.Fatal("free accounting", free, v.sb.FreeBytes)
	}
	links := 0
	for a := v.sb.FreeRoot; a != 0; {
		links++
		all = append(all, allocation{off: a, n: PageSize})
		p, err := v.node(a)
		if err != nil {
			t.Fatal(err)
		}
		if p.kind != treeFree || p.level != 0 {
			t.Fatal("unexpected free directory")
		}
		a = p.nextFree
	}
	all = append(all, allocation{off: v.sb.ObjectRoot, n: PageSize})
	sort.Slice(all, func(i, j int) bool { return all[i].off < all[j].off })
	at := treeStart
	for _, x := range all {
		if x.off != at {
			t.Fatalf("expected byte %d, got %+v", at, x)
		}
		at += x.n
	}
	if at != v.sb.Identity.Size {
		t.Fatal("incomplete coverage", at)
	}
	return links
}

func TestNativeLinkedFreeRanges(t *testing.T) {
	v, d := memoryVolume(t, 32<<20)
	initial := v.sb.FreeBytes
	var live []allocation
	for batch := 0; batch < 12; batch++ {
		tx := v.transaction()
		for i := 0; i < 128; i++ {
			n := uint64(113 + i)
			meta := i%3 == 0
			off, err := tx.alloc(n, meta)
			if err != nil {
				t.Fatal(err)
			}
			live = append(live, allocation{off, n, meta})
		}
		if err := commitListTest(tx); err != nil {
			t.Fatal(err)
		}
	}
	keep := make([]allocation, 0, len(live)/2)
	tx := v.transaction()
	for i, x := range live {
		if i%2 == 0 {
			tx.release(x.off, x.n, x.meta)
		} else {
			keep = append(keep, x)
		}
	}
	if err := commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	v = reopen(t, v, d)
	if links := verifyList(t, v, keep); links < 3 {
		t.Fatal("expected chained list", links)
	}
	// Exercise arbitrary cross-link coalescing and returning link pages.
	rng := rand.New(rand.NewSource(301))
	rng.Shuffle(len(keep), func(i, j int) { keep[i], keep[j] = keep[j], keep[i] })
	for len(keep) > 0 {
		tx = v.transaction()
		n := min(len(keep), 67)
		for _, x := range keep[:n] {
			tx.release(x.off, x.n, x.meta)
		}
		keep = keep[n:]
		if err := commitListTest(tx); err != nil {
			t.Fatal(err)
		}
		verifyList(t, v, keep)
	}
	v = reopen(t, v, d)
	if verifyList(t, v, nil) != 1 || v.sb.FreeBytes != initial {
		t.Fatal("leaked list page", v.sb.FreeBytes, initial)
	}
}

func TestNativeFreeLinkCrash(t *testing.T) {
	base := newCrash(2 << 20)
	v, err := Format(base, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	var live []allocation
	tx := v.transaction()
	for i := 0; i < 2*freeSlots; i++ {
		off, err := tx.alloc(1024, false)
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, allocation{off, 1024, false})
	}
	if err := commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	var kept []allocation
	for i, x := range live {
		if i%2 != 0 {
			kept = append(kept, x)
		}
	}
	checkCrash := func(base *crashIO, before, afterLive, released []allocation) {
		for _, through := range []bool{false, true} {
			complete := false
			for cut := 1; cut < 64; cut++ {
				d := base.crash()
				v, err := Open(d, OpenOptions{})
				if err != nil {
					t.Fatal(err)
				}
				d.fail = d.steps + cut
				d.writeThrough = through
				d.persistFailedSync = through
				tx = v.transaction()
				for _, x := range released {
					tx.release(x.off, x.n, false)
				}
				err = commitListTest(tx)
				after, e := Open(d.crash(), OpenOptions{})
				if e != nil {
					t.Fatal(cut, e)
				}
				if after.sb.PayloadBytes == uint64(len(afterLive))*1024 {
					if links := verifyList(t, after, afterLive); (links > 1) != (len(afterLive) > 0) {
						t.Fatal("unexpected link count", links)
					}
				} else {
					verifyList(t, after, before)
					if err == nil {
						t.Fatal("acknowledged release lost")
					}
				}
				if err == nil {
					complete = true
					break
				}
			}
			if !complete {
				t.Fatal("fault injection never completed")
			}
		}
	}
	var holes []allocation
	for i := 0; i < len(live); i += 2 {
		holes = append(holes, live[i])
	}
	checkCrash(base, live, kept, holes)
	tx = v.transaction()
	for _, x := range holes {
		tx.release(x.off, x.n, false)
	}
	if err := commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	checkCrash(base, kept, nil, kept)
}

func TestNativeFreeLinkCycle(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	tx := v.transaction()
	defer tx.close()
	p := make([]byte, PageSize)
	putSpan(p, 0, allocation{off: dataStart, n: 123})
	tx.finishList(p, 1, v.sb.FreeRoot)
	tx.pages[v.sb.FreeRoot] = p
	if _, _, _, err := tx.findSpace(PageSize, PageSize, false); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestNativeReservationWindows(t *testing.T) {
	v, _ := memoryVolume(t, 32<<20)
	const count = 48
	var wg sync.WaitGroup
	rs := make([]*PayloadReservation, count)
	start := func(i int) {
		r, e := v.BeginPayload(testKey(uint64(i+1)), PayloadPut, 0, 5001, Options{Accepted: true}, nil, nil)
		if e != nil {
			t.Error(e)
			return
		}
		rs[i] = r
	}
	start(0)
	start(1)
	for i := 2; i < count; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); start(i) }()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	claimed := 0
	for i, r := range rs {
		defer r.Abort()
		if r.address.window != nil {
			claimed++
		}
		for _, other := range rs[:i] {
			if overlap(r.region, other.region) {
				t.Fatal("overlap", i)
			}
		}
	}
	if claimed == 0 {
		t.Fatal("no concurrent window reservations")
	}
	for i := count - 1; i >= 0; i-- {
		r := rs[i]
		if i%3 == 0 {
			r.Abort()
			continue
		}
		if _, e := r.WriteAt(bytes.Repeat([]byte{byte(i)}, 5001), 0); e != nil {
			t.Fatal(e)
		}
		if _, e := r.Publish(nil); e != nil {
			t.Fatal(e)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	for i, r := range rs {
		if i%3 != 0 {
			mustGet(t, v, r.key, bytes.Repeat([]byte{byte(i)}, 5001))
		}
	}
}

func commitListTest(tx *transaction) error {
	v := tx.v
	v.mu.Lock()
	defer v.mu.Unlock()
	return tx.commit(false)
}

func TestNativeUpgradeEight(t *testing.T) {
	d := newCrash(4 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	sb := v.sb
	sb.Format = 8
	err = v.publish(sb)
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(21)
	if _, err = testPut(v, key, []byte("old"), Options{}); err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	before := v.sb
	d = d.crash()
	v = reopen(t, v, d)
	if v.sb.Format != 9 || v.sb.Generation != before.Generation+1 || v.sb.OutcomeBackfill != before.OutcomeBackfill || v.sb.FreeBytes != before.FreeBytes {
		t.Fatalf("upgrade changed accounting or backfill, generation %d -> %d", before.Generation, v.sb.Generation)
	}
	check := func(off uint64, magic string) {
		b, err := v.readPage(off)
		if err != nil || string(b[:4]) != magic {
			t.Fatalf("expected %s at %d, err=%v", magic, off, err)
		}
	}
	mustGet(t, v, key, []byte("old"))
	check(v.sb.ObjectRoot, "BPT2")
	check(v.sb.FreeRoot, "BPT2")
	if _, err = testPut(v, testKey(22), []byte("new"), Options{}); err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	v = reopen(t, v, d.crash())
	mustGet(t, v, key, []byte("old"))
	mustGet(t, v, testKey(22), []byte("new"))
	check(v.sb.ObjectRoot, "BPT3")
	check(v.sb.FreeRoot, "FSL9")
}

// Measure selecting, claiming and returning a hole within private redo images.
// No storage barrier or publication is included in this measurement.
func BenchmarkNativeFreeChurn(b *testing.B) {
	benchmarkFreeChurn(b, 512, 0)
}
func BenchmarkNativeLateChurn(b *testing.B) {
	benchmarkFreeChurn(b, 4096, dataStart+8000*PageSize)
}
func benchmarkFreeChurn(b *testing.B, holes int, minimum uint64) {
	for _, version := range []uint16{8, 9} {
		b.Run(string(rune('0'+version)), func(b *testing.B) {
			d, err := NewMemory(64 << 20)
			if err != nil {
				b.Fatal(err)
			}
			v, err := Format(d, FormatOptions{Class: RAM})
			if err != nil {
				b.Fatal(err)
			}
			defer v.Close()
			v.sb.Format = version
			tx := v.transaction()
			defer tx.close()
			for i := 0; i < holes; i++ {
				if err := tx.claim(dataStart+uint64(2*i+1)*PageSize, PageSize); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.finalize(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _, off, err := tx.findSpace(PageSize, PageSize, false, minimum)
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.claim(off, PageSize); err != nil {
					b.Fatal(err)
				}
				if err := tx.freeSpan(off, PageSize); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestNativeAbortedClaimReturnsToWindow(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	for i := 1; i <= 3; i++ {
		r, err := v.BeginPayload(testKey(uint64(i)), PayloadPut, 0, PageSize, Options{Accepted: true}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Abort()
		if i != 3 {
			continue
		}
		c := r.address
		if c.window == nil {
			t.Fatal("no provisional claim")
		}
		if err := r.Abort(); err != nil {
			t.Fatal(err)
		}
		if !c.window.slots.Claim(c.off, c.n) {
			t.Fatal("aborted claim missing from pool")
		}
	}
}

// An old directory need not shrink before its leaves support native spans.
// Recovery at each intermediate boundary must find a single owner per byte.
func TestNativeUpgradeFragmentedDirectory(t *testing.T) {
	d := newCrash(12 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	initial := v.sb.FreeBytes
	tx := v.transaction()
	tx.sb.Format = 8
	var live []allocation
	for i := 0; i < 1200; i++ {
		off, e := tx.alloc(PageSize, false)
		if e != nil {
			t.Fatal(e)
		}
		live = append(live, allocation{off, PageSize, false})
	}
	if err = commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	tx = v.transaction()
	for i, x := range live {
		if i%2 == 0 {
			tx.release(x.off, x.n, false)
		}
	}
	if err = commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	d = d.crash()
	v = reopen(t, v, d)
	root, err := v.node(v.sb.FreeRoot)
	if err != nil || root.level != 1 || len(root.entries) < 3 {
		t.Fatal("expected legacy directory", err)
	}
	check := func(off uint64, magic string) {
		b, e := v.readPage(off)
		if e != nil || string(b[:4]) != magic {
			t.Fatalf("expected %s at %d, err=%v", magic, off, e)
		}
	}
	first, last := root.entries[0].value, root.entries[len(root.entries)-1].value
	check(first, "BPT2")
	check(last, "BPT2")
	tx = v.transaction()
	off, err := tx.alloc(123, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	d = d.crash()
	v = reopen(t, v, d)
	check(first, "FSL9")
	check(last, "BPT2")
	tx = v.transaction()
	tx.release(off, 123, false)
	for i, x := range live {
		if i%2 == 1 {
			tx.release(x.off, x.n, false)
		}
	}
	if err = commitListTest(tx); err != nil {
		t.Fatal(err)
	}
	v = reopen(t, v, d.crash())
	if verifyList(t, v, nil) != 1 || v.sb.FreeBytes != initial {
		t.Fatal("directory pages leaked")
	}
}
