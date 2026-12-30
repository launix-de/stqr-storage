// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestOwnedStageFullPageDoesNotReadPreimage(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	v.beginStaging()
	defer v.endStaging()
	p := bytes.Repeat([]byte{0x59}, PageSize)
	before := v.IOStats()
	if err := v.stageOwnedPage(p, 8*PageSize); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.ReadBytes != before.ReadBytes || after.ViewReadBytes != before.ViewReadBytes {
		t.Fatal("full owned image reread a discarded preimage")
	}
	got, ok, err := v.stageStore.get(8 * PageSize)
	if err != nil || !ok || !bytes.Equal(got, p) {
		t.Fatal("staged image", ok, err)
	}
	if &got[0] != &p[0] {
		t.Fatal("owned full image was redundantly copied")
	}
	if err = v.stageOwnedPage(p, 8*PageSize+1); !errors.Is(err, ErrCorrupt) {
		t.Fatal("unaligned ownership transfer", err)
	}
	if err = v.stageOwnedPage(p, v.limit); !errors.Is(err, ErrCorrupt) {
		t.Fatal("out-of-volume ownership transfer", err)
	}
}

func TestOwnedStageCallerIsolationAndShortSource(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(71)
	payload := bytes.Repeat([]byte{'a'}, 1<<20)
	want := bytes.Clone(payload)
	if _, err := testPut(v, key, payload, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	clear(payload)
	mustGet(t, v, key, want)
	replacement := bytes.Repeat([]byte{'b'}, len(want))
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.CASReader(key, 0, want, bytes.NewReader(replacement[:len(replacement)/2]), uint64(len(replacement)), Options{Accepted: true, WholeObject: true})
	h.Close()
	if err == nil {
		t.Fatal("short replacement was accepted")
	}
	mustGet(t, v, key, want)
	if _, err = testCAS(v, key, 0, want, replacement, Options{Accepted: true, WholeObject: true}); err != nil {
		t.Fatal(err)
	}
	expected := bytes.Clone(replacement)
	clear(replacement)
	mustGet(t, v, key, expected)
}

func TestOwnedStageFenceKeepsEarlierFullCASImage(t *testing.T) {
	disk := newCrash(32 << 20)
	gate := &checkpointGateIO{VolumeIO: disk}
	v, err := Format(gate, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err = v.SetMemoryBudget(memorybudget.New(16 << 20)); err != nil {
		t.Fatal(err)
	}
	key := testKey(19)
	a := bytes.Repeat([]byte{'a'}, 1<<20)
	b := bytes.Repeat([]byte{'b'}, len(a))
	c := bytes.Repeat([]byte{'c'}, len(a))
	if _, err = testPut(v, key, a, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err = testCAS(v, key, 0, a, b, Options{Accepted: true, WholeObject: true}.WithImmutableFrame(b)); err != nil {
		t.Fatal(err)
	}
	target := v.Header().Generation
	entered, release := gate.arm(nil)
	defer release()
	done := make(chan error, 1)
	go func() { done <- v.CheckpointThrough(target) }()
	<-entered
	if _, err = testCAS(v, key, 0, b, c, Options{Accepted: true, WholeObject: true}.WithImmutableFrame(c)); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, key, c)
	release()
	awaitCheckpointTest(t, done)
	old, err := Open(disk.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, old, key, b)
	old.Close()
	mustGet(t, v, key, c)
}

type ownedStageFaultSource struct {
	v *Volume
	r io.Reader
}

// Exhaust the retained-page budget while the transaction is still staging.
func (s *ownedStageFaultSource) Read(p []byte) (int, error) {
	s.v.SetRetainedPageLimit(1)
	return s.r.Read(p)
}
func TestOwnedStageExhaustedBudgetPreservesEarlierAcceptedImage(t *testing.T) {
	for _, ram := range []bool{false, true} {
		t.Run(map[bool]string{false: "disk-backpressure", true: "ram-backpressure"}[ram], func(t *testing.T) {
			dev, err := NewMemory(16 << 20)
			if err != nil {
				t.Fatal(err)
			}
			class := SSD
			if ram {
				class = RAM
			}
			v, err := Format(dev, FormatOptions{Class: class})
			if err != nil {
				t.Fatal(err)
			}
			key := testKey(55)
			old := []byte("earlier accepted")
			if _, err := testPut(v, key, old, Options{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			generation := v.Header().Generation
			h, err := v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte{'x'}, PageSize)
			_, err = h.PutReader(key, &ownedStageFaultSource{v: v, r: bytes.NewReader(data)}, uint64(len(data)), Options{Accepted: true})
			h.Close()
			// Neither class may spill: exhausted retained RAM is backpressure.
			if !errors.Is(err, ErrWritebackPressure) {
				t.Fatal("exhausted staging budget did not backpressure", err)
			}
			if v.Header().Generation != generation {
				t.Fatal("failed transaction published generation")
			}
			mustGet(t, v, key, old)
		})
	}
}

func BenchmarkOwnedStageAcceptedMiB(b *testing.B) {
	for _, op := range []string{"put", "cas"} {
		b.Run(op, func(b *testing.B) {
			dev, err := NewMemory(32 << 20)
			if err != nil {
				b.Fatal(err)
			}
			v, err := Format(dev, FormatOptions{Class: SSD})
			if err != nil {
				b.Fatal(err)
			}
			defer v.Close()
			key := testKey(91)
			payload := bytes.Repeat([]byte{'a'}, 1<<20)
			replacement := bytes.Repeat([]byte{'b'}, len(payload))
			payloads := [][]byte{payload, replacement}
			h, err := v.Open(true)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = h.Put(key, payload, Options{}); err != nil {
				b.Fatal(err)
			}
			h.Close()
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				h, err = v.Open(true)
				if err != nil {
					b.Fatal(err)
				}
				if op == "cas" {
					_, err = h.CAS(key, 0, payloads[i%2], payloads[(i+1)%2], Options{Accepted: true, WholeObject: true})
				} else {
					_, err = h.Put(key, payloads[(i+1)%2], Options{Accepted: true})
				}
				h.Close()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

// Six MiB crosses both transaction and staging RAM bounds. Iterated spilled
// pages are newly owned buffers, and closing the private spool must not remove
// or alter the final accepted image retained by the deferred group.
func TestOwnedStageSpilledTransactionPages(t *testing.T) {
	dev, err := NewMemory(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	v, err := Format(dev, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	key := testKey(63)
	a := bytes.Repeat([]byte{'a'}, 6<<20)
	b := bytes.Repeat([]byte{'b'}, len(a))
	if _, err = testPut(v, key, a, Options{}); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats().SyncOps
	if _, err = testCAS(v, key, 0, a, b, Options{Accepted: true, WholeObject: true}); err != nil {
		t.Fatal(err)
	}
	if directPages(t, v.deferred.store) == 0 || v.deferred.store.held > deferredPageLimit {
		t.Fatal("fixture retained its accepted image instead of writing in place")
	}
	if v.IOStats().SyncOps != before {
		t.Fatal("spill implicitly synced")
	}
	want := bytes.Clone(b)
	clear(b)
	mustGet(t, v, key, want)
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dev, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	mustGet(t, reopened, key, want)
}

func TestOwnedStageImmutableFrame(t *testing.T) {
	v, err := Format(newCrash(32<<20), FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err = v.SetMemoryBudget(memorybudget.New(16 << 20)); err != nil {
		t.Fatal(err)
	}
	key := testKey(72)
	want := bytes.Repeat([]byte{'a'}, 8*PageSize)
	if _, err = testPut(v, key, want, Options{}); err != nil {
		t.Fatal(err)
	}
	o, err := v.loadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	start := o.Spans[0].Location + o.Spans[0].Skip + 37
	frame := bytes.Repeat([]byte{'b'}, 97+5*PageSize)
	data := frame[97:]
	for i := range data {
		data[i] = byte(i % 251)
	}
	oversized := make([]byte, len(frame), 17<<20)
	if _, err = testPutRange(v, key, 37, oversized[97:], Options{Accepted: true}.WithImmutableFrame(oversized)); !errors.Is(err, ErrWritebackPressure) {
		t.Fatalf("unbudgeted frame accepted: %v", err)
	}
	mustGet(t, v, key, want)
	opts := Options{Accepted: true}.WithImmutableFrame(frame)
	if _, err = testCAS(v, key, 37, data, data, opts); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("stale CAS: %v", err)
	}
	mustGet(t, v, key, want)
	if _, err = testPutRange(v, key, 37, data, opts); err != nil {
		t.Fatal(err)
	}
	copy(want[37:], data)
	mustGet(t, v, key, want)
	off := (start + PageSize - 1) / PageSize * PageSize
	first := pageLookupNode(v.deferred.store.root, off)
	second := pageLookupNode(v.deferred.store.root, off+PageSize)
	if first == nil || second == nil || first != second || len(first.page) < 2*PageSize || &first.page[0] != &data[off-start] || first.owner == nil || first.owner != second.owner {
		t.Fatal("interior pages did not share the immutable frame")
	}
	// A byte edit in the middle must preserve both surviving extents and
	// the old pin without retaining any new copy of the complete payload.
	pin, err := v.PinRead(key, 0, uint64(len(want)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	if err = pin.WithRangeView(off-start+37, 3*PageSize, func(view ReadView) error {
		if len(view.Segments) != 1 || !bytes.Equal(view.Segments[0].Data, data[off-start:off-start+3*PageSize]) {
			t.Fatal("contiguous pin was fragmented")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	at := off - start + 37 + PageSize + 17
	if _, err = testPutRange(v, key, at, []byte("split"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err = pin.ReadAt(got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatal("old pin changed", err)
	}
	pin.Close()
	copy(want[at:], "split")
	mustGet(t, v, key, want)
	left := pageLookupNode(v.deferred.store.root, off)
	right := pageLookupNode(v.deferred.store.root, off+2*PageSize)
	if left == nil || right == nil || left == right || left.owner != first.owner || right.owner != first.owner {
		t.Fatal("split lost the retained neighbours")
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, key, want)
	other := bytes.Repeat([]byte{'c'}, len(data))
	if _, err = testPutRange(v, key, 37, other, opts); err != nil {
		t.Fatal(err)
	}
	copy(want[37:], other)
	clear(other)
	mustGet(t, v, key, want)
}

func BenchmarkImmutableRange(b *testing.B) {
	dev, err := NewMemory(32 << 20)
	if err != nil {
		b.Fatal(err)
	}
	v, err := Format(dev, FormatOptions{Class: SSD})
	if err != nil {
		b.Fatal(err)
	}
	defer v.Close()
	if err = v.SetMemoryBudget(memorybudget.New(64 << 20)); err != nil {
		b.Fatal(err)
	}
	key := testKey(71)
	frame := bytes.Repeat([]byte{'a'}, (1<<20)+97)
	data := frame[97:]
	if _, err = testPut(v, key, data, Options{}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err = testPutRange(v, key, 0, data, Options{Accepted: true}.WithImmutableFrame(frame)); err != nil {
			b.Fatal(err)
		}
	}
}

// A newer range may straddle both ends of several older ranges while an
// outstanding reader holds the original root. Compare against flat bytes.
func TestImmutableOverlappingRanges(t *testing.T) {
	const pages = 17
	var root *immutablePages
	defer func() { pageRelease(root) }()
	want := make([]byte, pages*PageSize)
	check := func(root *immutablePages, expected []byte) {
		t.Helper()
		for i := 0; i < len(expected); i += PageSize {
			page, flag := pageLookup(root, uint64(i))
			if expected[i] == 0 && flag == 0 {
				continue
			}
			if flag != dirtyProtected || !bytes.Equal(page, expected[i:i+PageSize]) {
				t.Fatalf("page %d mismatch", i/PageSize)
			}
		}
	}
	for k := 1; k <= 64; k++ {
		start := k * 7 % pages
		n := 1 + k*11%(pages-start)
		old := pageRetain(root)
		payload := bytes.Repeat([]byte{byte(k)}, n*PageSize)
		if err := editExtent(&root, uint64(start*PageSize), payload, dirtyProtected, &retainedPage{}, nil); err != nil {
			t.Fatal(err)
		}
		check(old, want)
		pageRelease(old)
		copy(want[start*PageSize:], payload)
		check(root, want)
	}
}

func TestOwnedStageExtentLateBudget(t *testing.T) {
	v, err := Format(newCrash(16<<20), FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	key := testKey(74)
	want := bytes.Repeat([]byte{'a'}, 16*PageSize)
	if _, err = testPut(v, key, want, Options{}); err != nil {
		t.Fatal(err)
	}
	src := bytes.Repeat([]byte{'b'}, len(want)-60)
	if _, err = testPutRange(v, key, 37, src, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	copy(want[37:], src)
	clear(src)
	o, err := v.loadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	off := (o.Spans[0].Location + o.Spans[0].Skip + 37 + PageSize - 1) / PageSize * PageSize
	first := pageLookupNode(v.deferred.store.root, off)
	if first == nil || len(first.page) < 13*PageSize || first.owner == nil {
		t.Fatal("missing contiguous private extent")
	}
	// Split the private allocation. An attached budget must not retain
	// the entire pre-split allocation under a short surviving slice.
	if _, err = testPutRange(v, key, 6*PageSize, []byte{'x'}, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	want[6*PageSize] = 'x'
	if err = v.SetMemoryBudget(memorybudget.New(16 << 20)); err != nil {
		t.Fatal(err)
	}
	survivor := pageLookupNode(v.deferred.store.root, off)
	if survivor == nil || len(survivor.page) >= len(first.page) || &survivor.page[0] == &first.page[0] {
		t.Fatal("retained uncharged backing bytes")
	}
	mustGet(t, v, key, want)
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, key, want)
}
