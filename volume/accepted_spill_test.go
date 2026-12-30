// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// directPages counts accepted pages already written in place (no RAM copy).
func directPages(t *testing.T, s *dirtyStore) int {
	t.Helper()
	n := 0
	if err := s.each(func(_ uint64, flag byte, p []byte) error {
		if flag == dirtyDirect {
			if p != nil {
				t.Fatal("direct page retained RAM")
			}
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}
func fragmentedAcceptedFixture(t *testing.T) (*Volume, *MemoryIO, Key, []byte) {
	t.Helper()
	v, d := memoryVolume(t, 64<<20)
	key := testKey(1)
	expected := bytes.Repeat([]byte("x"), 36<<10)
	if _, err := testPut(v, key, expected, Options{}); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	tx := v.transaction()
	tx.putNode(tx.sb.FreeRoot, treeNode{kind: treeFree})
	const tail = 40 << 20
	if err := tx.set(&tx.sb.FreeRoot, spaceKey(tail), tx.sb.Identity.Size-tail); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 600; i++ {
		if err := tx.set(&tx.sb.FreeRoot, spaceKey((1<<20)+i*(64<<10)+2048), 256); err != nil {
			t.Fatal(err)
		}
	}
	var free uint64
	if err := treeWalk(tx.node, tx.sb.FreeRoot, func(e treeEntry) error { free += e.value; return nil }); err != nil {
		t.Fatal(err)
	}
	for _, p := range tx.pending {
		free -= p.n
	}
	tx.sb.FreeBytes = free
	tx.sb.PayloadBytes = tx.sb.Identity.Size - scratchPages*PageSize - tx.sb.MetadataBytes - free
	if err := tx.commit(false); err != nil {
		t.Fatal(err)
	}
	v.mu.Unlock()
	return v, d, key, expected
}
func TestAcceptedSpillFragmentedGrowingCASNeedsOnlyExplicitSync(t *testing.T) {
	v, d, key, expected := fragmentedAcceptedFixture(t)
	before := v.IOStats()
	for i := 1; i <= 500; i++ {
		next := append(append([]byte{}, expected...), bytes.Repeat([]byte{byte(i)}, 96)...)
		if _, err := testCAS(v, key, 0, expected, next, Options{Accepted: true, WholeObject: true, RequestID: testID(uint64(1000 + i))}); err != nil {
			t.Fatal(i, err)
		}
		expected = next
	}
	after := v.IOStats()
	if after.SyncOps != before.SyncOps {
		t.Fatal("fragmentation forced unsolicited durability", before, after)
	}
	mustGet(t, v, key, expected)
	if generation, pending := v.PendingCheckpoint(true, uint64(len(expected))); pending || generation != 0 {
		t.Fatal("pressure asks server to Sync", generation, pending)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	w, err := Open(d, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, w, key, expected)
	t.Logf("500 changing-size CAS: dirty=%d, sync before explicit=%d; explicit added %d barriers", v.Stats().AllocatedPhysical, after.SyncOps-before.SyncOps, v.IOStats().SyncOps-after.SyncOps)
}
func TestAcceptedSpillOversizedReadAfterWriteAndCloseWithoutSync(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		t.Run(map[bool]string{false: "discard-on-close", true: "explicit-sync"}[explicit], func(t *testing.T) {
			d := newCrash(48 << 20)
			v, err := Format(d, FormatOptions{Class: SSD})
			if err != nil {
				t.Fatal(err)
			}
			key := testKey(1)
			old := []byte("previously durable")
			if _, err = testPut(v, key, old, Options{}); err != nil {
				t.Fatal(err)
			}
			before := v.IOStats()
			payload := bytes.Repeat([]byte("unsynced payload"), 1<<20)
			if _, err = testPut(v, key, payload, Options{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			// Payload goes straight to free volume space: no RAM copy, no file,
			// no Sync. Only partial/protected pages stay in bounded RAM.
			if v.deferred.store.held > deferredPageLimit || directPages(t, v.deferred.store) < len(payload)/PageSize-2 {
				t.Fatal("oversized accepted write was buffered instead of written in place", v.deferred.store.held)
			}
			mustGet(t, v, key, payload)
			if got := v.IOStats(); got.SyncOps != before.SyncOps {
				t.Fatal("oversized write requested durability", before, got)
			}
			recovered, err := Open(d.crash(), OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			mustGet(t, recovered, key, old)
			if explicit {
				if err = v.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			beforeClose := v.IOStats()
			if err = v.Close(); err != nil {
				t.Fatal(err)
			}
			if v.IOStats().SyncOps != beforeClose.SyncOps {
				t.Fatal("Close requested Sync")
			}
			recovered, err = Open(d.crash(), OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if explicit {
				mustGet(t, recovered, key, payload)
			} else {
				mustGet(t, recovered, key, old)
			}
		})
	}
}
func TestAcceptedSpillDynamicRedoAndBackpressure(t *testing.T) {
	d := newCrash(48 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	payload := bytes.Repeat([]byte("a"), 12<<20)
	if _, err = testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	replacement := bytes.Repeat([]byte("b"), len(payload))
	before := v.IOStats()
	// A ranged rewrite of durable bytes stays in place: those pages need redo.
	// Bounded ranged edits patch published pages rather than replacing the
	// complete large input with a fresh private payload claim.
	for off := 0; off < len(replacement); off += BlockSize / 2 {
		if _, err = testPutRange(v, key, uint64(off), replacement[off:min(len(replacement), off+BlockSize/2)], Options{Accepted: true}); err != nil {
			t.Fatal("ample safe space must grow beyond initial8MiB redo", err)
		}
	}
	if v.deferred.journal.n <= 8<<20 {
		t.Fatal("redo reservation did not grow")
	}
	if got := v.IOStats(); got.SyncOps != before.SyncOps {
		t.Fatal("redo growth Sync", got)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, recovered, key, replacement)
}
func TestAcceptedSpillRAMWritesInPlaceWithoutCopiesOrSync(t *testing.T) {
	v, _ := memoryVolume(t, 32<<20)
	key := testKey(1)
	if _, err := testPut(v, key, []byte("keep"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	payload := bytes.Repeat([]byte("z"), 8<<20)
	if _, err := testPut(v, key, payload, Options{Accepted: true}); err != nil {
		t.Fatal("in-place RAM payload needs no staging budget", err)
	}
	mustGet(t, v, key, payload)
	if v.deferred.store.held > deferredPageLimit || v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("RAM write buffered/synced", v.deferred.store.held)
	}
	// Rewriting durable bytes in place needs retained redo pages. That budget
	// stays bounded: exhausting it is backpressure, never a spill.
	durable := bytes.Repeat([]byte("d"), 3*PageSize)
	if _, err := testPut(v, testKey(2), durable, Options{}); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	if err := v.beginDeferred(); err != nil {
		t.Fatal(err)
	}
	v.deferred.store.limit = v.deferred.store.held
	v.mu.Unlock()
	if _, err := testCAS(v, testKey(2), PageSize, []byte("dd"), []byte("EE"), Options{Accepted: true}); !errors.Is(err, ErrBusy) {
		t.Fatal("exhausted retained budget did not backpressure", err)
	}
	mustGet(t, v, key, payload)
	mustGet(t, v, testKey(2), durable)
}
func TestAcceptedSpillMetadataAndInputFailureDoNotSync(t *testing.T) {
	d := newCrash(16 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	before := v.IOStats()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	source := func(yield func(uint64, io.Reader, uint64) error) error {
		return yield(0, bytes.NewReader([]byte("bytes")), 5)
	}
	if err = h.RestoreSeekable(key, Info{Length: 5}, source, Options{Accepted: true, ImportShadow: true}); err != nil {
		t.Fatal(err)
	}
	if err = h.RestoreRequestWithOptions(RequestRecord{ID: testID(9), Key: key, Result: Result{Info: Info{Length: 5}}}, Options{Accepted: true, ImportShadow: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = h.PutReader(key, bytes.NewReader([]byte("short")), 8<<20, Options{Accepted: true}); err == nil {
		t.Fatal("truncated payload accepted")
	}
	h.Close()
	mustGet(t, v, key, []byte("bytes"))
	if got := v.IOStats(); got.SyncOps != before.SyncOps {
		t.Fatal("metadata/failure implicitly synced", got)
	}
}
func TestAcceptedSpillDirtyIndexIsBoundedAndSorted(t *testing.T) {
	s := newDirtyStore(4, false)
	defer s.close()
	for i := 200; i >= 0; i-- {
		// Direct pages keep only their address and never consume retained RAM.
		if err := s.put(uint64(i)*PageSize, nil, dirtyDirect); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(0); i < 4; i++ {
		if err := s.put((300+i)*PageSize, bytes.Repeat([]byte{byte(i)}, PageSize), dirtyFree); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.put(400*PageSize, make([]byte, PageSize), dirtyProtected); !errors.Is(err, ErrBusy) {
		t.Fatal("retained RAM is unbounded", err)
	}
	if s.held != 4 || s.count != 205 {
		t.Fatal("incorrect accounting", s.held, s.count)
	}
	for i := 0; i < 300; i++ {
		if err := s.put(300*PageSize, bytes.Repeat([]byte("q"), PageSize), dirtyFree); err != nil {
			t.Fatal(err)
		}
	}
	if s.count != 205 || s.held != 4 {
		t.Fatal("overwriting a hot page grew the dirty index")
	}
	// A retained free page may be written in place later, releasing its RAM.
	if err := s.put(300*PageSize, nil, dirtyDirect); err != nil || s.held != 3 {
		t.Fatal("direct rewrite kept RAM", s.held, err)
	}
	if err := s.put(PageSize, make([]byte, PageSize), dirtyProtected); !errors.Is(err, ErrCorrupt) {
		t.Fatal("baseline class changed", err)
	}
	s = newDirtyStore(4, false)
	defer s.close()
	for i := 200; i >= 0; i-- {
		if err := s.put(uint64(i)*PageSize, nil, dirtyDirect); err != nil {
			t.Fatal(err)
		}
	}
	last := uint64(0)
	count := 0
	if err := s.eachSorted(func(off uint64, _ byte, p []byte) error {
		if count > 0 && off <= last {
			t.Fatal("unsorted", off, last)
		}
		last = off
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 201 {
		t.Fatal(count)
	}
}

func TestAcceptedSpillCrashAtEveryExplicitCheckpointStep(t *testing.T) {
	base := newCrash(4 << 20)
	v, err := Format(base, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	old := bytes.Repeat([]byte("o"), 64<<10)
	// Exercise a new direct allocation alongside the protected CAS pages.
	next := bytes.Repeat([]byte("n"), len(old)+PageSize)
	if _, err = testPut(v, key, old, Options{}); err != nil {
		t.Fatal(err)
	}
	// Ranged edits of a durable object remain protected redo pages, so the
	// checkpoint still crosses its journal, anchor and in-place fault points.
	ranged := testKey(2)
	// Keep independent application fault points even when WAL frames coalesce.
	const editedPages = 32
	durable := bytes.Repeat([]byte("d"), editedPages*PageSize)
	if _, err = testPut(v, ranged, durable, Options{}); err != nil {
		t.Fatal(err)
	}
	edited := bytes.Clone(durable)
	for page := 0; page < editedPages; page++ {
		copy(edited[page*PageSize+7:], "EE")
	}
	for _, through := range []bool{false, true} {
		for _, persist := range []bool{false, true} {
			failures := 0
			for step := 1; step < 160; step++ {
				d := base.crash()
				w, err := Open(d, OpenOptions{})
				if err != nil {
					t.Fatal(err)
				}
				syncs := w.IOStats().SyncOps
				if _, err = testPut(w, key, next, Options{Accepted: true}); err != nil {
					t.Fatal(err)
				}
				if directPages(t, w.deferred.store) == 0 {
					t.Fatal("fault test did not write payload in place")
				}
				for page := 0; page < editedPages; page++ {
					if _, err = testCAS(w, ranged, uint64(page*PageSize+7), []byte("dd"), []byte("EE"), Options{Accepted: true}); err != nil {
						t.Fatal(err)
					}
				}
				if w.IOStats().SyncOps != syncs {
					t.Fatal("accepted preparation synced backend")
				}
				// Unsynced in-place payload must not survive as a confirmed image.
				if early, err := Open(d.crash(), OpenOptions{}); err != nil {
					t.Fatal(err)
				} else {
					mustGet(t, early, key, old)
					early.Close()
				}
				d.steps = 0
				d.fail = step
				d.writeThrough = through
				d.persistFailedSync = persist
				commitErr := w.Sync()
				if commitErr != nil {
					failures++
					if !errors.Is(commitErr, ErrRecovery) {
						t.Fatal(commitErr)
					}
				}
				recovered, err := Open(d.crash(), OpenOptions{})
				if err != nil {
					t.Fatalf("through=%v persist=%v step=%d recovery=%v", through, persist, step, err)
				}
				got, _, err := testGet(recovered, key)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, old) && !bytes.Equal(got, next) || commitErr == nil && !bytes.Equal(got, next) {
					t.Fatalf("step=%d mixed or lost confirmed image", step)
				}
				// Both objects belong to one accepted group: all or nothing.
				want := durable
				if bytes.Equal(got, next) {
					want = edited
				}
				mustGet(t, recovered, ranged, want)
				w.Close()
				recovered.Close()
				if commitErr == nil {
					break
				}
			}
			if failures < 35 {
				t.Fatal("spilled write/anchor/fence fault points not exercised", failures)
			}
		}
	}
}
func TestAcceptedSpillFailureFencesWithoutSync(t *testing.T) {
	d := newCrash(32 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	if _, err = testPut(v, key, []byte("old durable bytes"), Options{}); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("p"), 8<<20)
	if _, err = testPut(v, key, payload, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if directPages(t, v.deferred.store) == 0 {
		t.Fatal("payload was not written in place")
	}
	// A failed in-place payload write is an ambiguous volatile publication and
	// fences this instance. It cannot Sync accepted bytes to repair the failure.
	d.steps, d.fail = 0, 1
	before := v.IOStats()
	_, err = testPut(v, testKey(9), bytes.Repeat([]byte("must not publish"), 1<<16), Options{Accepted: true})
	if !errors.Is(err, ErrRecovery) && !errors.Is(err, io.ErrShortWrite) {
		t.Fatal("unexpected private write failure", err)
	}
	if errors.Is(err, ErrRecovery) {
		if _, err = testPut(v, testKey(10), []byte("later"), Options{Accepted: true}); !errors.Is(err, ErrRecovery) {
			t.Fatal("fenced instance accepted another write", err)
		}
	} else {
		// Unpublished private bytes cannot corrupt any earlier accepted object.
		mustGet(t, v, key, payload)
		if _, _, e := testGet(v, testKey(9)); !errors.Is(e, ErrNotFound) {
			t.Fatal("failed private payload became visible", e)
		}
		if _, err = testPut(v, testKey(10), []byte("later"), Options{Accepted: true}); err != nil {
			t.Fatal("private abort fenced published state", err)
		}
	}
	if after := v.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("write failure forced durable fallback", before, after)
	}
	recovered, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, recovered, key, []byte("old durable bytes"))
	if _, _, err = testGet(recovered, testKey(9)); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	v.Close()
}
func TestAcceptedSpillNoSafeRedoBackpressuresBeforePublication(t *testing.T) {
	d := newCrash(4 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	old := bytes.Repeat([]byte("o"), 3<<20)
	if _, err = testPut(v, key, old, Options{}); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	generation := v.Header().Generation
	_, err = testPut(v, key, bytes.Repeat([]byte("n"), len(old)), Options{Accepted: true})
	if !errors.Is(err, ErrFull) {
		t.Fatal("no safe persistent writeback space must return507", err)
	}
	if v.Header().Generation != generation {
		t.Fatal("rejected overwrite published metadata")
	}
	mustGet(t, v, key, old)
	if after := v.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("redo pressure forced Sync", after)
	}
	v.Close()
}
func TestAcceptedSpillReadersAndLaterTailDuringExplicitFence(t *testing.T) {
	d := newCrash(16 << 20)
	gate := &checkpointGateIO{VolumeIO: d}
	v, err := Format(gate, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	old := bytes.Repeat([]byte("o"), 64<<10)
	next := bytes.Repeat([]byte("n"), len(old))
	if _, err = testPut(v, key, old, Options{}); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	if err = v.beginDeferred(); err != nil {
		t.Fatal(err)
	}
	v.mu.Unlock()
	if _, err = testPut(v, key, next, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	entered, release := gate.arm(nil)
	defer release()
	done := make(chan error, 1)
	go func() { done <- v.Sync() }()
	<-entered
	mustGet(t, v, key, next)
	if _, err = testPut(v, testKey(2), []byte("later unsynced tail"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, testKey(2), []byte("later unsynced tail"))
	release()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	beforeClose := v.IOStats()
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	if v.IOStats().SyncOps != beforeClose.SyncOps {
		t.Fatal("Close synced later tail")
	}
	recovered, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, recovered, key, next)
	if _, _, err = testGet(recovered, testKey(2)); !errors.Is(err, ErrNotFound) {
		t.Fatal("old fence included a later tail", err)
	}
}

// Retained pages never move to a temporary file. A poisoned store stays
// poisoned: an inconsistent class change cannot be followed by silent reuse.
func TestAcceptedSpillInitialMigrationFailureNeverReusesPartialIndex(t *testing.T) {
	s := newDirtyStore(2, false)
	defer s.close()
	old := bytes.Repeat([]byte("old"), PageSize/3+1)[:PageSize]
	for _, off := range []uint64{PageSize, 2 * PageSize} {
		if err := s.put(off, old, dirtyProtected); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.put(3*PageSize, old, dirtyProtected); !errors.Is(err, ErrBusy) {
		t.Fatal("bounded store spilled instead of backpressure", err)
	}
	if p, ok, err := s.get(PageSize); err != nil || !ok || !bytes.Equal(p, old) {
		t.Fatal("backpressure lost a retained page", ok, err)
	}
	if err := s.put(PageSize, nil, dirtyDirect); !errors.Is(err, ErrCorrupt) {
		t.Fatal("protected page became direct", err)
	}
	if p, ok, err := s.get(PageSize); err == nil || p != nil || ok {
		t.Fatal("poisoned store looked usable", ok, err)
	}
	if err := s.put(4*PageSize, nil, dirtyDirect); err == nil {
		t.Fatal("poisoned store reused")
	}
}

// Exhausting retained RAM rejects the new mutation before its publication; the
// earlier accepted image stays readable and nothing is synced or fenced.
func TestAcceptedSpillPartialParentMergeIsFenced(t *testing.T) {
	d := newCrash(8 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	if _, err = testPut(v, key, []byte("durable old"), Options{}); err != nil {
		t.Fatal(err)
	}
	accepted := bytes.Repeat([]byte("a"), 8192)
	if _, err = testPut(v, key, accepted, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	group := v.deferred
	group.store.limit = group.store.held - 1
	before := v.IOStats()
	generation := v.Header().Generation
	_, err = testPut(v, testKey(77), []byte("new object"), Options{Accepted: true})
	if !errors.Is(err, ErrWritebackPressure) {
		t.Fatal("exhausted retained RAM was not backpressure", err)
	}
	if v.Header().Generation != generation {
		t.Fatal("rejected merge published generation")
	}
	mustGet(t, v, key, accepted)
	if after := v.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("pressure forced Sync", after)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	v.Close()
	recovered, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, recovered, key, accepted)
}

func TestAcceptedSpillExternalMergePassesAreBounded(t *testing.T) {
	s := newDirtyStore(3, false)
	defer s.close()
	for i := 200; i >= 0; i-- {
		var page []byte
		flag := dirtyDirect
		if i%100 == 0 {
			page, flag = make([]byte, PageSize), dirtyFree
		}
		if err := s.put(uint64(i)*PageSize, page, flag); err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	if err := s.eachSorted(func(off uint64, flag byte, p []byte) error {
		if off != uint64(count)*PageSize || (flag == dirtyDirect) != (p == nil) {
			t.Fatal("sorted iteration lost ordering or page class", off, count)
		}
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 201 || s.held != 3 {
		t.Fatal("iteration changed memory bound", count, s.held)
	}
}

func TestAcceptedSpillFullVolumeDeleteUsesScratchWithoutSync(t *testing.T) {
	d := newCrash(1 << 20)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	payload := bytes.Repeat([]byte("p"), (1<<20)-int(dataStart)-objectHeader-spanBytes-2*PageSize)
	if _, err = testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	if v.Header().FreeBytes >= deferredJournalBytes {
		t.Fatal("fixture is not nearly full", v.Header().FreeBytes)
	}
	before := v.IOStats()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.Delete(key, Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal("full accepted delete should use fixed scratch", err)
	}
	if got := v.IOStats(); got.SyncOps != before.SyncOps {
		t.Fatal("accepted delete synced/wrote backend", before, got)
	}
	old, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, old, key, payload)
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = testGet(recovered, key); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}
