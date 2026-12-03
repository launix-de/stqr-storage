// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"hash/crc32"
	"io"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

type writebackTestIO struct {
	*crashIO
	syncs          int
	reads          uint64
	readFail       bool
	failReadOffset uint64
	failReadCount  int
}

func (d *writebackTestIO) Sync() error { d.syncs++; return d.crashIO.Sync() }
func (d *writebackTestIO) ReadAt(p []byte, off int64) (int, error) {
	d.reads += uint64(len(p))
	if d.failReadCount > 0 && uint64(off) == d.failReadOffset {
		d.failReadCount--
		return 0, io.ErrUnexpectedEOF
	}
	if d.readFail && off >= 4*PageSize {
		return 0, io.ErrUnexpectedEOF
	}
	return d.crashIO.ReadAt(p, off)
}

func TestOptionalWritebackCloseReopenNoSync(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(8 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	stable := bytes.Clone(d.stable)
	if _, e = testPut(v, testKey(1), []byte("accepted overwrite"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte("new payload"), 10000)
	if _, e = testPut(v, testKey(2), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	before := d.syncs
	token := ID{1, 9}
	fact, e := v.CloseWithWritebackToken(token)
	if e != nil {
		t.Fatal(e)
	}
	if !fact.Complete || fact.CutToken != token || d.syncs != before {
		t.Fatal("writeback is not unconfirmed", fact, d.syncs, before)
	}
	d.reads = 0
	start := time.Now()
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	t.Logf("pending-tail validation bytes=%d elapsed=%s", d.reads, time.Since(start))
	got, ok := r.RestoredWritebackFact()
	if !ok || got != fact || d.syncs != before {
		t.Fatal("restored fact", got, fact, ok)
	}
	mustGet(t, r, testKey(1), []byte("accepted overwrite"))
	mustGet(t, r, testKey(2), payload)
	// A process restart sees OS writeback; a power cut need not. Never claim
	// accepted bytes became confirmed simply because Close returned a fact.
	power := &crashIO{live: bytes.Clone(stable), stable: stable}
	old, e := Open(power, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	mustGet(t, old, testKey(1), []byte("confirmed"))
	if _, _, e = testGet(old, testKey(2)); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	if e = r.Sync(); e != nil {
		t.Fatal(e)
	}
	after, e := Open(d.crash(), OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	mustGet(t, after, testKey(2), payload)
}

func TestOptionalWritebackFailureAtEveryWrite(t *testing.T) {
	var failed int
	for cut := 1; cut < 150; cut++ {
		d := &writebackTestIO{crashIO: newCrash(4 << 20)}
		v, e := Format(d, FormatOptions{Class: SSD})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
			t.Fatal(e)
		}
		// Ranged edits of durable payload stay protected redo pages, so Close
		// still crosses many write boundaries although new payload is in place.
		durable := bytes.Repeat([]byte("d"), 64<<10)
		if _, e = testPut(v, testKey(3), durable, Options{}); e != nil {
			t.Fatal(e)
		}
		edited := bytes.Clone(durable)
		for _, at := range []int{100, 20000, 40000, 60000} {
			if _, e = testCAS(v, testKey(3), uint64(at), []byte("dd"), []byte("EE"), Options{Accepted: true}); e != nil {
				t.Fatal(e)
			}
			copy(edited[at:], "EE")
		}
		target := bytes.Repeat([]byte("accepted"), 9000)
		if _, e = testPut(v, testKey(1), []byte("changed"), Options{Accepted: true}); e != nil {
			t.Fatal(e)
		}
		if _, e = testPut(v, testKey(2), target, Options{Accepted: true}); e != nil {
			t.Fatal(e)
		}
		before := d.syncs
		d.fail = d.steps + cut
		fact, closeErr := v.CloseWithWritebackToken(ID{byte(cut)})
		if d.syncs != before {
			t.Fatal("Close synced", cut)
		}
		r, e := Open(d, OpenOptions{})
		if e != nil {
			t.Fatalf("optional failure blocks canonical cut%d: %v", cut, e)
		}
		if got, ok := r.RestoredWritebackFact(); ok {
			if closeErr != nil || got != fact {
				t.Fatal("false optional coverage", cut, closeErr)
			}
			mustGet(t, r, testKey(1), []byte("changed"))
			mustGet(t, r, testKey(2), target)
			mustGet(t, r, testKey(3), edited)
		} else {
			if closeErr == nil {
				t.Fatal("successfulClose failedrestoration", cut)
			}
			mustGet(t, r, testKey(1), []byte("confirmed"))
			mustGet(t, r, testKey(3), durable)
			if _, _, e = testGet(r, testKey(2)); !errors.Is(e, ErrNotFound) {
				t.Fatalf("hybrid cut%d: %v", cut, e)
			}
		}
		if closeErr == nil {
			break
		}
		failed++
	}
	if failed < 8 {
		t.Fatal("insufficient write boundaries", failed)
	}
}

func TestOptionalWritebackReadFailureFallsBack(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = v.CloseWithWritebackToken(ID{8}); e != nil {
		t.Fatal(e)
	}
	// Only the optional payload read fails. Canonical root pages remain readable.
	anchor := uint64(2+v.sb.Generation%2) * PageSize
	start := diskOrder.Uint64(d.live[anchor+16:])
	saved := bytes.Clone(d.live[start : start+PageSize])
	clear(d.live[start : start+PageSize])
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if _, ok := r.RestoredWritebackFact(); ok {
		t.Fatal("corrupt payload covered")
	}
	mustGet(t, r, testKey(1), []byte("confirmed"))
	copy(d.live[start:start+PageSize], saved)
}

func TestOptionalWritebackEmptyCutAndRepeatedRestarts(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	for n := byte(1); n <= 4; n++ {
		before := d.syncs
		fact, e := v.CloseWithWritebackToken(ID{n})
		if e != nil {
			t.Fatal(e)
		}
		if !fact.Complete || d.syncs != before {
			t.Fatal("empty cut", fact)
		}
		v, e = Open(d, OpenOptions{})
		if e != nil {
			t.Fatal(e)
		}
		got, ok := v.RestoredWritebackFact()
		if !ok || got != fact {
			t.Fatal("fact", got, fact)
		}
		if _, e = testPut(v, testKey(uint64(n)), []byte{n}, Options{Accepted: true}); e != nil {
			t.Fatal(e)
		}
	}
	if e = v.Sync(); e != nil {
		t.Fatal(e)
	}
	v, e = Open(d.crash(), OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	for n := byte(1); n <= 4; n++ {
		mustGet(t, v, testKey(uint64(n)), []byte{n})
	}
}

func TestOptionalWritebackTransientReadFailureIsOptional(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = v.CloseWithWritebackToken(ID{2}); e != nil {
		t.Fatal(e)
	}
	anchor := uint64(2+v.sb.Generation%2) * PageSize
	d.failReadOffset = diskOrder.Uint64(d.live[anchor+16:])
	d.failReadCount = 1
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal("transient optional read blocked canonical", e)
	}
	if _, ok := r.RestoredWritebackFact(); ok {
		t.Fatal("failed candidate becamecoverage")
	}
	mustGet(t, r, testKey(1), []byte("confirmed"))
}

func TestOptionalWritebackFreePayloadMustAuthenticate(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(2), bytes.Repeat([]byte("newfreepayload"), 8000), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	var off uint64
	v.deferred.store.eachSorted(func(pos uint64, flag byte, _ []byte) error {
		if flag == dirtyFree || flag == dirtyDirect {
			off = pos
		}
		return nil
	})
	if off == 0 {
		t.Fatal("no freepayload")
	}
	if _, e = v.CloseWithWritebackToken(ID{3}); e != nil {
		t.Fatal(e)
	}
	d.live[off] ^= 0x40
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if _, ok := r.RestoredWritebackFact(); ok {
		t.Fatal("unauthenticated freepayload")
	}
	mustGet(t, r, testKey(1), []byte("confirmed"))
	if _, _, e = testGet(r, testKey(2)); !errors.Is(e, ErrNotFound) {
		t.Fatal("hybrid", e)
	}
}

func TestOptionalWritebackNeverHidesStrictCorruption(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = v.CloseWithWritebackToken(ID{4}); e != nil {
		t.Fatal(e)
	}
	off := uint64(2+v.sb.Generation%2) * PageSize
	strict := bytes.Clone(d.live[off : off+PageSize])
	copy(strict, "STQRCMT2")
	diskOrder.PutUint64(strict[8:], v.sb.Generation+1)
	diskOrder.PutUint32(strict[PageSize-4:], crc32.Checksum(strict[:PageSize-4], crcTable))
	other := uint64(2+(v.sb.Generation+1)%2) * PageSize
	copy(d.live[other:other+PageSize], strict)
	if _, e = Open(d, OpenOptions{}); !errors.Is(e, ErrCorrupt) {
		t.Fatal("strictcorruptionhidden", e)
	}
}

func TestOptionalWritebackLeavesCanonicalProtectedBytesUntouched(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), bytes.Repeat([]byte("old"), 3000), Options{}); e != nil {
		t.Fatal(e)
	}
	baseline := bytes.Clone(d.live)
	base, e := Open(&crashIO{live: bytes.Clone(baseline)}, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("new"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(2), bytes.Repeat([]byte("payload"), 9000), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = v.CloseWithWritebackToken(ID{5}); e != nil {
		t.Fatal(e)
	}
	for off := uint64(0); off < uint64(len(baseline)); off += PageSize {
		if bytes.Equal(baseline[off:off+PageSize], d.live[off:off+PageSize]) {
			continue
		}
		if off >= 2*PageSize && off < treeStart {
			continue
		}
		free, e := freeContains(base.node, base.sb.FreeRoot, off, PageSize)
		if e != nil {
			t.Fatal(e)
		}
		if !free {
			t.Fatalf("canonical protectedpage overwritten at%d", off)
		}
	}
}

func TestOptionalWritebackAccountingSurvivesRepeatedConfigure(t *testing.T) {
	v, name, path, _ := accountingCacheFixture(t)
	if _, e := testPut(v, testKey(2001), []byte("accepted counters"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e := v.CloseWithWritebackToken(ID{8}); e != nil {
		t.Fatal(e)
	}
	v = reopenAccountingFile(t, name)
	defer v.Close()
	cfg := AccountingOptions{CachePath: path, Stamp: cacheOwnershipStamp(1), Include: cacheInclude}
	before := v.IOStats()
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("restored aggregate cache", ready, e)
	}
	if after := v.IOStats(); after != before {
		t.Fatal("optional accounting scanned storage", before, after)
	}
	if _, e := testPut(v, testKey(2002), []byte("new maintained counters"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	want := accountingUsage(t, v)
	before = v.IOStats()
	for n := 0; n < 3; n++ {
		if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
			t.Fatal("reconfigure lost maintained facts", ready, e)
		}
	}
	got := accountingUsage(t, v)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("stale restored counters", got, want)
	}
	if after := v.IOStats(); after != before {
		t.Fatal("reconfigure rescanned", before, after)
	}
}

func TestOptionalWritebackLargerTailIsBoundedAndAuthenticated(t *testing.T) {
	path := t.TempDir() + "/volume"
	v, e := New(path, 32<<20, SSD)
	if e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte("bigpayload"), 600000)
	if _, e = testPut(v, testKey(7), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	before := v.IOStats()
	fact, e := v.CloseWithWritebackToken(ID{7})
	if e != nil {
		t.Fatal(e)
	}
	if !fact.Complete || v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("close fenced")
	}
	start := time.Now()
	v, e = New(path, 0, SSD)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	t.Logf("file pending-tail validation: payload=%d readBytes=%d elapsed=%s cachedPages=%d cap=%d", len(payload), v.IOStats().ReadBytes+v.IOStats().ViewReadBytes, time.Since(start), v.deferred.store.held, deferredPageLimit)
	if v.deferred.store.held > deferredPageLimit {
		t.Fatal("unbounded restored payload RAM")
	}
	got, ok := v.RestoredWritebackFact()
	if !ok || got != fact {
		t.Fatal("large cut not covered")
	}
	mustGet(t, v, testKey(7), payload)
}

type writebackRecordedWrite struct {
	off  int64
	data []byte
}
type writebackRecordingIO struct {
	*writebackTestIO
	record bool
	writes []writebackRecordedWrite
}

func (d *writebackRecordingIO) WriteAt(p []byte, off int64) (int, error) {
	if d.record {
		d.writes = append(d.writes, writebackRecordedWrite{off, bytes.Clone(p)})
	}
	return d.writebackTestIO.WriteAt(p, off)
}

func TestOptionalWritebackArbitraryOSWritebackSubsets(t *testing.T) {
	d := &writebackRecordingIO{writebackTestIO: &writebackTestIO{crashIO: newCrash(4 << 20)}}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	canonical := bytes.Clone(d.live)
	if _, e = testPut(v, testKey(1), []byte("new protected data"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	target := bytes.Repeat([]byte("new free data"), 5000)
	if _, e = testPut(v, testKey(2), target, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	d.record = true
	if _, e = v.CloseWithWritebackToken(ID{1}); e != nil {
		t.Fatal(e)
	}
	random := rand.New(rand.NewSource(9317))
	for trial := 0; trial < 100; trial++ {
		model := &crashIO{live: bytes.Clone(canonical)}
		// The anchor can reach storage before the pages it names. Partial and
		// reordered writes must never turn an intact canonical image into a hybrid.
		order := random.Perm(len(d.writes))
		for _, i := range order {
			w := d.writes[i]
			switch random.Intn(4) {
			case 0:
				continue
			case 1:
				model.WriteAt(w.data[:len(w.data)/2], w.off)
			default:
				model.WriteAt(w.data, w.off)
			}
		}
		recovered, e := Open(model, OpenOptions{})
		if e != nil {
			t.Fatalf("optional subset%d blocks startup: %v", trial, e)
		}
		if _, ok := recovered.RestoredWritebackFact(); ok {
			mustGet(t, recovered, testKey(1), []byte("new protected data"))
			mustGet(t, recovered, testKey(2), target)
		} else {
			mustGet(t, recovered, testKey(1), []byte("confirmed"))
			if _, _, e = testGet(recovered, testKey(2)); !errors.Is(e, ErrNotFound) {
				t.Fatal("hybrid", trial, e)
			}
		}
	}
}

func TestOptionalWritebackMalformedAnchorIsOnlyCacheMiss(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if _, e = v.CloseWithWritebackToken(ID{2}); e != nil {
		t.Fatal(e)
	}
	complete := bytes.Clone(d.live)
	slot := uint64(2+v.sb.Generation%2) * PageSize
	cases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"wrong-volume", func(a []byte) { a[64] ^= 1 }},
		{"wrong-base-fingerprint", func(a []byte) { a[88] ^= 1 }},
		{"wrong-base-generation", func(a []byte) { diskOrder.PutUint64(a[80:], 999) }},
		{"old-target", func(a []byte) { diskOrder.PutUint64(a[8:], 0) }},
		{"too-long", func(a []byte) { diskOrder.PutUint64(a[24:], ^uint64(0)) }},
		{"unaligned-journal", func(a []byte) { diskOrder.PutUint64(a[16:], 4*PageSize+1) }},
		{"out-of-bounds-journal", func(a []byte) { diskOrder.PutUint64(a[16:], uint64(len(d.live))) }},
		{"zero-arena", func(a []byte) { diskOrder.PutUint64(a[136:], 0) }},
		{"overlapping-header", func(a []byte) { diskOrder.PutUint64(a[16:], 0) }},
		{"bad-payload-hash", func(a []byte) { a[32] ^= 1 }},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			m := &crashIO{live: bytes.Clone(complete)}
			a := m.live[slot : slot+PageSize]
			tt.mutate(a)
			diskOrder.PutUint32(a[PageSize-4:], checksum(a[:PageSize-4]))
			r, e := Open(m, OpenOptions{})
			if e != nil {
				t.Fatal(e)
			}
			if _, ok := r.RestoredWritebackFact(); ok {
				t.Fatal("malformed coverage")
			}
			mustGet(t, r, testKey(1), []byte("confirmed"))
		})
	}
}

func TestOptionalWritebackFailedNewCutDoesNotRequireRecoveryState(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	// Simulate the transient ReadAt failure while preparing the new writeback cut.
	// It must not leave a required record that prevents old canonical from opening.
	d.failReadOffset = 0
	d.failReadCount = 1
	fact, e := v.CloseWithWritebackToken(ID{8})
	if e == nil || fact.Complete {
		t.Fatal("failed cut reported coverage", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal("failed optional cut blocked startup", e)
	}
	mustGet(t, r, testKey(1), []byte("confirmed"))
}

func TestOptionalWritebackRestoreThenGrowCompactAndReuseWAL(t *testing.T) {
	path := t.TempDir() + "/volume"
	v, e := New(path, 16<<20, SSD)
	if e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte("new-data"), 700000)
	if _, e = testPut(v, testKey(1), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if v.deferred.journal.n <= scratchPages*PageSize {
		t.Log("protected-onlyredo still fits scratch; optional descriptor grows atClose")
	}
	fact, e := v.CloseWithWritebackToken(ID{1})
	if e != nil {
		t.Fatal(e)
	}
	v, e = New(path, 0, SSD)
	if e != nil {
		t.Fatal(e)
	}
	if got, ok := v.RestoredWritebackFact(); !ok || got != fact {
		t.Fatal("firstcut", got)
	}
	if v.deferred.journal.n <= scratchPages*PageSize {
		t.Fatal("large optional descriptor did not grow WAL")
	}
	if e = v.Grow(32 << 20); e != nil {
		t.Fatal(e)
	}
	if e = v.Compact(); e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(2), []byte("accepted after maintenance"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	before := v.IOStats().SyncOps
	next, e := v.CloseWithWritebackToken(ID{2})
	if e != nil {
		t.Fatal(e)
	}
	if v.IOStats().SyncOps != before {
		t.Fatal("close implicitly confirmed")
	}
	v, e = New(path, 0, SSD)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	if got, ok := v.RestoredWritebackFact(); !ok || got != next {
		t.Fatal("reusedWALcut", got)
	}
	if v.Header().Identity.Size != 32<<20 {
		t.Fatal("growth rolled back")
	}
	mustGet(t, v, testKey(1), payload)
	mustGet(t, v, testKey(2), []byte("accepted after maintenance"))
	if e = v.Sync(); e != nil {
		t.Fatal(e)
	}
	if e = v.Close(); e != nil {
		t.Fatal(e)
	}
	v, e = New(path, 0, SSD)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	if _, ok := v.RestoredWritebackFact(); ok {
		t.Fatal("stale optionalcut survived newer canonical fingerprint")
	}
	mustGet(t, v, testKey(1), payload)
}

func TestOptionalWritebackValidatesActiveRootAfterCollapseAndReuse(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(8 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	for n := uint64(1); n <= 180; n++ {
		if _, e = testPut(v, testKey(n), []byte{byte(n)}, Options{Accepted: true}); e != nil {
			t.Fatal(e)
		}
	}
	if e = v.Sync(); e != nil {
		t.Fatal(e)
	}
	oldRoot := v.Header().ObjectRoot
	node, e := v.node(oldRoot)
	if e != nil || node.level == 0 {
		t.Fatal("fixture root didnot split", e)
	}
	records := make([]ObjectRecord, 0, 179)
	for n := uint64(2); n <= 180; n++ {
		records = append(records, ObjectRecord{Key: testKey(n)})
	}
	h, e := v.Open(true)
	if e != nil {
		t.Fatal(e)
	}
	_, e = h.PurgeBatchAccepted(records)
	h.Close()
	if e != nil {
		t.Fatal(e)
	}
	if v.Header().ObjectRoot == oldRoot {
		t.Fatal("fixture root didnot collapse")
	}
	// New PUTs reserve only durable-free final payload locations. Force metadata
	// reuse explicitly so the test still exercises a retired canonical root page,
	// without depending on the old whole-PUT allocator overwriting that page.
	v.mu.Lock()
	v.beginStaging()
	tx := v.transaction()
	currentRoot := tx.sb.ObjectRoot
	activeNode, moveErr := tx.node(currentRoot)
	if moveErr == nil {
		tx.pending = append(tx.pending, allocation{oldRoot, PageSize, true})
		tx.busy = append(tx.busy, allocation{oldRoot, PageSize, true})
		tx.sb.FreeBytes -= PageSize
		tx.sb.MetadataBytes += PageSize
		tx.putNode(oldRoot, activeNode)
		tx.sb.ObjectRoot = oldRoot
		tx.release(currentRoot, PageSize, true)
		moveErr = tx.commit(false)
	}
	tx.close()
	v.endStaging()
	v.mu.Unlock()
	if moveErr != nil {
		t.Fatal("reuse former root as active metadata", moveErr)
	}
	last := uint64(1000)
	if _, e = testPut(v, testKey(last), bytes.Repeat([]byte{0xd3}, PageSize), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	fact, e := v.CloseWithWritebackToken(ID{3})
	if e != nil {
		t.Fatal(e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal("valid activecut blocked by stale canonicalroot", e)
	}
	if got, ok := r.RestoredWritebackFact(); !ok || got != fact {
		t.Fatal("lost valid reusedrootcut")
	}
	mustGet(t, r, testKey(1), []byte{1})
	mustGet(t, r, testKey(last), bytes.Repeat([]byte{0xd3}, PageSize))
}
