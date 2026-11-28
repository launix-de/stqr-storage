// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"
)

type writebackTestIO struct {
	*crashIO
	syncs    int
	reads    uint64
	readFail bool
}

func (d *writebackTestIO) Sync() error { d.syncs++; return d.crashIO.Sync() }
func (d *writebackTestIO) ReadAt(p []byte, off int64) (int, error) {
	d.reads += uint64(len(p))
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
		} else {
			mustGet(t, r, testKey(1), []byte("confirmed"))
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
