// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
)

type casReaderProbe struct {
	reader io.Reader
	hashed bool
	bytes  int
	calls  int
}

func (p *casReaderProbe) Read(b []byte) (int, error) {
	pcs := make([]uintptr, 32)
	n := runtime.Callers(1, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, "io.(*teeReader).Read") {
			p.hashed = true
		}
		if !more {
			break
		}
	}
	n, err := p.reader.Read(b)
	p.bytes += n
	p.calls++
	return n, err
}

type casSourceFailure struct{ err error }

func (r casSourceFailure) Read([]byte) (int, error) { return 0, r.err }

func TestCASReaderLargeAtomicWithoutUnusedHash(t *testing.T) {
	v, err := NewRAM(24 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	k := testKey(980)
	old := bytes.Repeat([]byte("a"), (1<<20)+123)
	next := bytes.Repeat([]byte("b"), len(old)+81)
	if _, err = h.Put(k, old, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	probe := &casReaderProbe{reader: bytes.NewReader(append(append([]byte{}, next...), 'z'))}
	before := v.ioStatsLocked()
	if _, err = h.CASReader(k, 0, old, probe, uint64(len(next)), Options{Accepted: true, WholeObject: true}); err != nil {
		t.Fatal(err)
	}
	if probe.hashed || probe.bytes != len(next) {
		t.Fatal("zero receipt CAS hashed or over-read", probe.hashed, probe.bytes)
	}
	got, _, err := h.Get(k)
	if err != nil || !bytes.Equal(got, next) {
		t.Fatal("large CAS incorrect", len(got), err)
	}
	if v.ioStatsLocked().SyncOps != before.SyncOps {
		t.Fatal("CAS implicitly synced")
	}
	// Byte-slice CAS uses the same generic reader implementation and has no 1MiB limit.
	if _, err = h.CAS(k, 0, next, old, Options{Accepted: true, WholeObject: true}); err != nil {
		t.Fatal(err)
	}
}
func TestCASReaderShortSourceRollsBackAndRangeGrows(t *testing.T) {
	v, err := NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	k := testKey(981)
	old := bytes.Repeat([]byte("o"), PageSize*3)
	if _, err = h.Put(k, old, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	generation, err := h.Generation()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.CASReader(k, 0, old, bytes.NewReader(bytes.Repeat([]byte("x"), PageSize+3)), uint64(len(old)), Options{Accepted: true, WholeObject: true}); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	got, _, err := h.Get(k)
	after, genErr := h.Generation()
	if err != nil || genErr != nil || !bytes.Equal(got, old) || after != generation {
		t.Fatal("short reader published partial state", err)
	}
	failure := errors.New("CAS replacement source failed")
	if _, err = h.CASReader(k, 0, old, io.MultiReader(bytes.NewReader(bytes.Repeat([]byte("z"), PageSize+1)), casSourceFailure{failure}), uint64(len(old)), Options{Accepted: true, WholeObject: true}); !errors.Is(err, failure) {
		t.Fatal("source failure was lost", err)
	}
	got, _, err = h.Get(k)
	after, genErr = h.Generation()
	if err != nil || genErr != nil || !bytes.Equal(got, old) || after != generation {
		t.Fatal("failing reader published partial state", err)
	}
	if _, err = h.CASReader(k, 1<<40, make([]byte, 3), bytes.NewReader([]byte("end")), 3, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	got, info, err := h.GetRange(k, 1<<40, 3)
	if err != nil || string(got) != "end" || info.Length != (1<<40)+3 {
		t.Fatal(got, info, err)
	}
	if _, err = h.CASReader(k, 0, []byte{0}, nil, 2, Options{Accepted: true}); !errors.Is(err, ErrRange) {
		t.Fatal("mismatched range accepted", err)
	}
	if _, err = h.CASReader(k, 0, nil, nil, ^uint64(0), Options{Accepted: true, WholeObject: true}); !errors.Is(err, ErrRange) {
		t.Fatal("unrepresentable length accepted", err)
	}
}
func TestCASReaderRetryUsesCurrentExpectedBytes(t *testing.T) {
	v, err := NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	k := testKey(982)
	old, next := []byte("before"), []byte("after")
	if _, err = h.Put(k, old, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	opts := Options{Accepted: true, WholeObject: true, RequestID: testID(982)}
	probe := &casReaderProbe{reader: bytes.NewReader(next)}
	info, err := h.CASReader(k, 0, old, probe, uint64(len(next)), opts)
	if err != nil || probe.bytes != len(next) {
		t.Fatal("CAS reader did not consume the exact payload", probe.bytes, err)
	}
	if _, err = h.CASReader(k, 0, old, bytes.NewReader(next), uint64(len(next)), opts); !errors.Is(err, ErrPrecondition) {
		t.Fatal("CAS retry did not compare changed bytes", err)
	}
	if _, err = h.CASReader(k, 0, old, bytes.NewReader([]byte("other")), 5, opts); !errors.Is(err, ErrPrecondition) {
		t.Fatal("CAS retry with changed payload ignored precondition", err)
	}
	if info.Length != uint64(len(next)) {
		t.Fatal("CAS changed length", info)
	}
}
