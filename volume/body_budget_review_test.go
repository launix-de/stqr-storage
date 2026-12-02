// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func budgetedSealedBody(t *testing.T) (*PayloadReservation, *memorybudget.Pool) {
	t.Helper()
	v, _ := memoryVolume(t, 16<<20)
	t.Cleanup(func() { v.Close() })
	pool := memorybudget.New(32 << 20)
	if err := v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	opts := Options{Accepted: true, Compression: Codec(Gzip)}
	r, err := v.BeginBody(testKey(715), BlockSize/2, 32, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Abort() })
	if _, err = r.WriteAt(bytes.Repeat([]byte("b"), BlockSize/2), 0); err != nil {
		t.Fatal(err)
	}
	if err = r.SetPrefix([]byte("head"), opts); err != nil {
		t.Fatal(err)
	}
	return r, pool
}

func TestSealedBodyReadReservesDecodeWorkspace(t *testing.T) {
	r, pool := budgetedSealedBody(t)
	used, limit := pool.Usage()
	pressure, ok := pool.TryReserve(nil, limit-used)
	if !ok {
		t.Fatal("could not exhaust test budget")
	}
	defer pressure.Release()
	var got [32]byte
	if _, err := r.ReadBodyAt(got[:], 0); !errors.Is(err, ErrWritebackPressure) {
		t.Fatal("sealed body decoded outside exhausted node budget", err)
	}
	pressure.Release()
	if _, err := r.ReadBodyAt(got[:], 0); err != nil || !bytes.Equal(got[:], bytes.Repeat([]byte("b"), len(got))) {
		t.Fatal("read after budget release", err)
	}
}

func TestBodyPrefixRebindReservesHashWorkspace(t *testing.T) {
	r, pool := budgetedSealedBody(t)
	used, limit := pool.Usage()
	pressure, ok := pool.TryReserve(nil, limit-used)
	if !ok {
		t.Fatal("could not exhaust test budget")
	}
	defer pressure.Release()
	opts := Options{Accepted: true, Compression: Codec(Gzip)}
	if err := r.SetPrefix([]byte("next"), opts); !errors.Is(err, ErrWritebackPressure) {
		t.Fatal("prefix hashing decoded outside exhausted node budget", err)
	}
	if _, err := r.Publish(nil); !errors.Is(err, ErrWritebackPressure) {
		t.Fatal("failed prefix binding was publishable", err)
	}
}

func TestBodyCompositionAccountsExpandedLegacySpans(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	t.Cleanup(func() { v.Close() })
	key := testKey(716)
	payload := bytes.Repeat([]byte("p"), 4*BlockSize)
	v.mu.Lock()
	_, err := v.mutateWithRetryLocked(opPut, key, 0, uint64(len(payload)), bytes.NewReader(payload), nil, Options{Compression: Codec(Gzip)})
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	pool := memorybudget.New(32 << 20)
	if err = v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	prior, err := v.PinRead(key, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer prior.Close()
	if len(prior.object.Spans) != 1 || prior.object.Spans[0].Direct {
		t.Fatal("legacy fixture did not contain a packed chunk table")
	}
	opts := Options{Accepted: true, Compression: Codec(Gzip)}
	r, err := v.BeginBody(key, 4, 32, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if _, err = r.WriteAt([]byte("tail"), 0); err != nil {
		t.Fatal(err)
	}
	if err = r.SetComposition([]byte("head"), prior, []BodyRange{{Length: uint64(len(payload))}, {Body: true, Length: 4}}, opts); err != nil {
		t.Fatal(err)
	}
	if len(r.spans) != 6 || r.compositionCredit.Bytes() < uint64(len(r.spans))*160+512 {
		t.Fatal("expanded legacy chunk descriptors escape retained budget", len(r.spans), r.compositionCredit.Bytes())
	}
}
