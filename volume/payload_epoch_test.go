// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestPayloadReservationWaitsForPriorDescriptorBeforeReusingBytes(t *testing.T) {
	v, _ := mappedTestVolume(t, 32<<20)
	key, next := testKey(2380), testKey(2381)
	oldData := bytes.Repeat([]byte("old reference row\n"), 1200)
	// Grow to retire the old extent. Equal-sized PUT now keeps its home.
	newData := bytes.Repeat([]byte("new reference row\n"), 1300)
	if _, err := testPut(v, key, oldData, Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	v.mu.RLock()
	old, err := v.loadObject(key)
	v.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(old.Spans) != 1 {
		t.Fatalf("expected one reference-table extent, got %d", len(old.Spans))
	}
	prior, err := v.acquirePublishedRead()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPut(v, key, newData, Options{Accepted: true}); err != nil {
		prior.release()
		t.Fatal(err)
	}
	r, err := v.BeginPayload(next, PayloadPut, 0, uint64(len(oldData)), Options{Accepted: true}, nil, nil)
	if err != nil {
		prior.release()
		t.Fatal(err)
	}
	defer r.Abort()
	if r.region.off != old.Spans[0].Location {
		prior.release()
		t.Fatalf("expected reuse of retired extent %d, got %d", old.Spans[0].Location, r.region.off)
	}
	done := make(chan error, 1)
	go func() { _, err := r.WriteAt(bytes.Repeat([]byte("x"), len(oldData)), 0); done <- err }()
	select {
	case err := <-done:
		prior.release()
		t.Fatalf("reservation overwrote bytes while old descriptor was resolving: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	// This is the descriptor resolver's transition from its old publication
	// reference to an exact payload pin.
	token := v.readPins.add([]allocation{{old.Spans[0].Location, old.Spans[0].Stored, false}})
	prior.release()
	defer v.readPins.release(token)
	select {
	case err := <-done:
		if !errors.Is(err, ErrBusy) {
			t.Fatalf("expected retry after the old payload was pinned, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reservation did not resume after descriptor resolution")
	}
	physical := make([]byte, len(oldData))
	if err := readFullAt(v.dev, physical, old.Spans[0].Location); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(physical, oldData) {
		t.Fatal("reserved write changed a payload still owned by an older reader")
	}
}
