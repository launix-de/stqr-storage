// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
	"time"
)

func TestGenerationPublishedCutWithoutMetadataAdmission(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	ordinary := mustOpenHandle(t, v, false)
	nonblocking, acquired, err := v.TryOpen(false)
	if err != nil || !acquired {
		t.Fatal(acquired, err)
	}
	defer nonblocking.Close()
	initial := v.Header().Generation
	syncs := v.IOStats().SyncOps
	if _, err := testPut(v, testKey(1), []byte("published"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	want := v.Header().Generation
	if want <= initial {
		t.Fatal("mutation did not advance published generation", initial, want)
	}
	before := v.IOStats()
	// Generation is a receipt for already published changes. Contention in a
	// subsequent metadata operation must not turn it into a retryable failure.
	v.mu.Lock()
	for _, h := range []*Handle{ordinary, nonblocking} {
		done := make(chan error, 1)
		go func() {
			got, e := h.Generation()
			if e == nil && got != want {
				e = errors.New("generation missed published mutation")
			}
			done <- e
		}()
		select {
		case e := <-done:
			if e != nil {
				v.mu.Unlock()
				t.Fatal(e)
			}
		case <-time.After(time.Second):
			v.mu.Unlock()
			<-done
			t.Fatal("generation waited for unrelated metadata mutex")
		}
	}
	v.mu.Unlock()
	if after := v.IOStats(); after != before || after.SyncOps != syncs {
		t.Fatal("generation performed I/O or confirmed accepted data", before, after)
	}
}

func TestGenerationClosedCapabilityAndVolume(t *testing.T) {
	var zero Handle
	for _, h := range []*Handle{nil, &zero} {
		if _, err := h.Generation(); !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}
	v, _ := memoryVolume(t, 4<<20)
	h := mustOpenHandle(t, v, false)
	h.Close()
	if _, err := h.Generation(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	live := mustOpenHandle(t, v, false)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := live.Generation(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestGenerationTracksPublicationWithoutConfirmingCheckpoint(t *testing.T) {
	v, dev := newCheckpointGate(t)
	h := mustOpenHandle(t, v, false)
	if _, err := testPut(v, testKey(1), []byte("first"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	cut, err := h.Generation()
	if err != nil {
		t.Fatal(err)
	}
	entered, release := dev.arm(nil)
	defer release()
	done := make(chan error, 1)
	go func() { done <- v.CheckpointThrough(cut) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("checkpoint did not start")
	}
	if _, err := testPut(v, testKey(1), []byte("later"), Options{Accepted: true}); err != nil {
		release()
		<-done
		t.Fatal(err)
	}
	later, err := h.Generation()
	if err != nil || later <= cut {
		release()
		<-done
		t.Fatal("receipt missed publication during older checkpoint", later, cut, err)
	}
	if v.IsDurableThrough(later) {
		release()
		<-done
		t.Fatal("receipt confirmed unflushed data")
	}
	release()
	awaitCheckpointTest(t, done)
	after, err := h.Generation()
	if err != nil || after != later {
		t.Fatal("completed older checkpoint changed visible cut", after, later, err)
	}
	if !v.IsDurableThrough(cut) || v.IsDurableThrough(later) {
		t.Fatal("receipt changed captured durability boundary")
	}
}

func TestGenerationRejectsFailedCheckpoint(t *testing.T) {
	v, dev := newCheckpointGate(t)
	h := mustOpenHandle(t, v, false)
	if _, err := testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	cut, err := h.Generation()
	if err != nil {
		t.Fatal(err)
	}
	_, release := dev.arm(errors.New("injected generation checkpoint failure"))
	release()
	if err := v.CheckpointThrough(cut); !errors.Is(err, ErrRecovery) {
		t.Fatal(err)
	}
	if _, err := h.Generation(); !errors.Is(err, ErrRecovery) {
		t.Fatal("receipt ignored recovery fence", err)
	}
}

func TestPublishedReceiptReadsDoNotWaitForVolumeWriter(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	key, id := testKey(42), testID(44)
	want, err := testAppend(v, key, []byte("payload"), Options{RequestID: id, Accepted: true})
	if err != nil {
		t.Fatal(err)
	}
	h := mustOpenHandle(t, v, false)
	v.mu.Lock()
	defer v.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		got, ok, e := h.OperationStatus(id)
		if e == nil && (!ok || got != want) {
			e = errors.New("missing published receipt")
		}
		if e == nil {
			_, _, e = h.ReplicaStatus(id)
		}
		done <- e
	}()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metadata read blocked behind unrelated volume writer")
	}
}
