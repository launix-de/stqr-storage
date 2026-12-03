// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type visibilityRetryGate struct {
	*parallelPayloadGate
	retry, resume chan struct{}
}

func (r *visibilityRetryGate) Seek(off int64, whence int) (int64, error) {
	if off == 0 && whence == io.SeekStart {
		select {
		case <-r.retry:
		default:
			close(r.retry)
			<-r.resume
		}
	}
	return r.parallelPayloadGate.Seek(off, whence)
}

func TestVisibilityRetryCanReorderOverlappingMutations(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	id := volume.ObjectID{2}
	firstOpts := parallelOpts()
	admission, err := acquireObjectAdmission(context.Background(), b, p, id, firstOpts.RequestID, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	var blocked stripelock.Set
	for i := 0; i < stripelock.Count; i++ {
		if !admission.guard.Covers(stripelock.Index(i), false) {
			blocked.Add(stripelock.Index(i), true)
		}
	}
	admission.Close()
	gate := &visibilityRetryGate{parallelPayloadGate: &parallelPayloadGate{Reader: bytes.NewReader([]byte("first")), entered: make(chan struct{}), release: make(chan struct{})}, retry: make(chan struct{}), resume: make(chan struct{})}
	// Always release both gates before fixture cleanup, including failed waits.
	defer func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
		select {
		case <-gate.resume:
		default:
			close(gate.resume)
		}
	}()
	first := make(chan error, 1)
	go func() {
		_, e := b.mutateUnmetered(context.Background(), p, id, 0x0102, 0, 5, gate, nil, firstOpts)
		first <- e
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first reader")
	}
	blocker := stripelock.Acquire(stripelock.Set{})
	deadline := time.Now().Add(time.Second)
	for !blocker.TryExtend(blocked) {
		if time.Now().After(deadline) {
			close(gate.release)
			close(gate.resume)
			t.Fatal("cannot isolate native stripes")
		}
		time.Sleep(time.Millisecond)
	}
	defer blocker.Close()
	// Distinct request identities deliberately share the admitted request stripe.
	secondOpts := firstOpts
	secondOpts.RequestID[0] ^= 0x80
	second := make(chan error, 1)
	result := make(chan volume.Result, 1)
	go func() {
		r, e := b.Append(context.Background(), p, id, []byte("second"), secondOpts)
		result <- r
		second <- e
	}()
	close(gate.release)
	select {
	case <-gate.retry:
	case <-time.After(3 * time.Second):
		blocker.Close()
		close(gate.resume)
		t.Fatal("PUT did not discover a native stripe conflict")
	}
	blocker.Close()
	awaitParallel(t, second)
	appended := <-result
	close(gate.resume)
	awaitParallel(t, first)
	got, info, err := b.Get(context.Background(), p, id)
	t.Logf("append offset=%d length=%d final=%q info=%+v err=%v", appended.Offset, appended.Info.Length, got, info, err)
	if err != nil || appended.Offset != 0 || appended.Info.Length != 6 || string(got) != "first" {
		t.Fatal("did not reproduce reordered publication", appended, string(got), err)
	}
}

// Completed operations are ordered by their responses, independently of any
// allowed ordering between operations whose lifetimes overlap.
func TestVisibilityCompletedPutThenAppend(t *testing.T) {
	s, b, _, _, _ := parallelAdmissionFixture(t, true, "logical", 16<<30)
	p := quotaPrincipal(t, s)
	id := volume.ObjectID{2}
	if _, err := b.Put(context.Background(), p, id, []byte("first"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	result, err := b.Append(context.Background(), p, id, []byte("second"), parallelOpts())
	if err != nil || result.Offset != 5 || result.Info.Length != 11 {
		t.Fatal(result, err)
	}
	got, info, err := b.Get(context.Background(), p, id)
	if err != nil || info.Length != 11 || string(got) != "firstsecond" {
		t.Fatal(string(got), info, err)
	}
}
