// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
)

func TestBufferedHandleBusyCertifiesPrepublication(t *testing.T) {
	v, _ := newCheckpointGate(t)
	h, acquired, err := v.TryOpenBuffered()
	if err != nil || !acquired {
		t.Fatal(acquired, err)
	}
	defer h.Close()
	before := v.IOStats()
	// The handle must not silently become blocking after successful admission.
	v.mu.Lock()
	called := false
	_, err = withHandleGuardMode(h, true, true, nil, func(*Volume) (struct{}, error) {
		called = true
		return struct{}{}, nil
	})
	v.mu.Unlock()
	var busy *AdmissionBusyError
	if called || !errors.As(err, &busy) || busy.Volume() != v || !errors.Is(err, ErrBusy) {
		t.Fatal("missing definite prepublication certificate", called, err)
	}
	// A mutator's own Busy has no such certificate; neither does a failed fence.
	_, err = withHandleGuardMode(h, true, true, nil, func(*Volume) (struct{}, error) {
		return struct{}{}, ErrBusy
	})
	if !errors.Is(err, ErrBusy) || errors.As(err, &busy) {
		t.Fatal("mutator error falsely certified", err)
	}
	err = publicationFailure(&AdmissionBusyError{volume: v})
	var published *PublicationError
	if !errors.As(err, &published) || !published.MayHavePublished() {
		t.Fatal("lost publication boundary", err)
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("admission wait requested durability")
	}
}
