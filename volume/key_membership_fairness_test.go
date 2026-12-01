// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestKeyMembershipInitialAdmissionNeverQueuesWriter(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	defer v.Close()
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	done := make(chan error, 1)
	go func() { done <- v.WarmKeyMembership(context.Background()) }()
	var finished bool
	select {
	case err = <-done:
		finished = true
	case <-time.After(time.Second):
	}
	h.Close()
	if !finished {
		err = <-done
		t.Fatal("optional membership queued a writer behind a native reader", err)
	}
	if !errors.Is(err, ErrBusy) || !v.MayContainObject(testKey(99)) {
		t.Fatal("busy build must retain UNKNOWN hints", err)
	}
}

func TestKeyMembershipAbandonsBetweenBatchesForNativeWriter(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	defer v.Close()
	for i := uint64(1); i <= keyMembershipBatch+30; i++ {
		if _, err := testPut(v, testKey(i), []byte("x"), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	writerHeld := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		first := true
		done <- v.warmKeyMembership(context.Background(), func() {
			if first {
				first = false
				v.mu.Lock()
				close(writerHeld)
			}
		})
	}()
	<-writerHeld
	// The next optional batch must not wait on this native writer. A busy
	// census is discarded rather than restarted periodically from its first key.
	var err error
	var finished bool
	select {
	case err = <-done:
		finished = true
	case <-time.After(time.Second):
	}
	v.mu.Unlock()
	if !finished {
		err = <-done
		t.Fatal("membership reclaimed/waited on admission after a native writer arrived", err)
	}
	if !errors.Is(err, ErrBusy) || v.keyMembership.Load() != nil || !v.MayContainObject(testKey(999999)) {
		t.Fatal("partial busy census published an absence proof", err)
	}
}
