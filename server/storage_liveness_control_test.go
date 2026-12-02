// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
	"time"
)

// This regression uses only APIs present on master so it can also serve as a
// negative control when transplanted unchanged onto the base revision.
func TestStorageLivenessBusyUsageDoesNotHoldNodeAdmission(t *testing.T) {
	s, a, b, _, _ := parallelAdmissionFixture(t, false, "logical", 128)
	a.usage.mu.Lock()
	first := make(chan error, 1)
	go func() {
		_, err := a.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{2}, []byte("blocked"), parallelOpts())
		first <- err
	}()
	select {
	case err := <-first:
		if statusOf(err) != 503 {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		a.usage.mu.Unlock()
		t.Fatal("busy bucket usage held global admission")
	}
	a.usage.mu.Unlock()
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{130}, []byte("ok"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
}

func TestStorageLivenessBlockedVolumeMutationCancelsOutsideAdmission(t *testing.T) {
	s, a, b, va, _ := parallelAdmissionFixture(t, false, "logical", 128)
	// An idle handle no longer owns metadata admission. Pause an actual
	// publication at its native admission hook to exercise cancellable waits.
	barrier := holdNativeMetadata(t, s, va)
	defer barrier.Close()
	var err error
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := a.Put(ctx, quotaPrincipal(t, s), volume.ObjectID{2}, []byte("waiting"), parallelOpts())
		first <- err
	}()
	independent := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{130}, []byte("ok"), parallelOpts())
		independent <- err
	}()
	awaitParallel(t, independent)
	select {
	case err = <-first:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("volume wait lost cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("volume wait ignored request deadline")
	}
}
