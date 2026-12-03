// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

// A contended usage scalar waits bucket-locally after releasing the complete
// admission mask. The same wait must leave unrelated storage work live and
// honor cancellation without consuming input or publishing an object.
func TestStorageLivenessBusyUsageDoesNotHoldNodeAdmission(t *testing.T) {
	s, a, b, va, _ := parallelAdmissionFixture(t, false, "logical", 128)
	actor := quotaPrincipal(t, s)
	key := volume.Key{Bucket: a.ID(), Object: volume.ObjectID{2}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	payload := bytes.NewReader([]byte("blocked"))
	before := va.IOStats()
	a.usage.mu.Lock()
	locked := true
	defer func() {
		if locked {
			a.usage.mu.Unlock()
		}
	}()
	first := make(chan error, 1)
	go func() {
		_, err := a.PutReader(ctx, actor, key.Object, payload, 7, parallelOpts())
		first <- err
	}()
	// Observe the actual off-admission wait, rather than a scheduling delay or
	// the obsolete contract that a transient mutex miss must immediately fail.
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if strings.Contains(string(stack[:n]), "(*usageAdmissionWait).wait(") {
			break
		}
		select {
		case err := <-first:
			t.Fatal("contention escaped before its local wait", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("usage request never reached its cancellable wait")
		}
		runtime.Gosched()
	}
	assertObjectStripeFree(t, key, true)
	admission := make(chan error, 1)
	go func() {
		s.opMu.Lock()
		s.opMu.Unlock()
		admission <- nil
	}()
	awaitParallel(t, admission) // Brief unrelated control work may finish first.
	independent := make(chan error, 1)
	go func() {
		_, err := b.Put(context.Background(), actor, volume.ObjectID{130}, []byte("ok"), parallelOpts())
		independent <- err
	}()
	awaitParallel(t, independent) // While a.usage.mu is still held.
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("usage wait lost cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for the held usage scalar")
	}
	if payload.Len() != 7 {
		t.Fatal("cancelled admission consumed caller input")
	}
	a.usage.mu.Unlock()
	locked = false
	if _, _, err := a.Get(context.Background(), actor, key.Object); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("cancelled usage admission published an object", err)
	}
	if va.IOStats().SyncOps != before.SyncOps {
		t.Fatal("usage wait requested durability")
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
