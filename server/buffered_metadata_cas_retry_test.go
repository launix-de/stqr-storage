// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The initial native admission observer pauses the real metadata mutex without
// holding any object/page stripe. The first CAS attempt must return a metadata
// retry token without consuming its source; retry cannot await the I/O fence.
func TestAcceptedCASMetadataRetryDoesNotConsumePayloadOrAwaitFence(t *testing.T) {
	s, v, probe, b, _ := authorityFenceFixture(t)
	gate := &probe.serverFlushGate
	p := quotaPrincipal(t, s)
	ctx := context.Background()
	id := volume.ObjectID{29}
	if _, err := b.Put(ctx, p, id, []byte("initial"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, p, id, []byte("before"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	// The IO wrapper replaces a store outside AddVolume. Refresh its real
	// accounting/admission hook after the bucket fixture's administrative setup.
	if err := s.installQuotaVolumeProtectionLocked(v); err != nil {
		t.Fatal("warm quota protection", err)
	}
	opt := volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())}
	warm, err := acquireObjectAdmission(ctx, b, p, id, opt.RequestID, true, nil)
	if err != nil {
		t.Fatal("warm object admission", err)
	}
	warm.Close()
	if !v.AccountingReady() || !s.quotaVolumeHooked(v.Identity().VolumeID, v) {
		t.Fatalf("fixture did not warm real native quota admission: ready=%v hooked=%v", v.AccountingReady(), s.quotaVolumeHooked(v.Identity().VolumeID, v))
	}
	cut := v.Header().Generation
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	gate.mu.Lock()
	gate.entered, gate.release = entered, release
	gate.mu.Unlock()
	checkpoint := make(chan error, 1)
	go func() { checkpoint <- v.CheckpointThrough(cut) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("explicit checkpoint did not reach controlled Sync")
	}
	barrier := holdNativeMetadata(t, s, v)
	defer barrier.Close()
	payload := bytes.NewReader([]byte("after"))
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateAttempt(ctx, p, id, 0x0108, 0, 5, payload, []byte("before"), opt)
		first <- err
	}()
	select {
	case err = <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("metadata contention did not return a CAS retry token")
	}
	var metadata *metadataAdmissionWait
	var persistence *acceptedCheckpoint
	if !errors.As(err, &metadata) || errors.As(err, &persistence) || metadata.volume != v {
		t.Fatalf("metadata collision misclassified as persistence: %T %v", err, err)
	}
	if payload.Len() != 5 {
		t.Fatal("failed first CAS attempt consumed source bytes", payload.Len())
	}
	barrier.Close()
	admitted := make(chan struct{})
	go func() { metadata.volume.WaitForMetadata(); close(admitted) }()
	select {
	case <-admitted:
	case <-time.After(2 * time.Second):
		t.Fatal("metadata wait included unrelated physical checkpoint")
	}
	before := v.IOStats()
	done := make(chan error, 1)
	go func() {
		_, err := b.mutateAttempt(ctx, p, id, 0x0108, 0, 5, payload, []byte("before"), opt)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("CAS retry failed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("accepted CAS retry awaited unrelated physical checkpoint")
	}
	if payload.Len() != 0 {
		t.Fatal("successful CAS did not consume replacement exactly once")
	}
	got, _, err := b.Get(ctx, p, id)
	if err != nil || string(got) != "after" {
		t.Fatalf("retried CAS not atomically visible: %q %v", got, err)
	}
	if after := v.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("metadata retry requested another physical fence", before, after)
	}
	select {
	case err := <-checkpoint:
		t.Fatalf("explicit checkpoint escaped controlled gate: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-checkpoint:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("explicit checkpoint did not finish after release")
	}
}
