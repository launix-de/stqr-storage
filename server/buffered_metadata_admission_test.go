// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A foreground accepted write can lose the metadata TryLock while an explicit
// checkpoint has released that lock for physical I/O. Releasing the actual
// metadata observer must admit the next overlay without releasing the I/O fence.
func TestAcceptedMutationMetadataContentionDoesNotWaitForCheckpoint(t *testing.T) {
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
	addTestVolume(t, s, "buffered-contention", "hdd", 32<<20)
	var gate *serverFlushGate
	v := replaceTestVolumeIO(t, s, "buffered-contention", func(dev volume.VolumeIO) volume.VolumeIO { gate = &serverFlushGate{VolumeIO: dev}; return gate })
	b, _ := createProtocolBucket(t, s, "buffered-contention")
	p := quotaPrincipal(t, s)
	ctx := context.Background()
	id := volume.ObjectID{17}
	if _, err := b.Put(ctx, p, id, []byte("initial"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, p, id, []byte("before"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
		t.Fatal(err)
	}
	// The IO wrapper replaces a store outside AddVolume. Refresh its real
	// accounting/admission hook after the bucket fixture's administrative setup.
	if err := s.installQuotaVolumeProtectionLocked(v); err != nil {
		t.Fatal("warm quota protection", err)
	}
	opt := volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}
	warm, err := acquireObjectAdmission(ctx, b, p, id, opt.RequestID, true, nil)
	if err != nil {
		t.Fatal("warm object admission", err)
	}
	warm.Close()
	if !v.AccountingReady() || !s.quotaVolumeHooked(v.Identity().VolumeID, v) {
		t.Fatalf("fixture did not warm real native quota admission: ready=%v hooked=%v", v.AccountingReady(), s.quotaVolumeHooked(v.Identity().VolumeID, v))
	}
	generation := connectionTestPut(t, v, volume.Key{Bucket: b.ID(), Object: volume.ObjectID{18}}, "cut")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	gate.mu.Lock()
	gate.entered = entered
	gate.release = release
	gate.mu.Unlock()
	checkpoint := make(chan error, 1)
	go func() { checkpoint <- v.CheckpointThrough(generation) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("checkpoint did not enter controlled I/O")
	}
	barrier := holdNativeMetadata(t, s, v)
	defer barrier.Close()
	payload := bytes.NewReader([]byte("after"))
	first := make(chan error, 1)
	go func() {
		_, err := b.mutateAttempt(ctx, p, id, 0x0102, 0, 5, payload, nil, opt)
		first <- err
	}()
	select {
	case err := <-first:
		var metadata *metadataAdmissionWait
		if !errors.As(err, &metadata) || metadata.volume != v {
			t.Fatalf("actual metadata pause was not observed: %T %v", err, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metadata contention did not return retry token")
	}
	if payload.Len() != 5 {
		t.Fatal("metadata rejection consumed PUT bytes", payload.Len())
	}
	barrier.Close()
	before := v.IOStats()
	done := make(chan error, 1)
	go func() {
		_, err := b.Put(ctx, p, id, []byte("after"), opt)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("accepted mutation waited for physical checkpoint after metadata pause released")
	}
	if after := v.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("accepted metadata retry added a physical fence", before, after)
	}
	select {
	case err := <-checkpoint:
		t.Fatalf("checkpoint escaped its explicit I/O gate: %v", err)
	default:
	}
	data, _, err := b.Get(ctx, p, id)
	if err != nil || string(data) != "after" {
		t.Fatalf("new accepted bytes not visible: %q %v", data, err)
	}
	unblock()
	select {
	case err := <-checkpoint:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("explicit checkpoint did not finish")
	}
	if err := v.CheckpointThrough(generation); err != nil {
		t.Fatal(err)
	}
}
