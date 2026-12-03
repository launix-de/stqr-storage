// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func TestForegroundQuotaReserveContentionRetriesOutsideNodeAdmission(t *testing.T) {
	s, b, _, store := membershipFixture(t)
	actor := quotaPrincipal(t, s)
	if err := s.installQuotaVolumeProtectionLocked(store); err != nil {
		t.Fatal(err)
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{2}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	opt := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	admission, err := acquireObjectAdmission(ctx, b, actor, key.Object, opt.RequestID, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	admission.Close()
	before := store.IOStats()
	hold := holdNativeMetadata(t, s, store)
	defer hold.Close()
	// Exercise the real reserve-refresh phase directly. Full mutations now hit
	// the earlier metadata TryOpen before reaching this same exclusive refresh.
	err = s.refreshQuotaProtectionForegroundLocked(store)
	var quotaWait *quotaProtectionWait
	if !errors.As(err, &quotaWait) || quotaWait.volume != store {
		t.Fatalf("native reserve contention lost its wait token: %T %v", err, err)
	}
	payload := bytes.NewReader([]byte("new value"))
	_, err = b.mutateAttempt(ctx, actor, key.Object, 0x0102, 0, 9, payload, nil, opt)
	var metadata *metadataAdmissionWait
	if !errors.As(err, &metadata) || metadata.volume != store || payload.Len() != 9 {
		t.Fatal("early metadata admission did not preserve request", err, payload.Len())
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.Put(ctx, actor, key.Object, []byte("new value"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
		done <- err
	}()
	waitForBlockedMetadataRequest(t, done)
	// The actual shared object and inventory masks, rather than obsolete opMu,
	// must be free while a foreground request waits for the physical metadata.
	assertObjectStripeFree(t, key, true)
	admin := make(chan struct{})
	go func() { guard := stripelock.Lock(s.inventoryStripe()); guard.Close(); close(admin) }()
	select {
	case <-admin:
	case <-time.After(time.Second):
		t.Fatal("quota reserve wait retained inventory admission")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("metadata retry lost request cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metadata contention ignored request deadline")
	}
	pin, err := store.PinRead(key, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	info := pin.Info()
	pin.Close()
	if info.Length != uint64(len("seed")) || payload.Len() != 9 {
		t.Fatal("cancelled preflight changed object/source", info, payload.Len())
	}
	hold.Close()
	if after := store.IOStats(); after.SyncOps != before.SyncOps {
		t.Fatal("metadata contention requested durability", before, after)
	}
	if _, err = b.Put(context.Background(), actor, key.Object, []byte("new value"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("retry after reserve contention", err)
	}
	data, _, err := b.Get(context.Background(), actor, key.Object)
	if err != nil || string(data) != "new value" {
		t.Fatal("retry result", string(data), err)
	}
}
