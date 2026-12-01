// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestForegroundQuotaReserveContentionRetriesOutsideNodeAdmission(t *testing.T) {
	s, b, _, store := membershipFixture(t)
	actor := quotaPrincipal(t, s)
	// Native readers permit object selection but prevent the later exclusive
	// reserve refresh. This is the prepublication race, not cold accounting.
	h, err := store.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), exclusiveMutationKey{}, true), 400*time.Millisecond)
	defer cancel()
	payload := bytes.NewReader([]byte("new value"))
	opt := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	_, err = b.mutateAttempt(ctx, actor, volume.ObjectID{2}, 0x0102, 0, 9, payload, nil, opt)
	var wait *quotaProtectionWait
	if !errors.As(err, &wait) || wait.volume != store || payload.Len() != 9 {
		t.Fatal("quota collision did not preserve the unconsumed request", err, payload.Len())
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.Put(ctx, actor, volume.ObjectID{2}, []byte("new value"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatal("prepublication quota contention escaped the request retry boundary", err)
	case <-time.After(20 * time.Millisecond):
	}
	admin := make(chan struct{})
	go func() { s.opMu.Lock(); s.opMu.Unlock(); close(admin) }()
	select {
	case <-admin:
	case <-time.After(time.Second):
		t.Fatal("quota reserve wait retained node admission")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("quota reserve retry lost request cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("quota reserve contention ignored the request deadline")
	}
	// No publication occurred before cancellation. A fresh call can publish
	// after the reader exits and must return the complete original payload.
	info, err := h.RecordInfo(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{2}})
	if err != nil || info.Length != uint64(len("seed")) {
		t.Fatal("cancelled preflight changed object", info, err)
	}
	h.Close()
	if _, err = b.Put(context.Background(), actor, volume.ObjectID{2}, []byte("new value"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("retry after reserve contention", err)
	}
	data, _, err := b.Get(context.Background(), actor, volume.ObjectID{2})
	if err != nil || string(data) != "new value" {
		t.Fatal("retry result", string(data), err)
	}
}
