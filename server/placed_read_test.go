// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacedReadUsesOneNativeLookup(t *testing.T) {
	s := storageTestServer(t)
	v := addReplicaDataVolume(t, s, "direct-read", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "placed-read")
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0x41}}
	patch, ok := s.objectPatch(b.ID(), key.Object)
	if !ok || patch.Entries[0].Locations[0].Volume != client.ID(v.Identity().VolumeID) {
		t.Fatal("fixture requires a solver-assigned volume")
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(key, []byte("fixture"), volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	v.SetCacheLimits(-1, 1)
	p := quotaPrincipal(t, s)
	reads := func() uint64 { i := v.IOStats(); return i.ReadBytes + i.ViewReadBytes }
	native, err := v.PinRead(key, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	native.Close()
	before := reads()
	native, err = v.PinRead(key, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	native.Close()
	want := reads() - before
	if want == 0 {
		t.Fatal("expected uncached native lookup")
	}
	t.Logf("native index lookup: %d bytes", want)
	before = reads()
	pin, _, _, err := b.pinLocalRead(context.Background(), p, key.Object, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	got := reads() - before
	if got != want {
		t.Fatalf("placed GET read %d backend bytes, one native lookup read %d", got, want)
	}
	before = reads()
	info, err := b.Stat(context.Background(), p, key.Object)
	if err != nil || info.Length != 7 {
		t.Fatal(info, err)
	}
	if got := reads() - before; got != want {
		t.Fatalf("STAT read %d backend bytes, one native lookup read %d", got, want)
	}
	for name, operation := range map[string]volume.PayloadOperation{"PUT": volume.PayloadPut, "PUT_RANGE": volume.PayloadPutRange, "APPEND": volume.PayloadAppend, "CAS": volume.PayloadCAS} {
		t.Run(name, func(t *testing.T) {
			opts := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID()), DeferPayloadPreconditions: true}
			var expected []byte
			if operation == volume.PayloadCAS {
				expected = []byte("fix")
			}
			before := reads()
			native, err := v.BeginPayload(key, operation, 0, 3, b.payloadQuotaOptions(v, key, opts), expected, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := reads() - before
			native.Abort()
			t.Logf("native reservation: %d backend bytes", want)
			before = reads()
			reservation, _, err := b.beginMutationPayload(context.Background(), b.storageDescription(), key, operation, 0, 3, opts, expected)
			if err != nil {
				t.Fatal(err)
			}
			defer reservation.Abort()
			if got := reads() - before; got != want {
				t.Fatalf("reservation read %d backend bytes, native begin read %d", got, want)
			}
		})
	}
	var out [3]byte
	if _, err = pin.ReadAt(out[:], 0); err != nil || string(out[:]) != "ixt" {
		t.Fatal(string(out[:]), err)
	}
}

func TestPlacedSubscriptionTraffic(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	id := client.ObjectID{17}
	put := func(value string) {
		if _, err := writer.Put(ctx, id, []byte(value), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
			t.Fatal(err)
		}
	}
	put("abcdef")
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID(id)}
	v, err := s.objectOwnerVolume(key.Bucket, key.Object)
	if err != nil || v == nil {
		t.Fatal("missing placed volume", err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	v.SetCacheLimits(-1, 1)
	reads := func() uint64 { i := v.IOStats(); return i.ReadBytes + i.ViewReadBytes }
	nativeCost := func(offset, length uint64) uint64 {
		start := reads()
		pin, err := v.PinRead(key, 0, 6, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer pin.Close()
		if _, err = pin.ReadAt(make([]byte, length), int64(offset)); err != nil {
			t.Fatal(err)
		}
		return reads() - start
	}
	subCost, invCost := nativeCost(1, 3), nativeCost(0, 6)
	t.Logf("native snapshots: ranged %d, whole %d backend bytes", subCost, invCost)
	start := reads()
	before := b.ioSnapshot().LogicalReadBytes
	sub, err := reader.Subscribe(ctx, id, client.SubscribeOptions{Ranged: true, Offset: 1, Length: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close(ctx)
	if got := reads() - start; got != subCost {
		t.Fatalf("SUBSCRIBE read %d backend bytes, native snapshot read %d", got, subCost)
	}
	start = reads()
	inv, err := reader.Invalidate(ctx, id, client.InvalidateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer inv.Close(ctx)
	if got := reads() - start; got != invCost {
		t.Fatalf("INVALIDATE read %d backend bytes, native snapshot read %d", got, invCost)
	}
	if got := b.ioSnapshot().LogicalReadBytes - before; got != 9 {
		t.Fatalf("initial snapshots charged %d, want 9", got)
	}
	put("wxyz")
	waitSubscription(t, ctx, sub, "xyz")
	if got := b.ioSnapshot().LogicalReadBytes - before; got != 12 {
		t.Fatalf("snapshots and replacement charged %d, want 12 (no invalidation payload)", got)
	}
}
