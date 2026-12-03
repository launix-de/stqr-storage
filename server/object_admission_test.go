// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func assertObjectStripeFree(t *testing.T, key volume.Key, write bool) {
	t.Helper()
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), write)
	probe := &stripelock.Guard{}
	if !probe.TryExtend(mask) {
		t.Fatal("object stripe retained after local phase")
	}
	probe.Close()
}
func admissionMaskFixture() (*Server, *Bucket) {
	s := &Server{}
	s.cfg.Node.ID = volume.ID{15: 70}.String()
	id := volume.ID{15: 50}
	return s, &Bucket{server: s, description: BucketDescription{ID: id.String(), Revision: 1}}
}
func TestObjectAdmissionOneMaskCollisionsAndCancellation(t *testing.T) {
	s, b := admissionMaskFixture()
	actor := volume.ID{15: 60}
	request := actor
	object := volume.ObjectID{}
	object[31] = 50 ^ 60
	p := principal{cowInternal: true}
	p.User.ID = actor.String()
	a, e := acquireObjectAdmission(context.Background(), b, p, object, request, true, nil)
	if e != nil {
		t.Fatal(e)
	}
	for _, index := range []stripelock.Index{stripelock.Identity(actor[:]), stripelock.Object(b.ID(), object), stripelock.Identity(request[:])} {
		if !a.guard.Covers(index, true) {
			t.Fatal("exclusive collision lost", index)
		}
	}
	if !a.guard.Covers(s.inventoryStripe(), false) {
		t.Fatal("inventory unprotected")
	}
	a.Close()
	a.Close()
	if s.ioPriority.users.Load() != 0 {
		t.Fatal("phase counter leaked")
	}
	var retry objectAdmissionRetry
	late := &volume.StripeRequirementsError{Writes: []stripelock.Index{1}}
	if retry.include(&volume.PublicationError{Cause: late}) || retry.include(errors.Join(volume.ErrRecovery, late)) {
		t.Fatal("uncertain publication was replayable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e = acquireObjectAdmission(ctx, b, p, object, request, true, nil); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if _, e = acquireObjectAdmission(context.Background(), b, p, object, request, true, nil); statusOf(e) != 503 {
		t.Fatal("closed server admitted local storage", e)
	}
}
func TestObjectAdmissionNativeLateMaskFullUnwind(t *testing.T) {
	s, b := admissionMaskFixture()
	_ = s
	v, e := volume.NewRAM(8 << 20)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 19}}
	initial := bytes.Repeat([]byte{1}, 16<<10)
	h, e := v.Open(true)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = h.Put(key, initial, volume.Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	h.Close()
	absent := make(map[volume.ID]struct{}, stripelock.Count)
	for i := 0; i < stripelock.Count; i++ {
		var id volume.ID
		binary.BigEndian.PutUint16(id[14:], uint16(i))
		absent[id] = struct{}{}
	}
	ctx := context.WithValue(context.Background(), referencePruneKey{}, &referencePruneGuard{absent: absent})
	var required objectAdmissionRetry
	request := volume.ID{15: 99}
	replacement := bytes.Repeat([]byte{2}, 8<<10)
	before := v.IOStats()
	retries := 0
	for {
		a, e := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, key.Object, request, true, &required)
		if e != nil {
			t.Fatal(e)
		}
		h, e := v.OpenGuarded(true, a.guard)
		if e != nil {
			a.Close()
			t.Fatal(e)
		}
		_, e = h.PutRange(key, 1, replacement, volume.Options{Accepted: true, RequestID: request})
		h.Close()
		a.Close()
		if !required.include(e) {
			if e != nil {
				t.Fatal(e)
			}
			break
		}
		retries++
		if retries > stripelock.Count {
			t.Fatal("mask retry made no progress")
		}
	}
	if retries == 0 {
		t.Fatal("negative control did not discover a real native write stripe")
	}
	h, e = v.Open(false)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	got, _, e := h.GetRange(key, 0, uint64(len(initial)))
	if e != nil {
		t.Fatal(e)
	}
	copy(initial[1:], replacement)
	if !bytes.Equal(got, initial) {
		t.Fatal("retry exposed or lost bytes")
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("mask retry requested persistence")
	}
	if s.ioPriority.users.Load() != 0 {
		t.Fatal("retry phase counter leaked")
	}
}
