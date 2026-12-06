// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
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
