// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func TestMembershipProofRequiresLiveExactAdmissionAndRejectsUnguardedAbsence(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "second", "hdd", 8<<20)
	addTestVolume(t, s, "proof-binding", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "proof-binding")
	unpinTestBucket(t, s, b)
	if err := s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	for _, v := range b.volumesFor(b.storageDescription()) {
		if err := v.WarmKeyMembership(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0x51}}
	request := volume.ID(client.NewRequestID())
	a, err := acquireObjectAdmission(context.Background(), b, quotaPrincipal(t, s), key.Object, request, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	proof := b.membershipProof(b.storageDescription(), key, request)
	proof.bind(a)
	if !proof.protected(b, key, request) {
		t.Fatal("complete live admission not recognized")
	}
	other := key
	other.Object[0] = 0x52
	if stripelock.Object(key.Bucket, key.Object) != stripelock.Object(other.Bucket, other.Object) {
		t.Fatal("fixture did not collide pool indices")
	}
	if proof.protected(b, other, request) {
		t.Fatal("pool collision reused another object's negative proof")
	}
	if proof.protected(b, key, volume.ID(client.NewRequestID())) {
		t.Fatal("proof reused another request's receipt absence")
	}
	a.Close()
	if proof.protected(b, key, request) {
		t.Fatal("closed admission still certified absence")
	}
	if _, _, _, err := b.selectVolumeProofTry(b.storageDescription(), key, request, false, proof); objectStatus(err) != 503 {
		t.Fatal("released guard returned an authoritative result", err)
	}

	// Capture a genuine negative before a write, but deliberately never bind it
	// to admission. A later selection must query native data, not reuse that hint.
	stale := b.membershipProof(b.storageDescription(), key, volume.ID{})
	if len(stale.absent) == 0 {
		t.Fatal("fixture has no negative control")
	}
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), key.Object, []byte("now present"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
		t.Fatal(err)
	}
	_, info, found, err := b.selectVolumeProofTry(b.storageDescription(), key, volume.ID{}, false, stale)
	if err != nil || !found || info.Length != uint64(len("now present")) {
		t.Fatal("unguarded cached negative hid a real object", found, info, err)
	}
}
