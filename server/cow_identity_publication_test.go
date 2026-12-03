// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"testing"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCOWPublicationFencesBothComponentsAndSplitRepresentatives(t *testing.T) {
	a, b, c, d, unrelated := identityTestID(601), identityTestID(602), identityTestID(603), identityTestID(604), identityTestID(605)
	makeDescription := func(id volume.ID, peers ...volume.ID) BucketDescription {
		desc := BucketDescription{ID: id.String()}
		for _, peer := range peers {
			desc.ClonePeers = append(desc.ClonePeers, BucketClonePeer{Bucket: peer.String()})
		}
		return desc
	}
	separate := []BucketDescription{makeDescription(a, b), makeDescription(b, a), makeDescription(c, d), makeDescription(d, c), makeDescription(unrelated)}
	// This first half of a standalone reciprocal edit must already exclude
	// readers holding c, even though b and d are the edited edge's endpoints.
	joined := []BucketDescription{makeDescription(a, b), makeDescription(b, a, d), makeDescription(c, d), makeDescription(d, c), makeDescription(unrelated)}
	for _, cuts := range [][2][]BucketDescription{{separate, joined}, {joined, separate}} {
		var mask stripelock.Set
		if err := addCOWPublicationIdentities(&mask, cuts[0], cuts[1]); err != nil {
			t.Fatal(err)
		}
		guard := stripelock.Acquire(mask)
		for _, id := range []volume.ID{a, b, c, d} {
			if !guard.Covers(stripelock.Identity(id[:]), true) {
				guard.Close()
				t.Fatal("missing old/new component representative or endpoint", id)
			}
		}
		if guard.Covers(stripelock.Identity(unrelated[:]), false) {
			guard.Close()
			t.Fatal("unrelated component serialized")
		}
		guard.Close()
	}
}

func TestCOWPublicationMetadataOnlyEditHasNoComponentMask(t *testing.T) {
	a, b := identityTestID(701), identityTestID(702)
	before := []BucketDescription{{ID: a.String(), ClonePeers: []BucketClonePeer{{Bucket: b.String()}}}, {ID: b.String()}}
	after := append([]BucketDescription(nil), before...)
	after[0].Name = "renamed"
	var mask stripelock.Set
	if err := addCOWPublicationIdentities(&mask, before, after); err != nil {
		t.Fatal(err)
	}
	guard := stripelock.Acquire(mask)
	defer guard.Close()
	for _, id := range []volume.ID{a, b} {
		if guard.Covers(stripelock.Identity(id[:]), false) {
			t.Fatal("ordinary metadata edit acquired clone-family identity", id)
		}
	}
}
