// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The retired PIN/CLAIM operation must not create another bucket object.
func TestRetiredReferenceOperationCannotWriteBucketObject(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "reference-metadata-boundary", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "reference-metadata-boundary")
	p := quotaPrincipal(t, s)
	ws := connectionTestSession(s)
	ws.authorization = &connectionAuthorization{bucket: b, bucketID: b.ID(), accountID: p.User.ID, permissions: BucketAllPermissions}
	ws.durabilityCap.Store(true)
	accepted := true
	request := referenceRequest(b, client.ObjectID{17}, client.NewRequestID(), &accepted)
	if _, status := s.dispatchAs(request, ws, p); status != 404 {
		t.Fatalf("reference opcode was accepted: %d", status)
	}
	root := volume.ObjectID(client.ObjectReferenceRootID())
	if _, _, err := b.Get(context.Background(), p, root); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("reference metadata exposed by ordinary GET: %v", err)
	}
	for _, v := range b.allVolumes() {
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = h.Get(volume.Key{Bucket: b.ID(), Object: root})
		h.Close()
		if !errors.Is(err, volume.ErrNotFound) {
			t.Fatalf("reference metadata written into bucket object pool: %v", err)
		}
	}
}
