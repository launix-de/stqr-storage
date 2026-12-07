// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"fmt"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func metadataAdmissionReadMessage(b *Bucket, id volume.ObjectID, op uint16) client.Message {
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.B = append(e.B, id[:]...)
	e.U64(0)
	e.U64(0)
	e.ID(client.ID{})
	if op == 0x101 {
		e.U64(0)
		e.U64(32)
	}
	if op == 0x100 || op == 0x101 {
		e.Bool(false)
	}
	return client.Message{Kind: client.Request, Opcode: op, ID: client.NewRequestID(), Body: e.B}
}

func TestMetadataAdmissionStatusWrappedIdentityAndOrdinaryBusy(t *testing.T) {
	wait := &metadataAdmissionWait{}
	wrapped := fmt.Errorf("COW capture: %w", wait)
	for _, err := range []error{wait, wrapped, cowStorageError(wrapped)} {
		var metadata *metadataAdmissionWait
		if !errors.As(err, &metadata) || metadata != wait || statusOf(err) != 503 || objectStatus(err) != 503 {
			t.Fatalf("metadata contention lost retry semantics: %T %v", err, err)
		}
	}
	// Native busy is retryable 503 but is not a metadata-wait capability.
	var metadata *metadataAdmissionWait
	if errors.As(volume.ErrBusy, &metadata) || statusOf(volume.ErrBusy) != 503 || objectStatus(volume.ErrBusy) != 503 {
		t.Fatal("ordinary native busy became metadata admission", metadata)
	}
	if statusOf(ErrBucketConflict) != 409 || objectStatus(ErrBucketConflict) != 409 {
		t.Fatal("logical bucket conflict lost its distinct status")
	}
}
