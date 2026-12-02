// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestMutationReplyPressureNeverRejectsPublishedAppend(t *testing.T) {
	testMutationReplyPressure(t, true)
}

func TestMutationReplyPrepaidEnvelopeNeedsNoSecondReservation(t *testing.T) {
	testMutationReplyPressure(t, false)
}

func testMutationReplyPressure(t *testing.T, exhausted bool) {
	s := testServer(t)
	addTestVolume(t, s, "reply-pressure", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "reply-pressure")
	p := quotaPrincipal(t, s)
	id := volume.ObjectID{31: 77}
	if err := s.openBucketFormat(context.Background(), b.ID().String(), "objects", p); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(context.Background(), p, id, []byte("A"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	limit := uint64(1664) // base512 + prepaid envelope1024 + credit bookkeeping128
	if exhausted {
		limit = 4096
	}
	ctx, owner := httpMemoryFixture(t, limit, limit)
	defer owner.Close()
	if exhausted {
		used, ceiling := owner.pool.Usage()
		credit, ok := owner.pool.TryReserve(owner.scope, ceiling-used)
		if !ok {
			t.Fatal("pressure fixture")
		}
		defer credit.Release()
	}
	p.requestContext = ctx
	e := connectionTestRef(b, client.ObjectID(id))
	e.Bool(false)
	e.Bool(false)
	e.Bool(false)
	e.U8(0)
	e.U64(1)
	digest := sha256.Sum256([]byte("B"))
	e.B = append(e.B, digest[:]...)
	e.Blob([]byte("B"))
	request := client.Message{Kind: client.Request, Opcode: 0x104, ID: client.NewRequestID(), Body: e.B}
	body, status := s.dispatchAs(request, nil, p)
	got, _, err := b.Get(context.Background(), p, id)
	if err != nil {
		t.Fatal(err)
	}
	if exhausted {
		if status != 503 || connectionTestStatus(body) != 503 {
			t.Fatal("expected prepublication pressure", status)
		}
		if string(got) != "A" {
			t.Fatalf("retryable rejection followed published APPEND: %q, request %s", got, request.ID)
		}
	} else {
		if status != 200 || connectionTestStatus(body) != 200 || string(got) != "AB" {
			t.Fatal("prepaid response was not retained", status, string(got))
		}
	}
}
