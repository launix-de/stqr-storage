// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestProcessIdentityHELLOKeepsLegacyBodyAndUnknownHeaders(t *testing.T) {
	s := testServer(t)
	hello := func(capabilities uint64) []byte {
		e := client.Encoder{}
		e.U16(2)
		e.U16(2)
		e.U64(capabilities)
		e.Text("identity-test")
		body, status := s.dispatch(client.Message{Kind: client.Request, Opcode: client.Hello, ID: client.NewRequestID(), Body: e.B}, nil)
		if status != 200 {
			t.Fatal("hello", status)
		}
		return body
	}
	old := client.Decoder{B: hello(0)}
	if old.V() != 200 {
		t.Fatal("status")
	}
	headers := client.Decoder{B: old.Blob()}
	if headers.V() != 0 || headers.Done() != nil {
		t.Fatal("unrequested new header")
	}
	oldBody := append([]byte(nil), old.B...)
	s.writeEpoch = client.ID{8}
	s.writeEpochRestored = true
	current := client.Decoder{B: hello(capabilityRestartReconciliation)}
	if current.V() != 200 {
		t.Fatal("status")
	}
	metadata := current.Blob()
	if !bytes.Equal(oldBody, current.B) {
		t.Fatal("HELLO result ABI changed")
	}
	parsed := client.Decoder{B: metadata}
	if parsed.V() != 1 || parsed.V() != processIdentityHeader {
		t.Fatal("missing negotiated identity")
	}
	id := client.Decoder{B: parsed.Blob()}
	if id.ID() != s.boot || id.ID() != s.writeEpoch || !id.Bool() || id.Done() != nil || parsed.Done() != nil {
		t.Fatal("conflated process/statistics boot and verified write epoch")
	}
	// Old decoders skip arbitrary response headers and retain their exact body.
	if current.U16() != 2 {
		t.Fatal("legacy protocol version")
	}
	current.U64()
	current.ID()
	current.ID()
	current.U64()
	current.U64()
	if current.Done() != nil {
		t.Fatal("unknown header broke legacy body decoder")
	}
}
func TestAbsentReferenceNoopCollectsNativeCutWithoutGETObligation(t *testing.T) {
	s, b, _, _ := membershipFixture(t)
	actor := quotaPrincipal(t, s)
	if _, err := b.Put(context.Background(), actor, volume.ObjectID{42}, []byte("unconfirmed"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	stores := b.localVolumes()
	if len(stores) != 2 {
		t.Fatal("cohort", len(stores))
	}
	v := stores[0]
	generation := v.Header().Generation
	if v.IsDurableThrough(generation) {
		t.Fatal("fixture not unconfirmed")
	}
	session := func() *wsSession {
		ws := connectionTestSession(s)
		ws.authorization = &connectionAuthorization{bucket: b, bucketID: b.ID(), permissions: BucketAllPermissions}
		ws.authorization.objectReferences.Store(true)
		ws.durabilityCap.Store(true)
		ws.acceptedReferencesCap.Store(true)
		return ws
	}
	plain := session()
	p := actor
	p.connection = plain.authorization
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	root := client.ObjectReferenceRootID()
	e.B = append(e.B, root[:]...)
	e.U64(0)
	e.U64(0)
	e.ID(client.ID{})
	e.U8(0)
	get := client.Message{Kind: client.Request, Opcode: 0x0100, ID: client.NewRequestID(), Body: e.B}
	if !plain.admitConnectionMessage(get) {
		t.Fatal("admit")
	}
	raw, status := s.dispatchAs(get, plain, p)
	if status != 404 {
		t.Fatal("missing root", status)
	}
	if len(plain.connectionJobs[get.ID].touches) != 0 || len(plain.connectionTouches) != 0 {
		t.Fatal("ordinary absent GET gained write obligation")
	}
	plain.completeConnectionMessage(get, status, raw)
	before := v.IOStats().SyncOps
	fence := connectionTestMessage(client.ConnectionSync, client.Request)
	plain.admitConnectionMessage(fence)
	if _, status = plain.executeConnectionSync(context.Background(), fence); status != 200 {
		t.Fatal("GET-only fence", status)
	}
	if v.IOStats().SyncOps != before || v.IsDurableThrough(generation) {
		t.Fatal("GET-only connection flushed unrelated accepted bytes")
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID(client.ObjectReferenceRootID())}
	if v.MayContainObject(key) || !b.membershipReadCouldSkip(key) {
		t.Fatal("fixture lacks exact guarded negative membership")
	}
	reads := testStorageReadBytes(v.IOStats())
	refs := session()
	p.connection = refs.authorization
	accepted := true
	unpin := referenceRequest(b, client.ObjectID{77}, client.NewRequestID(), &accepted)
	unpin.Body[80+32] = 1
	refs.admitConnectionMessage(unpin)
	raw, status = s.dispatchAs(unpin, refs, p)
	if status != 200 {
		t.Fatal("absent-root no-op", status)
	}
	if refs.connectionJobs[unpin.ID].touches[v] < generation {
		t.Fatal("successful no-op omitted actual negative native dependency")
	}
	if v.IOStats().SyncOps != before {
		t.Fatal("no-op requested hidden Sync")
	}
	if testStorageReadBytes(v.IOStats()) != reads {
		t.Fatal("negative hint generation collection added storage reads")
	}
	refs.completeConnectionMessage(unpin, status, raw)
	fence = connectionTestMessage(client.ConnectionSync, client.Request)
	refs.admitConnectionMessage(fence)
	if _, status = refs.executeConnectionSync(context.Background(), fence); status != 200 {
		t.Fatal("explicit no-op fence", status)
	}
	if !v.IsDurableThrough(generation) || v.IOStats().SyncOps == before {
		t.Fatal("explicit no-op fence did not confirm collected generation")
	}
}
