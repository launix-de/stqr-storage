// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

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

func TestMetadataAdmissionStatusRealObjectAndReferencePaths(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "metadata-contention", "hdd", 8<<20)
	v := s.volumes[op.VolumeID].store
	b, _ := createProtocolBucket(t, s, "metadata-contention")
	clone, _ := createProtocolBucket(t, s, "metadata-clone")
	p := quotaPrincipal(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := volume.ObjectID{42}
	payload := bytes.Repeat([]byte("readable payload"), 1024)
	if _, err := b.Put(ctx, p, id, payload, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	root := volume.ObjectID(client.ObjectReferenceRootID())
	originalRoot := encodeObjectReferences(nil, b.ID())
	if _, err := b.Put(ctx, p, root, originalRoot, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.ID(client.ID(clone.ID()))
	if _, err := s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, p); err != nil {
		t.Fatal(err)
	}
	ws := connectionTestSession(s)
	ws.authorization = &connectionAuthorization{bucket: b, bucketID: b.ID(), permissions: BucketAllPermissions}
	ws.authorization.objectReferences.Store(true)
	ws.durabilityCap.Store(true)
	ws.acceptedReferencesCap.Store(true)
	accepted := true
	pin := referenceRequest(b, client.ObjectID(id), client.NewRequestID(), &accepted)
	operations := []struct {
		name    string
		message client.Message
		success int
	}{
		{"get", metadataAdmissionReadMessage(b, id, 0x100), 200},
		{"get-range", metadataAdmissionReadMessage(b, id, 0x101), 206},
		{"stat", metadataAdmissionReadMessage(b, id, 0x107), 200},
		{"reference-pin", pin, 200},
	}
	// The native attempt is an actual failed TryOpen, not an invented error.
	// GET/STAT use the object ID; reference handling reads its ordinary root.
	before := v.Stats()
	hold := holdNativeMetadata(t, s, v)
	defer hold.Close()
	for _, target := range []volume.ObjectID{id, root} {
		_, native, _, _, err := b.openSelectedReadAttempt(ctx, p, target, BucketRead)
		if native != nil {
			native.Close()
			t.Fatal("contended native read returned a handle")
		}
		var wait *metadataAdmissionWait
		if !errors.As(err, &wait) || wait.volume != v || statusOf(err) != 503 || objectStatus(err) != 503 || statusOf(cowStorageError(err)) != 503 {
			t.Fatalf("native metadata wait lost retry classification: %T %v", err, err)
		}
	}
	hold.Close()
	after := v.Stats()
	if after.Generation != before.Generation || after.IO.WriteOps != before.IO.WriteOps || after.IO.SyncOps != before.IO.SyncOps {
		t.Fatal("rejected metadata admission changed data or synced", before, after)
	}
	raw, _, err := b.Get(ctx, p, root)
	if err != nil || !bytes.Equal(raw, originalRoot) {
		t.Fatal("failed native admission changed reference root", err)
	}

	// Current master consumes this signal locally for public reads/references.
	// The fallback classification must not replace that wait with a client retry.
	hold = holdNativeMetadata(t, s, v)
	defer hold.Close()
	ws.ctx = ctx
	type reply struct {
		name     string
		body     []byte
		status   int
		expected int
	}
	replies := make(chan reply, len(operations))
	for _, operation := range operations {
		go func(operation struct {
			name    string
			message client.Message
			success int
		}) {
			body, status := s.dispatchAs(operation.message, ws, p)
			replies <- reply{operation.name, body, status, operation.success}
		}(operation)
	}
	type cowReply struct {
		data []byte
		err  error
	}
	cow := make(chan cowReply, 1)
	go func() {
		snapshot, err := s.cowLogicalSnapshot(ctx, clone.ID(), id, false)
		if err != nil {
			cow <- cowReply{err: err}
			return
		}
		if snapshot == nil {
			cow <- cowReply{err: errors.New("missing inherited snapshot")}
			return
		}
		data, err := io.ReadAll(io.NewSectionReader(snapshot.Data, 0, int64(snapshot.Info.Length)))
		snapshot.close()
		cow <- cowReply{data, err}
	}()
	// Count actual queued storage phases rather than relying on a scheduling
	// delay: every public request must reach waitUserMetadata before release.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for s.ioPriority.users.Load() < int64(len(operations)+1) {
		select {
		case got := <-replies:
			hold.Close()
			t.Fatalf("public %s escaped held metadata writer: %d", got.name, got.status)
		case got := <-cow:
			hold.Close()
			t.Fatalf("COW read escaped held metadata writer: %v", got.err)
		case <-ctx.Done():
			hold.Close()
			t.Fatal("public requests did not reach metadata wait", ctx.Err())
		case <-tick.C:
		}
	}
	hold.Close()
	for range operations {
		select {
		case got := <-replies:
			if got.status != got.expected || connectionTestStatus(got.body) != got.expected {
				t.Fatalf("%s did not recover locally after release: %d", got.name, got.status)
			}
		case <-ctx.Done():
			t.Fatal("public request failed to resume", ctx.Err())
		}
	}
	select {
	case got := <-cow:
		if got.err != nil || !bytes.Equal(got.data, payload) {
			t.Fatal("COW did not recover after release", got.err)
		}
	case <-ctx.Done():
		t.Fatal("COW read did not resume", ctx.Err())
	}
	if v.IOStats().SyncOps != after.IO.SyncOps {
		t.Fatal("metadata wait requested persistence")
	}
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
