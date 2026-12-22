// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

type directWriteProbe struct {
	*MemoryFilesystemStore
	payload, skip           ObjectID
	reads, compares, writes int
}

func (s *directWriteProbe) Get(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	if id == s.payload || id == s.skip {
		s.reads++
	}
	return s.MemoryFilesystemStore.Get(ctx, id)
}
func (s *directWriteProbe) CAS(ctx context.Context, id ObjectID, off uint64, before, after []byte, opt CASOptions) (ObjectInfo, error) {
	if id == s.payload || id == s.skip {
		s.compares++
	}
	return s.MemoryFilesystemStore.CAS(ctx, id, off, before, after, opt)
}
func (s *directWriteProbe) PutRange(ctx context.Context, id ObjectID, off uint64, data []byte, opt PutOptions) (ObjectInfo, error) {
	if id == s.payload {
		s.writes++
	}
	return s.MemoryFilesystemStore.PutRange(ctx, id, off, data, opt)
}

func TestFilesystemDirectIndexSplit(t *testing.T) {
	ctx := context.Background()
	f, store := newTestFS(t)
	file := createTestFile(t, f, "split")
	// Simulate a full leaf. No payload from the old subtree is needed.
	head, err := f.snapshot(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	old := fsStableID(file.ID, 1, 1, 0)
	const boundary = FSObjectSize * fsFanout
	head.node.blob = fsBlob{length: boundary, depth: 1, root: old, mutable: true}
	if _, err = store.CAS(ctx, file.ID, 0, head.raw, encodeFSNode(head.node), CASOptions{Scope: CASObject}); err != nil {
		t.Fatal(err)
	}
	probe := &directWriteProbe{MemoryFilesystemStore: store, payload: fsStableID(file.ID, 0, 0, fsFanout), skip: old}
	f.store = probe
	if _, err = f.WriteAt(ctx, file.ID, []byte("abc"), boundary); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Append(ctx, file.ID, []byte("def")); err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(ctx, file.ID, []byte("X"), boundary+2); err != nil {
		t.Fatal(err)
	}
	if probe.reads != 0 || probe.compares != 0 || probe.writes != 3 {
		t.Fatalf("payload and unrelated subtree: GET=%d CAS=%d PUT_RANGE=%d", probe.reads, probe.compares, probe.writes)
	}
	got := make([]byte, 6)
	if _, err = f.ReadAt(ctx, file.ID, got, boundary); err != nil || string(got) != "abXdef" {
		t.Fatal(string(got), err)
	}
}

func TestFilesystemDirectUnpublishedTail(t *testing.T) {
	ctx := context.Background()
	f, store := newTestFS(t)
	file := createTestFile(t, f, "collision")
	prefix := bytes.Repeat([]byte("A"), 8192)
	if _, err := f.WriteAt(ctx, file.ID, prefix, 0); err != nil {
		t.Fatal(err)
	}
	id := fsStableID(file.ID, 0, 0, 0)
	if _, err := store.PutRange(ctx, id, 8192, []byte("pending"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Append(ctx, file.ID, []byte("after")); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, f, file.ID); !bytes.Equal(got, append(prefix, "after"...)) {
		t.Fatal("unpublished bytes became visible")
	}
	if got, _, err := store.Get(ctx, id); err != nil || string(got[8192:]) != "pending" {
		t.Fatal("overwrote a concurrent extension", err)
	}

	fsck := &fsckMemory{MemoryFilesystemStore: store}
	if _, err := checkFilesystem(ctx, fsck); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatal("detached tail survived fsck", err)
	}
	n, _, err := f.load(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	parts, err := f.segmentsReadOnly(ctx, n.blob)
	if err != nil || len(parts) != 1 || parts[0].id == id {
		t.Fatal("missing collision block", err)
	}
	if got := readTestFile(t, f, file.ID); !bytes.Equal(got, append(prefix, "after"...)) {
		t.Fatal("fsck changed live data")
	}
	if _, err = f.Truncate(ctx, file.ID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = checkFilesystem(ctx, fsck); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.Get(ctx, parts[0].id); !errors.Is(err, ErrNotFound) {
		t.Fatal("detached collision block survived fsck", err)
	}
}

func TestFilesystemDirectTruncatedTail(t *testing.T) {
	ctx := context.Background()
	f, store := newTestFS(t)
	file := createTestFile(t, f, "truncated")
	original := bytes.Repeat([]byte{'a'}, 16384)
	if _, err := f.WriteAt(ctx, file.ID, original, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Truncate(ctx, file.ID, 8192); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, file.ID, []byte("X"), 4096); err != nil {
		t.Fatal(err)
	}
	id := fsStableID(file.ID, 0, 0, 0)
	if got, _, err := store.GetRange(ctx, id, 4096, 1); err != nil || string(got) != "X" {
		t.Fatal("retained block changed identity", err)
	}
	if _, err := f.WriteAt(ctx, file.ID, []byte("Y"), 9000); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 9001)
	copy(want, original[:8192])
	want[4096], want[9000] = 'X', 'Y'
	if !bytes.Equal(readTestFile(t, f, file.ID), want) {
		t.Fatal("sparse write restored a truncated suffix")
	}
}
