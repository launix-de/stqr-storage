// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"testing"
)

// Old STOL metadata is now ordinary unreachable garbage. An interrupted
// offline sweep can be repeated without relying on the old queue graph.
func TestFilesystemFsckInterruptedSweepReclaimsLegacyOrphanQueue(t *testing.T) {
	ctx := context.Background()
	store := &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore(), failAfter: 1}
	if _, err := OpenFilesystem(ctx, store, FSOptions{Create: true}); err != nil {
		t.Fatal(err)
	}
	legacy := encodeFSNode(fsNode{kind: fsFile, extended: true, mode: 0600, links: 1, blob: fsBlob{inline: encodeFSOrphans(nil), length: 10}})
	for id, raw := range map[ObjectID][]byte{filesystemOrphansID: legacy, {1}: []byte("old page"), {2}: []byte("other garbage")} {
		if _, err := store.CAS(ctx, id, 0, nil, raw, CASOptions{Scope: CASObject, MutationOptions: MutationOptions{Absent: true}}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := checkFilesystem(ctx, store)
	if !errors.Is(err, context.Canceled) || result.Deleted != 1 {
		t.Fatal(result, err)
	}
	store.failAfter = 0
	if _, err := checkFilesystem(ctx, store); err != nil {
		t.Fatal("resumed sweep", err)
	}
	for _, id := range []ObjectID{filesystemOrphansID, {1}, {2}} {
		if _, _, err := store.Get(ctx, id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("legacy object survived fsck %s: %v", id, err)
		}
	}
	if _, _, err := store.Get(ctx, FilesystemRootID()); err != nil {
		t.Fatal("fsck removed namespace root", err)
	}
}
