// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

func TestWarmFilesystemProofChanges(t *testing.T) {
	fs, root, file := warmFilesystem(t)
	ctx := context.Background()
	if _, err := fs.Lookup(ctx, root.objectID, "file"); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Lookup(ctx, root.objectID, "absent"); !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
	if _, _, ok := fs.cachedAttrs(ctx, file.objectID); !ok {
		t.Fatal("lookup did not populate child attributes")
	}
	if _, _, ok := fs.cachedAttrs(context.WithValue(ctx, fsFreshReadKey{}, true), file.objectID); ok {
		t.Fatal("owner read used cached attributes")
	}
	// Deliver changed bytes without an observer callback. Cursor checks must
	// independently reject the old positive and negative results.
	replace := func(sub *Subscription, data []byte) {
		sub.mu.Lock()
		defer sub.mu.Unlock()
		sub.cursor++
		sub.data = data
	}
	replace(file, encodeFSNode(fsNode{kind: fsFile, mode: 0600, links: 1, extended: true}))
	if got, err := fs.Stat(ctx, file.objectID); err != nil || got.Size != 0 || got.Mode != 0600 {
		t.Fatalf("changed file %+v %v", got, err)
	}
	entries, err := encodeFSDirectory([]FSEntry{{Name: "absent", ID: file.objectID}})
	if err != nil {
		t.Fatal(err)
	}
	replace(root, encodeFSNode(fsNode{kind: fsDirectory, mode: 0755, links: 2, extended: true, blob: fsBlob{inline: entries, length: uint64(len(entries))}}))
	if _, err := fs.Lookup(ctx, root.objectID, "file"); !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
	if got, err := fs.Lookup(ctx, root.objectID, "absent"); err != nil || got.ID != file.objectID {
		t.Fatal(got, err)
	}
	close(root.source.done)
	if _, _, ok := fs.cachedAttrs(ctx, root.objectID); ok {
		t.Fatal("lost transport certified name lookup")
	}
	// A new subscription can start at the old cursor.
	file.id = NewRequestID()
	file.data = encodeFSNode(fsNode{kind: fsFile, mode: 0400, links: 1, extended: true})
	if got, err := fs.Stat(ctx, file.objectID); err != nil || got.Mode != 0400 {
		t.Fatal(got, err)
	}
	file.valid = false
	if _, _, ok := fs.cachedAttrs(ctx, file.objectID); ok {
		t.Fatal("resync retained child attributes")
	}
}

func TestWarmFilesystemSkipsGuardedViews(t *testing.T) {
	fs, _, file := warmFilesystem(t)
	ctx := context.Background()
	n, meta, err := fs.load(ctx, file.objectID)
	if err != nil {
		t.Fatal(err)
	}
	n.guardTx = ObjectID{42}
	fs.rememberAttrs(n, fsInfo(file.objectID, n, meta))
	if _, _, ok := fs.cachedAttrs(ctx, file.objectID); ok {
		t.Fatal("transaction decision needs its own validation")
	}
}
