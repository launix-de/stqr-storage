// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

// Use real STFS bytes and the subscription store, with controlled delivery
// of owner updates. No network or mount is required.
func warmFilesystem(t testing.TB) (*Filesystem, *Subscription, *Subscription) {
	t.Helper()
	cache := NewSubscriptionStore(&Client{}, 1<<20)
	t.Cleanup(cache.cancel)
	id := ObjectID{7}
	entries, err := encodeFSDirectory([]FSEntry{{Name: "file", ID: id}})
	if err != nil {
		t.Fatal(err)
	}
	add := func(id ObjectID, kind uint8, data []byte) *Subscription {
		raw := encodeFSNode(fsNode{kind: kind, mode: 0644, links: 1, extended: true, blob: fsBlob{length: uint64(len(data)), inline: data}})
		sub := &Subscription{id: NewRequestID(), cursor: 1, valid: true, ready: true, source: &objectTransport{done: make(chan struct{})}, data: raw, objectID: id}
		entry := &subscriptionCacheEntry{store: cache, id: id, sub: sub, cost: uint64(len(raw)) + subscriptionCacheOverhead}
		cache.entries[id] = cache.lru.PushFront(entry)
		cache.used += entry.cost
		return sub
	}
	parent := add(FilesystemRootID(), fsDirectory, entries)
	child := add(id, fsFile, make([]byte, 4096))
	fs, err := OpenFilesystem(context.Background(), cache, FSOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	return fs, parent, child
}

func BenchmarkWarmFilesystem(b *testing.B) {
	fs, root, file := warmFilesystem(b)
	ctx := context.Background()
	if _, err := fs.Lookup(ctx, root.objectID, "file"); err != nil {
		b.Fatal(err)
	}
	b.Run("stat", func(b *testing.B) {
		for b.Loop() {
			if _, err := fs.Stat(ctx, file.objectID); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("lookup-open", func(b *testing.B) {
		for b.Loop() {
			info, err := fs.Lookup(ctx, root.objectID, "file")
			if err != nil {
				b.Fatal(err)
			}
			if _, err = fs.Stat(ctx, info.ID); err != nil {
				b.Fatal(err)
			}
			token, err := fs.Retain(ctx, info.ID)
			if err != nil {
				b.Fatal(err)
			}
			if err = fs.Release(ctx, info.ID, token); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("missing", func(b *testing.B) {
		for b.Loop() {
			if _, err := fs.Lookup(ctx, root.objectID, "absent"); !errors.Is(err, syscall.ENOENT) {
				b.Fatal(err)
			}
		}
	})
}
