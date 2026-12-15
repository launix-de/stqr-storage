// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"net/http/httptest"
	"syscall"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestShareRecall(t *testing.T) {
	s, a, b, ctx := subscriptionClients(t)
	id := client.ObjectID{31}
	if _, err := a.Put(ctx, id, []byte("original"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	read, err := b.Share(ctx, id, client.ShareRead)
	if err != nil {
		t.Fatal("read", err)
	}
	writer, err := a.Share(ctx, id, client.ShareWrite)
	if err != nil {
		t.Fatal("write", err)
	}
	if _, err = read.Snapshot(); err == nil {
		t.Fatal("reader not recalled")
	}
	for range 1000 {
		if err = writer.Replace([]byte("edited")); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := writer.Snapshot(); err != nil || string(data) != "edited" {
		t.Fatal(string(data), err)
	}
	data, _, err := b.Get(ctx, id)
	if err != nil || string(data) != "edited" {
		t.Fatal("read after recall", string(data), err)
	}
	if err = writer.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err = writer.Replace(nil); err == nil {
		t.Fatal("expired writer")
	}
	_ = read.Release(ctx)
	writer, err = a.Share(ctx, id, client.ShareWrite)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Replace([]byte("checkpoint")); err != nil {
		t.Fatal(err)
	}
	if err = a.Sync(ctx); err != nil {
		t.Fatal("sync", err)
	}
	if data, _, err = b.Get(ctx, id); err != nil || string(data) != "checkpoint" {
		t.Fatal(string(data), err)
	}
	s.objectSubscriptions.mu.Lock()
	defer s.objectSubscriptions.mu.Unlock()
	if s.objectSubscriptions.count != 0 || len(s.objectSubscriptions.mutations) != 0 {
		t.Fatal("leaked shares")
	}
}
func TestShareMountStore(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	cache := client.NewShareStore(a, 1<<20)
	defer cache.Close()
	id := client.ObjectID{33}
	for _, str := range []string{"old", "new", "newer"} {
		if _, err := b.Put(ctx, id, []byte(str), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
		data, _, err := cache.Get(ctx, id)
		if err != nil || string(data) != str {
			t.Fatalf("%q %v", data, err)
		}
	}
	if err := b.Delete(ctx, id, client.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.Get(ctx, id); !errors.Is(err, client.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestShareReconnect(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{true: "changed", false: "same"}[conflict], func(t *testing.T) {
			_, a, b, ctx := subscriptionClients(t)
			id := client.ObjectID{88}
			if _, err := a.Put(ctx, id, []byte("base"), client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			h, err := a.Share(ctx, id, client.ShareWrite)
			if err != nil {
				t.Fatal(err)
			}
			if err = h.Replace([]byte("pending")); err != nil {
				t.Fatal(err)
			}
			a.Close()
			if _, err = h.Snapshot(); err == nil {
				t.Fatal("disconnected grant remained valid")
			}
			if conflict {
				if _, err = b.Put(ctx, id, []byte("another writer"), client.PutOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			next, err := h.Reconnect(ctx, b)
			if conflict {
				if !errors.Is(err, client.ErrPrecondition) {
					t.Fatal(err)
				}
				if data, dirty := h.Pending(); !dirty || string(data) != "pending" {
					t.Fatal("lost dirty data")
				}
				if data, _, err := b.Get(ctx, id); err != nil || string(data) != "another writer" {
					t.Fatal(string(data), err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = next.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if data, _, err := b.Get(ctx, id); err != nil || string(data) != "pending" {
				t.Fatal(string(data), err)
			}
		})
	}
}

// No polling or notification grace period between writer and observer.
func TestShareNamespace(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	owner := client.NewShareStore(a, 1<<20)
	defer owner.Close()
	observer := client.NewShareStore(b, 1<<20)
	defer observer.Close()
	writer, err := client.OpenFilesystem(ctx, owner, client.FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := client.OpenFilesystem(ctx, observer, client.FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	root := client.FilesystemRootID()
	for _, value := range []string{"original", "recreated"} {
		if _, err = reader.Lookup(ctx, root, "name"); !errors.Is(err, syscall.ENOENT) {
			t.Fatal("negative", err)
		}
		entry, err := writer.Create(ctx, root, "name", 0600, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{value, "rewrite"} {
			if _, err = writer.WriteAt(ctx, entry.ID, []byte(s), 0); err != nil {
				t.Fatal(err)
			}
			seen, err := reader.Lookup(ctx, root, "name")
			if err != nil || seen.ID != entry.ID {
				t.Fatal("stale name", err)
			}
			buf := make([]byte, len(s))
			if _, err = reader.ReadAt(ctx, seen.ID, buf, 0); err != nil || string(buf) != s {
				t.Fatalf("read %q: %v", buf, err)
			}
		}
		if err = writer.Unlink(ctx, root, "name"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestShareMultipleReaders(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	id := client.ObjectID{56}
	if _, err := a.Put(ctx, id, []byte("original"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	var readers []*client.ShareHandle
	for _, conn := range []*client.Client{a, b, a, b} {
		h, err := conn.Share(ctx, id, client.ShareRead)
		if err != nil {
			t.Fatal(err)
		}
		readers = append(readers, h)
	}
	for _, h := range readers {
		if data, err := h.Snapshot(); err != nil || string(data) != "original" {
			t.Fatal(string(data), err)
		}
	}
	writer, err := a.Share(ctx, id, client.ShareWrite)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range readers {
		if _, err := h.Snapshot(); err == nil {
			t.Fatal("reader survived exclusive grant")
		}
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err = writer.Replace(nil); err != nil {
		t.Fatal(err)
	}
	reader, err := b.Share(ctx, id, client.ShareRead)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release(ctx)
	if data, err := reader.Snapshot(); err != nil || len(data) != 0 {
		t.Fatal("empty replacement", data, err)
	}
}

func TestShareCloneWriteback(t *testing.T) {
	s, src, _, ctx := subscriptionClients(t)
	dst, _ := createProtocolBucket(t, s, "share-copy")
	actor := userPrincipal(t, s)
	id := client.ObjectID{27}
	if _, err := src.Put(ctx, id, []byte("original"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	edit := func(c *client.Client, before, after string) *client.ShareHandle {
		t.Helper()
		h, err := c.Share(ctx, id, client.ShareWrite)
		if err != nil {
			t.Fatal(err)
		}
		if got, e := h.Snapshot(); e != nil || string(got) != before {
			t.Fatalf("snapshot %q, want %q: %v", got, before, e)
		}
		if err = h.Replace([]byte(after)); err != nil {
			t.Fatal(err)
		}
		return h
	}
	check := func(c *client.Client, want string) {
		t.Helper()
		got, _, err := c.Get(ctx, id)
		if err != nil || string(got) != want {
			t.Fatalf("got %q, want %q: %v", got, want, err)
		}
	}
	h := edit(src, "original", "at-clone")
	e := client.Encoder{}
	e.ID(src.BucketID())
	e.ID(client.ID(dst.ID()))
	m := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}
	if _, err := s.executeBucketCopy(ctx, m, actor); err != nil {
		t.Fatal(err)
	}
	if err := h.Replace(nil); err == nil {
		t.Fatal("writer survived clone")
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	admin := s.cfg.Auth.BootstrapAdmin
	child, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(dst.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer child.Close()
	check(child, "at-clone")
	parentWriter := edit(src, "at-clone", "parent")
	if _, err = s.executeBucketCopy(ctx, m, actor); err != nil {
		t.Fatal(err)
	}
	if _, err = parentWriter.Snapshot(); err != nil {
		t.Fatal("replaying a clone recalled a later writer", err)
	}
	childWriter := edit(child, "at-clone", "child")
	if err = parentWriter.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err = childWriter.Replace([]byte("child-final")); err != nil {
		t.Fatal("materialization recalled child", err)
	}
	check(src, "parent")
	check(child, "child-final")
}
