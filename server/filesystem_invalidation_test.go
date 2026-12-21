// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestInvalidationMountStore(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	cache := client.NewInvalidationStore(a, 1<<20)
	defer cache.Close()
	id := client.ObjectID{33}
	updates := make(chan struct{}, 1)
	defer cache.WatchUpdates(func(changed client.ObjectID) {
		if id == changed {
			select {
			case updates <- struct{}{}:
			default:
			}
		}
	})()
	wait := func() {
		t.Helper()
		select {
		case <-updates:
		case <-time.After(5 * time.Second):
			t.Fatal("missing invalidation")
		}
	}
	for i, str := range []string{"old", "new", "newer"} {
		if _, err := b.Put(ctx, id, []byte(str), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			wait()
		}
		if got, _, err := cache.Get(ctx, id); err != nil || string(got) != str {
			t.Fatalf("got %q, want %q: %v", got, str, err)
		}
	}
	if err := b.Delete(ctx, id, client.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	wait()
	if _, _, err := cache.Get(ctx, id); !errors.Is(err, client.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestInvalidationNamespace(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	owner := client.NewInvalidationStore(a, 1<<20)
	defer owner.Close()
	observer := client.NewInvalidationStore(b, 1<<20)
	defer observer.Close()
	writer, err := client.OpenFilesystem(ctx, owner, client.FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := client.OpenFilesystem(ctx, observer, client.FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Cross-mount notifications may arrive after the writer's response.
	// Wait for the specific cached inode, never a fixed grace period.
	invalidated := make(chan client.ObjectID, 16)
	defer observer.WatchUpdates(func(id client.ObjectID) {
		select {
		case invalidated <- id:
		default:
		}
	})()
	waitFor := func(id client.ObjectID) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case changed := <-invalidated:
				if changed == id {
					return
				}
			case <-deadline:
				t.Fatalf("no invalidation for %x", id)
			}
		}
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
		waitFor(root)
		for i, s := range []string{value, "rewrite"} {
			if _, err = writer.WriteAt(ctx, entry.ID, []byte(s), 0); err != nil {
				t.Fatal(err)
			}
			if i > 0 {
				waitFor(entry.ID)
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
		waitFor(root)
	}
}

func TestCloneWithInvalidationCache(t *testing.T) {
	s, src, _, ctx := subscriptionClients(t)
	dst, _ := createProtocolBucket(t, s, "cached-copy")
	actor := userPrincipal(t, s)
	id := client.ObjectID{27}
	if _, err := src.Put(ctx, id, []byte("original"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	check := func(c *client.Client, want string) {
		t.Helper()
		got, _, err := c.Get(ctx, id)
		if err != nil || string(got) != want {
			t.Fatalf("got %q, want %q: %v", got, want, err)
		}
	}
	e := client.Encoder{}
	e.ID(src.BucketID())
	e.ID(client.ID(dst.ID()))
	m := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}
	if _, err := s.executeBucketCopy(ctx, m, actor); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	admin := s.cfg.Auth.BootstrapAdmin
	child, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(dst.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer child.Close()

	cache := client.NewInvalidationStore(child, 1<<20)
	defer cache.Close()
	if got, _, err := cache.Get(ctx, id); err != nil || string(got) != "original" {
		t.Fatal(string(got), err)
	}
	if _, err := src.Put(ctx, id, []byte("parent"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.executeBucketCopy(ctx, m, actor); err != nil {
		t.Fatal(err)
	}
	check(child, "original")
	if _, err := cache.CAS(ctx, id, 0, []byte("original"), []byte("child"), client.CASOptions{Scope: client.CASObject}); err != nil {
		t.Fatal(err)
	}
	check(src, "parent")
	check(child, "child")
}

// A delayed invalidation must never let a stale conditional edit overwrite a
// successful concurrent update. The response to GET comes from the owner.
func TestInvalidationStaleCAS(t *testing.T) {
	_, a, b, ctx := subscriptionClients(t)
	cache := client.NewInvalidationStore(a, 1<<20)
	defer cache.Close()
	id := client.ObjectID{90}
	if _, err := b.Put(ctx, id, []byte("old"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	before, _, err := cache.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	opt := client.CASOptions{Scope: client.CASObject}
	if _, err = b.CAS(ctx, id, 0, before, []byte("new"), opt); err != nil {
		t.Fatal(err)
	}
	if _, err = cache.CAS(ctx, id, 0, before, []byte("lost"), opt); !errors.Is(err, client.ErrPrecondition) {
		t.Fatal(err)
	}
	if got, _, err := a.Get(ctx, id); err != nil || string(got) != "new" {
		t.Fatal(string(got), err)
	}
}
