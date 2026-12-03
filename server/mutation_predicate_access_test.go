// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A byte predicate on PUT/APPEND/TRUNC/DELETE discloses stored bytes: 412 means
// "different", success means "equal". Without READ, an APPEND-only log writer or
// a DELETE-only cleaner could otherwise recover any object byte by byte.
func TestMutationBytePredicateRequiresRead(t *testing.T) {
	s, b, user := s3TestSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	secret := volume.ObjectID{9}
	if _, err := b.Put(ctx, userPrincipal(t, s), secret, []byte("secret"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	uid, _ := parseID(user.ID)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	dial := func(permissions BucketPermissions) *client.Client {
		t.Helper()
		e := client.Encoder{}
		e.ID(client.ID(b.ID()))
		e.ID(client.ID(uid))
		e.U32(uint32(permissions))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, e.B); status != 200 {
			t.Fatal(status)
		}
		c, err := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", client.BucketID(b.ID()), "s3")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	object := client.ObjectID(secret)
	for _, guess := range []string{"s", "x"} {
		predicate := client.MutationOptions{Compare: []byte(guess)}
		appendOnly := dial(BucketAppend)
		if _, err := appendOnly.Append(ctx, object, []byte("!"), predicate); !errors.Is(err, client.ErrUnauthorized) {
			t.Fatalf("append-only predicate %q answered: %v", guess, err)
		}
		deleteOnly := dial(BucketDelete)
		if err := deleteOnly.Delete(ctx, object, predicate); !errors.Is(err, client.ErrUnauthorized) {
			t.Fatalf("delete-only predicate %q answered: %v", guess, err)
		}
	}
	if data, _, err := b.Get(ctx, userPrincipal(t, s), secret); err != nil || string(data) != "secret" {
		t.Fatal("rejected predicates changed the object", string(data), err)
	}
	// Plain grants keep working, and READ re-enables the predicate.
	appendOnly := dial(BucketAppend)
	if _, err := appendOnly.Append(ctx, object, []byte("!"), client.MutationOptions{}); err != nil {
		t.Fatal("append-only append", err)
	}
	readAppend := dial(BucketRead | BucketAppend)
	if _, err := readAppend.Append(ctx, object, []byte("?"), client.MutationOptions{Compare: []byte("x")}); !errors.Is(err, client.ErrPrecondition) {
		t.Fatal("read+append mismatching predicate", err)
	}
	if _, err := readAppend.Append(ctx, object, []byte("?"), client.MutationOptions{Compare: []byte("s")}); err != nil {
		t.Fatal("read+append matching predicate", err)
	}
	deleteOnly := dial(BucketDelete)
	if err := deleteOnly.Delete(ctx, object, client.MutationOptions{}); err != nil {
		t.Fatal("delete-only delete", err)
	}
}
