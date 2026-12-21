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

// Metadata visibility is a generic object capability. It does not depend on a
// frontend format, and must never turn APPEND into a content-read/write grant.
func TestObjectMetadataAppendAccess(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "logs", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "logs")
	user := bucketProtocolUser(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	oid := client.ObjectID{'a'}
	if _, err := b.Put(ctx, userPrincipal(t, s), volume.ObjectID(oid), []byte("secret"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	for _, tc := range []struct {
		name     string
		grant    BucketPermissions
		metadata bool
	}{
		{"append", BucketAppend, true}, {"read", BucketRead, true}, {"read-append", BucketRead | BucketAppend, true}, {"delete", BucketDelete, false}, {"write", BucketWrite, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := b.Describe()
			d.Grants = []BucketGrant{{UserID: user.ID, Permissions: tc.grant}}
			if _, err := s.buckets.Save(d, d.Revision); err != nil {
				t.Fatal(err)
			}
			c, err := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", client.BucketID(b.ID()), "objects-test")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			info, err := c.Stat(ctx, oid)
			if tc.metadata {
				if err != nil || info.Length != 6 {
					t.Fatalf("stat %+v: %v", info, err)
				}
			} else if !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("stat %v", err)
			}
			page, _, err := c.ScanObjects(ctx, nil, 1)
			if tc.metadata {
				if err != nil || len(page) != 1 || page[0].ID != oid || page[0].Length != 6 {
					t.Fatalf("list %v %v", page, err)
				}
			} else if !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("list %v", err)
			}
			if tc.grant == BucketRead|BucketAppend {
				if _, err := c.Append(ctx, oid, nil, client.AppendOptions{Compare: []byte("secret")}); err != nil {
					t.Fatalf("authorized comparison: %v", err)
				}
				if _, err := c.Append(ctx, oid, nil, client.AppendOptions{Compare: []byte("xxxxxx")}); !errors.Is(err, client.ErrPrecondition) {
					t.Fatalf("authorized mismatch: %v", err)
				}
			}
			if tc.grant != BucketAppend {
				return
			}
			if _, _, err = c.Get(ctx, oid); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("GET %v", err)
			}
			if _, _, err = c.GetRange(ctx, oid, 0, 1); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("GET_RANGE %v", err)
			}
			if _, err = c.Put(ctx, oid, []byte("overwrite"), client.PutOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("PUT %v", err)
			}
			if _, err = c.PutRange(ctx, oid, 0, []byte("x"), client.PutOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("PUT_RANGE %v", err)
			}
			if _, err = c.Trunc(ctx, oid, 0, client.TruncOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("TRUNC %v", err)
			}
			if _, err = c.CAS(ctx, oid, 0, []byte("secret"), []byte("change"), client.CASOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("CAS %v", err)
			}
			if err = c.Delete(ctx, oid, client.DeleteOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("DELETE %v", err)
			}
			// A conditional append must not expose a comparison oracle to a
			// producer which is forbidden from reading the existing bytes.
			for _, guess := range []string{"secret", "xxxxxx"} {
				if _, err := c.Append(ctx, oid, nil, client.AppendOptions{Compare: []byte(guess)}); !errors.Is(err, client.ErrUnauthorized) {
					t.Fatalf("append comparison %q exposed content: %v", guess, err)
				}
				if _, err := b.Append(ctx, principal{User: user}, volume.ObjectID(oid), nil, volume.Options{RequestID: volume.ID(client.NewRequestID()), Compare: []byte(guess)}); !errors.Is(err, ErrBucketForbidden) {
					t.Fatalf("uncached append comparison %q: %v", guess, err)
				}
			}
			zero := uint64(0)
			if _, err = c.Append(ctx, oid, nil, client.AppendOptions{ExpectedLength: &zero}); !errors.Is(err, client.ErrPrecondition) {
				t.Fatalf("nonempty guarded append %v", err)
			}
			if got, _, err := b.GetRange(ctx, userPrincipal(t, s), volume.ObjectID(oid), 0, 99); err != nil || string(got) != "secret" {
				t.Fatalf("content changed %q %v", got, err)
			}
			if _, err = c.Append(ctx, client.ObjectID{'e'}, nil, client.AppendOptions{Absent: true}); err != nil {
				t.Fatal(err)
			}
			if _, err = c.Append(ctx, client.ObjectID{'e'}, nil, client.AppendOptions{ExpectedLength: &zero}); err != nil {
				t.Fatalf("empty guarded append %v", err)
			}
			if err := b.Delete(ctx, userPrincipal(t, s), volume.ObjectID{'e'}, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
