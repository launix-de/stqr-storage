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

// The access model has levels, not independent READ/WRITE flags: WRITE always
// implies READ. Stored grant bits are unchanged, so legacy write-only grants
// need no migration; APPEND-only grants still never read.
func TestBucketWriteGrantImpliesRead(t *testing.T) {
	s, b, user := s3TestSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	oid := volume.ObjectID{7}
	if _, err := b.Put(ctx, userPrincipal(t, s), oid, []byte("payload"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	uid, _ := parseID(user.ID)
	grant := func(permissions BucketPermissions) {
		t.Helper()
		e := client.Encoder{}
		e.ID(client.ID(b.ID()))
		e.ID(client.ID(uid))
		e.U32(uint32(permissions))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, e.B); status != 200 {
			t.Fatal(status)
		}
	}
	// New grants are stored normalized and reported as such.
	grant(BucketWrite)
	if g := b.Describe().Grants; len(g) != 1 || g[0].Permissions != BucketRead|BucketWrite {
		t.Fatalf("stored grant %+v", g)
	}
	// A legacy stored write-only grant is effective as READ+WRITE.
	d := b.Describe()
	d.Grants = []BucketGrant{{UserID: user.ID, Permissions: BucketWrite}}
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	c, err := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", client.BucketID(b.ID()), "s3")
	if err != nil {
		t.Fatal(err)
	}
	if access, err := c.BucketAccess(ctx); err != nil || access != client.BucketPermissionRead|client.BucketPermissionWrite {
		t.Fatal("effective access", access, err)
	}
	if data, _, err := c.Get(ctx, client.ObjectID(oid)); err != nil || string(data) != "payload" {
		t.Fatal("write grant cannot read", err)
	}
	c.Close()
	// Append-only (e.g. log writers) appends but never reads.
	grant(BucketPermissions(client.BucketAccessAppendOnly))
	c, err = client.Dial(ctx, host.URL, user.Name, "bucket-test-password", client.BucketID(b.ID()), "s3")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, _, err := c.Get(ctx, client.ObjectID(oid)); !errors.Is(err, client.ErrUnauthorized) {
		t.Fatal("append-only read", err)
	}
	if _, err := c.Append(ctx, client.ObjectID(oid), []byte(" log"), client.AppendOptions{}); err != nil {
		t.Fatal("append-only append", err)
	}
	if _, err := c.Put(ctx, client.ObjectID(oid), []byte("overwrite"), client.PutOptions{}); !errors.Is(err, client.ErrUnauthorized) {
		t.Fatal("append-only overwrite", err)
	}
}
