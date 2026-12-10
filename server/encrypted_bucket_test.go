// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func testPackedBucketKey() string { return "01" + strings.Repeat("00", 92) }

func TestEncryptedBucketCatalogAndImmutableMode(t *testing.T) {
	c, _ := testBucketCatalog(t)
	if err := c.Initialize(); err != nil {
		t.Fatal(err)
	}
	d := newTestBucket(t, "secret").Describe()
	d.Encrypted = true
	b, err := c.Save(d, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Describe(); got.Schema != 4 || !got.Encrypted {
		t.Fatal(got)
	}
	d = b.Describe()
	d.Grants = []BucketGrant{{UserID: (volume.ID{7}).String(), Permissions: BucketRead | BucketWrite, PackedKey: testPackedBucketKey()}}
	b, err = c.Save(d, d.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.Lookup(b.ID()); err != nil || got.Describe().Grants[0].PackedKey != testPackedBucketKey() {
		t.Fatal(got, err)
	}
	d = b.Describe()
	d.Encrypted = false
	if _, err := c.Save(d, d.Revision); !errors.Is(err, ErrBucketInvalid) {
		t.Fatal("encryption mode changed", err)
	}
	d = b.Describe()
	d.Grants = nil
	if _, err := c.Save(d, d.Revision); !errors.Is(err, ErrBucketInvalid) {
		t.Fatal("last key removed", err)
	}
}

func TestEncryptedBucketGrantAndCallerInfo(t *testing.T) {
	s := testServer(t)
	user := bucketProtocolUser(t, s)
	draft := newTestBucket(t, "encrypted")
	create := client.Encoder{B: bucketPolicyBody(t, draft)}
	create.Bool(true)
	_, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B)
	if status != 201 {
		t.Fatal("create status", status)
	}
	b, err := s.Bucket(draft.ID())
	if err != nil || !b.Describe().Encrypted {
		t.Fatal(err, b)
	}
	s3 := httptest.NewRecorder()
	s3Request := httptest.NewRequest(http.MethodGet, "http://localhost/s3/encrypted/object", nil)
	s3Request.RemoteAddr = "127.0.0.1:12345"
	s.Handler().ServeHTTP(s3, s3Request)
	if s3.Code != http.StatusNotImplemented {
		t.Fatal("S3 did not refuse encrypted bucket", s3.Code)
	}
	uid, _ := parseID(user.ID)
	grant := client.Encoder{}
	grant.ID(client.ID(b.ID()))
	grant.ID(client.ID(uid))
	grant.U32(uint32(BucketRead | BucketAppend))
	invalid := client.Encoder{B: append([]byte(nil), grant.B...)}
	invalid.Text("not-a-sealed-key")
	if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, invalid.B); status != 400 {
		t.Fatal("invalid packed grant accepted", status)
	}
	bucketKey := []byte("0123456789abcdef0123456789abcdef")
	packed, err := client.SealForCredential(user.PublicKey, bucketKey)
	if err != nil {
		t.Fatal(err)
	}
	grant.Text(hex.EncodeToString(packed))
	_, status, _ = adminBucketMessage(t, s, client.BucketGrant, grant.B)
	if status != 200 {
		t.Fatal("grant status", status)
	}
	result, err := s.bucketInfo(bucketInfoRequest("encrypted"), principal{User: user})
	if err != nil {
		t.Fatal(err)
	}
	dec := client.Decoder{B: result}
	dec.ID()
	dec.U64()
	dec.Text()
	dec.U8()
	dec.U8()
	dec.U8()
	dec.U8()
	dec.U16()
	dec.U16()
	dec.U16()
	dec.Bool()
	dec.U16()
	dec.U64()
	dec.U8()
	dec.U64()
	dec.Bool()
	dec.U64()
	dec.U32()
	dec.U32()
	if !dec.Bool() || dec.Text() != hex.EncodeToString(packed) || dec.Text() != user.PublicKey || dec.Done() != nil {
		t.Fatal("caller info missing wrapped key", dec.Err)
	}
	changed, err := client.NewPublicCredential("changed-while-granted")
	if err != nil {
		t.Fatal(err)
	}
	rewrapped, err := client.SealForCredential(changed, bucketKey)
	if err != nil {
		t.Fatal(err)
	}
	regrant := client.Encoder{}
	regrant.ID(client.ID(b.ID()))
	regrant.ID(client.ID(uid))
	regrant.U32(uint32(BucketRead | BucketAppend))
	regrant.Text(hex.EncodeToString(rewrapped))
	_, status, _ = adminBucketMessage(t, s, client.BucketGrant, regrant.B)
	if status != 200 {
		t.Fatal("client-side rewrap grant status", status)
	}
	change := client.Encoder{}
	change.ID(client.ID(uid))
	change.Text(changed)
	if _, status := s.dispatchAs(userMessage(client.UserSetPassword, change), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal("credential change after client-side rewrap", status)
	}
	updated, err := s.Bucket(b.ID())
	if err != nil || len(updated.Describe().Grants) != 1 || updated.Describe().Grants[0].PackedKey != hex.EncodeToString(rewrapped) {
		t.Fatal("password change lost encrypted grant", err)
	}
	plain, err := client.OpenCredential("changed-while-granted", changed, rewrapped)
	if err != nil || !bytes.Equal(plain, bucketKey) {
		t.Fatal("new password cannot open rewrapped grant", err)
	}
	revoke := client.Encoder{}
	revoke.ID(client.ID(b.ID()))
	revoke.ID(client.ID(uid))
	_, status, _ = adminBucketMessage(t, s, client.BucketRevoke, revoke.B)
	if status != 409 {
		t.Fatal("last grant revoke status", status)
	}
}

func TestEncryptedBucketRejectAppendOnlyGrant(t *testing.T) {
	s := testServer(t)
	user := bucketProtocolUser(t, s)
	draft := newTestBucket(t, "encrypted-append")
	create := client.Encoder{B: bucketPolicyBody(t, draft)}
	create.Bool(true)
	_, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B)
	if status != 201 {
		t.Fatal(status)
	}
	uid, _ := parseID(user.ID)
	grant := client.Encoder{}
	grant.ID(client.ID(draft.ID()))
	grant.ID(client.ID(uid))
	grant.U32(uint32(BucketAppend))
	grant.Text(testPackedBucketKey())
	_, status, _ = adminBucketMessage(t, s, client.BucketGrant, grant.B)
	if status != 400 {
		t.Fatal("append-only encrypted grant accepted", status)
	}
}

func TestEncryptedBucketCOWSharesPackedKey(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "encrypted-cow", "hdd", 32<<20)
	user := bucketProtocolUser(t, s)
	draft := newTestBucket(t, "encrypted-source")
	create := client.Encoder{B: bucketPolicyBody(t, draft)}
	create.Bool(true)
	_, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B)
	if status != 201 {
		t.Fatal(status)
	}
	src, _ := s.Bucket(draft.ID())
	uid, _ := parseID(user.ID)
	grant := client.Encoder{}
	grant.ID(client.ID(src.ID()))
	grant.ID(client.ID(uid))
	grant.U32(uint32(BucketRead | BucketWrite))
	grant.Text(testPackedBucketKey())
	_, status, _ = adminBucketMessage(t, s, client.BucketGrant, grant.B)
	if status != 200 {
		t.Fatal(status)
	}
	dst, _ := createProtocolBucket(t, s, "encrypted-copy")
	request := client.Encoder{}
	request.ID(client.ID(src.ID()))
	request.ID(client.ID(dst.ID()))
	if _, err := s.executeBucketCopy(context.Background(), client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: request.B}, userPrincipal(t, s)); err != nil {
		t.Fatal(err)
	}
	copy := dst.Describe()
	if !copy.Encrypted || copy.Schema != 4 || len(copy.Grants) != 1 || copy.Grants[0].UserID != user.ID || copy.Grants[0].PackedKey != testPackedBucketKey() {
		t.Fatal("COW destination did not inherit encrypted grants", copy)
	}
}
