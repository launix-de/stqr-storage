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

func encryptedBucketFixture(t *testing.T) (*Server, client.ID, func(client.ID, uint32), func(client.ID) *client.Client) {
	t.Helper()
	s := startDaemonTestNode(t, t.TempDir()+"/encrypted.yaml", nil, true).node
	addTestVolume(t, s, "encrypted-isolation", "hdd", 32<<20)
	user := bucketProtocolUser(t, s)
	uid, _ := parseID(user.ID)
	draft := newTestBucket(t, "encrypted-original")
	create := client.Encoder{B: bucketPolicyBody(t, draft)}
	create.Bool(true)
	if _, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B); status != 201 {
		t.Fatal("create", status)
	}
	src := client.ID(draft.ID())
	packed, err := client.SealForCredential(user.PublicKey, bytes.Repeat([]byte{17}, 32))
	if err != nil {
		t.Fatal(err)
	}
	grant := func(id client.ID, permissions uint32) {
		t.Helper()
		e := client.Encoder{}
		e.ID(id)
		e.ID(client.ID(uid))
		e.U32(permissions)
		e.Text(hex.EncodeToString(packed))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, e.B); status != 200 {
			t.Fatal("grant", id, status)
		}
	}
	grant(src, uint32(BucketAllPermissions))
	host := httptest.NewServer(s.Handler())
	t.Cleanup(host.Close)
	ctx := t.Context()
	dial := func(id client.ID) *client.Client {
		t.Helper()
		c, err := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", id, "fs")
		if err != nil {
			t.Fatal("dial", id, err)
		}
		return c
	}
	return s, src, grant, dial
}

func TestEncryptedRangeAcrossFrames(t *testing.T) {
	_, src, _, dial := encryptedBucketFixture(t)
	c := dial(src)
	defer c.Close()
	ctx, id := t.Context(), client.ObjectID{17}
	old := bytes.Repeat([]byte{9}, 2<<20)
	if _, err := c.Put(ctx, id, old, client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(old)
	for _, n := range []int{1 << 20, 1<<20 + 11, 2 << 20} {
		start := 4095
		end := start + n
		data := bytes.Repeat([]byte{byte(n % 251)}, n)
		length := uint64(len(want))
		if _, err := c.PutRangeFrom(ctx, id, uint64(start), bytes.NewReader(data), uint64(n), client.PutOptions{ExpectedLength: &length, CompareOffset: 0, Compare: []byte{9}}); err != nil {
			t.Fatal(n, err)
		}
		if end > len(want) {
			want = append(want, make([]byte, end-len(want))...)
		}
		copy(want[start:end], data)
		if got, _, err := c.Get(ctx, id); err != nil || !bytes.Equal(got, want) {
			t.Fatal(n, "range upload", err)
		}
		data[n-1]++
		if _, err := c.CAS(ctx, id, uint64(start), data, old[:n], client.CASOptions{}); !errors.Is(err, client.ErrPrecondition) {
			t.Fatal(n, "CAS mismatch", err)
		}
		if _, err := c.CAS(ctx, id, uint64(start), want[start:end], old[:n], client.CASOptions{}); err != nil {
			t.Fatal(n, "CAS", err)
		}
		copy(want[start:end], old[:n])
		if got, _, err := c.Get(ctx, id); err != nil || !bytes.Equal(got, want) {
			t.Fatal(n, "CAS data", err)
		}
	}
}

func TestEncryptedBucketCOWIsolation(t *testing.T) {
	s, src, grant, dial := encryptedBucketFixture(t)
	target, _ := createProtocolBucket(t, s, "encrypted-child")
	dst := client.ID(target.ID())
	ctx := t.Context()
	put := func(c *client.Client, id byte, data []byte) {
		t.Helper()
		if _, err := c.Put(ctx, client.ObjectID{id}, data, client.PutOptions{}); err != nil {
			t.Fatal("put", c.BucketID(), id, err)
		}
	}
	original := bytes.Repeat([]byte("original"), 9000)
	untouched := []byte("inherited")
	a := dial(src)
	put(a, 1, original)
	put(a, 2, untouched)
	put(a, 3, original)
	a.Close()
	req := client.Encoder{}
	req.ID(src)
	req.ID(dst)
	if _, err := s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: req.B}, userPrincipal(t, s)); err != nil {
		t.Fatal("clone", err)
	}
	child := dial(dst)
	put(child, 1, []byte("child edit"))
	child.Close()
	grant(dst, uint32(BucketRead))
	a = dial(src)
	put(a, 3, []byte("parent edit"))
	a.Close()
	check := func(id client.ID, want ...[]byte) {
		t.Helper()
		c := dial(id)
		defer c.Close()
		if id == dst {
			if _, err := c.Put(ctx, client.ObjectID{1}, []byte("denied"), client.PutOptions{}); !errors.Is(err, client.ErrUnauthorized) {
				t.Fatalf("expected read-only clone to deny write, got %v", err)
			}
		}
		for i, value := range want {
			got, _, err := c.Get(ctx, client.ObjectID{byte(i + 1)})
			if err != nil || !bytes.Equal(got, value) {
				t.Fatalf("bucket %v object %d got %d bytes want %d: %v", id, i+1, len(got), len(value), err)
			}
		}
	}
	check(src, original, untouched, []byte("parent edit"))
	check(dst, []byte("child edit"), untouched, original)
}

func TestEncryptedBucketRenamePreservesAccessAndRangedSnapshots(t *testing.T) {
	s, src, _, dial := encryptedBucketFixture(t)
	ctx, id := t.Context(), client.ObjectID{17}
	c := dial(src)
	defer c.Close()
	if _, err := c.Put(ctx, id, []byte("ABCDE"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	b, err := s.buckets.Lookup(volume.ID(src))
	if err != nil {
		t.Fatal(err)
	}
	d := b.Describe()
	d.Name = "encrypted-renamed"
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	fresh := dial(src)
	defer fresh.Close()
	for _, read := range []*client.Client{c, fresh} {
		if data, _, err := read.Get(ctx, id); err != nil || string(data) != "ABCDE" {
			t.Fatal("read after rename", err)
		}
	}
	for _, subscribe := range []func(context.Context, client.ObjectID, client.SubscribeOptions) (*client.Subscription, error){fresh.Subscribe, fresh.Invalidate} {
		sub, err := subscribe(ctx, id, client.SubscribeOptions{Ranged: true, Offset: 1, Length: 2})
		if err != nil {
			t.Fatal(err)
		}
		data, info, _, err := sub.Snapshot()
		if err != nil || string(data) != "BC" || info.Length != 5 {
			t.Fatal("ranged snapshot", string(data), info.Length, err)
		}
		if err := sub.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
