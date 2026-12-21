// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"net/http/httptest"
	"testing"
	"time"
)

func prefixTestUser(t *testing.T, s *Server, name string, quota int64) principal {
	t.Helper()
	m, id := createUserMessage(name, "prefix-password")
	if _, status := s.dispatchAs(m, nil, userPrincipal(t, s)); status != 201 {
		t.Fatal("create user", status)
	}
	e := client.Encoder{}
	e.ID(id)
	e.U64(uint64(quota))
	if raw, status := s.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatalf("setquota %d %x", status, raw)
	}
	u, err := s.findAccount(name)
	if err != nil {
		t.Fatal(err)
	}
	return principal{User: u}
}
func prefixCreateRequest(name string) client.Message {
	e := client.Encoder{}
	e.U16(1)
	e.ID(client.NewRequestID())
	e.Text(name)
	e.ID(client.ID(defaultPlacementGroup))
	e.U8(0)
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(0)
	return client.Message{Kind: client.Request, Opcode: client.BucketCreateInGroup, ID: client.NewRequestID(), Body: e.B}
}
func prefixCreate(t *testing.T, s *Server, p principal, name string) *Bucket {
	t.Helper()
	m := prefixCreateRequest(name)
	raw, status := s.dispatchAs(m, nil, p)
	if status != 201 {
		t.Fatalf("create %s %d %x", name, status, raw)
	}
	d := client.Decoder{B: m.Body}
	d.U16()
	id := d.ID()
	b, err := s.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestPrefixBucketCreateAuthorization(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "prefix-data", "hdd", 16<<20)
	alice := prefixTestUser(t, s, "alice", -1)
	for _, name := range []string{"bob-data", "ALICE-data", "alice", "alice.data", "аlice-data"} {
		if _, status := s.dispatchAs(prefixCreateRequest(name), nil, alice); status != 403 {
			t.Fatal(name, status)
		}
	}
	b := prefixCreate(t, s, alice, "alice-data")
	d := b.Describe()
	if d.PrefixOwnerID != alice.User.ID || len(d.Grants) != 1 || d.Grants[0].UserID != alice.User.ID || d.Grants[0].Permissions != BucketAllPermissions {
		t.Fatal(d)
	}
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.Text("alice-escape")
	if _, status := s.dispatchAs(userMessage(client.BucketRename, e), nil, alice); status != 403 {
		t.Fatal("create escalated to rename", status)
	}
	disabled := alice
	disabled.User.PasswordHash = "wrong"
	if _, status := s.dispatchAs(prefixCreateRequest("alice-stale"), nil, disabled); status != 403 {
		t.Fatal("stale credentials", status)
	}
	e = client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.ID(client.NewRequestID())
	e.U32(uint32(BucketAllPermissions))
	if _, status := s.dispatchAs(userMessage(client.BucketGrant, e), nil, alice); status != 403 {
		t.Fatal("create escalated to grant", status)
	}
	blocked := prefixTestUser(t, s, "blocked", 0)
	if _, status := s.dispatchAs(prefixCreateRequest("blocked-data"), nil, blocked); status != 403 {
		t.Fatal(status)
	}
}
func TestUserQuotaAggregateStandaloneAndRelease(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "prefix-data", "hdd", 32<<20)
	p := prefixTestUser(t, s, "quota", 10)
	a := prefixCreate(t, s, p, "quota-a")
	b := prefixCreate(t, s, p, "quota-b")
	ctx := context.Background()
	id := volume.ObjectID{1}
	if _, err := a.Put(ctx, p, id, []byte("123456"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, p, id, []byte("12345"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); !errors.Is(err, volume.ErrFull) {
		t.Fatal("aggregate overrun", err)
	}
	if _, err := b.Put(ctx, p, id, []byte("1234"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if err := a.Delete(ctx, p, id, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, p, id, []byte("1234567890"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("deleted bytes not released", err)
	}
	e := client.Encoder{}
	e.ID(client.ID(newVolumeID(p.User.ID)))
	e.U64(9)
	if _, status := s.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, s)); status != 507 {
		t.Fatal("lowered below use", status)
	}
	before := s.bucketSnapshots()
	e = client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.Text("admin-renamed")
	if _, status := s.dispatchAs(userMessage(client.BucketRename, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal(status)
	}
	if b.Describe().PrefixOwnerID != p.User.ID || len(s.bucketSnapshots()) != len(before) {
		t.Fatal("rename escaped creator quota")
	}
	if _, err := a.Put(ctx, p, id, []byte("x"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); !errors.Is(err, volume.ErrFull) {
		t.Fatal(err)
	}
}
func TestPrefixBucketSDKAndQuotaPermissions(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "prefix-data", "hdd", 16<<20)
	p := prefixTestUser(t, s, "sdk", -1)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx := context.Background()
	id, err := client.CreatePrefixBucket(ctx, host.URL, p.User.Name, "prefix-password", "sdk-transfer")
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(id))
	if err != nil || b.Describe().PrefixOwnerID != p.User.ID {
		t.Fatal(err)
	}
	if _, err = client.GetUserQuota(ctx, host.URL, p.User.Name, "prefix-password", client.ID(newVolumeID(p.User.ID))); err == nil {
		t.Fatal("ordinary user read quota administration")
	}
}

func TestEncryptedPrefixRequiresSealedOwnerGrant(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "prefix-data", "hdd", 16<<20)
	alice := prefixTestUser(t, s, "alice", -1)
	for _, tc := range []struct {
		encrypted bool
		key       string
	}{{true, ""}, {true, "invalid"}, {false, "invalid"}} {
		m := prefixCreateRequest("alice-invalid")
		e := client.Encoder{}
		e.Bool(tc.encrypted)
		if tc.key != "" {
			e.Text(tc.key)
		}
		m.Body = append(m.Body, e.B...)
		if _, status := s.dispatchAs(m, nil, alice); status != 400 {
			t.Fatalf("invalid owner grant returned %d", status)
		}
	}
}

func TestUserPrefixPlacement(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "data", "hdd", 16<<20)
	addTestVolume(t, s, "fast", "ssd", 16<<20)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.StorageStrategy = "ssd"
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	user := prefixTestUser(t, s, "alice", -1)
	id, err := parseID(user.User.ID)
	if err != nil {
		t.Fatal(err)
	}
	assign := func(pg volume.ID, want int) {
		t.Helper()
		e := client.Encoder{}
		e.ID(client.ID(id))
		e.U64(^uint64(0))
		e.ID(client.ID(pg))
		if _, status := s.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, s)); status != want {
			t.Fatalf("assign %s returned %d, want %d", pg, status, want)
		}
	}
	before := prefixCreate(t, s, user, "alice-before")
	assign(systemPlacementGroup, 400)
	assign(volume.ID(client.NewRequestID()), 409)
	assign(group, 200)
	e := client.Encoder{}
	e.U16(1)
	e.ID(client.ID(group))
	e.U64(1)
	_, status, _ := adminBucketMessage(t, s, placementGroupDelete, e.B)
	if status != 409 {
		t.Fatal("deleted assigned group", status)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx := context.Background()
	e = client.Encoder{}
	e.ID(client.ID(id))
	e.U64(^uint64(0))
	if _, status := s.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal(status)
	}
	for i, create := range []func(context.Context, string, string, string, string) (client.BucketID, error){client.CreatePrefixBucket, client.CreateEncryptedPrefixBucket} {
		name := "alice-files"
		if i == 1 {
			name = "alice-home"
		}
		bucket, err := create(ctx, host.URL, "alice", "prefix-password", name)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Bucket(volume.ID(bucket))
		if err != nil {
			t.Fatal(err)
		}
		d := b.Describe()
		if d.Policy.PlacementGroup != group.String() || d.Policy.StorageStrategy != "ssd" || d.PrefixOwnerID != user.User.ID {
			t.Fatal("wrong placement", d.Policy)
		}
	}
	assign(defaultPlacementGroup, 200)
	after := prefixCreate(t, s, user, "alice-after")
	for _, b := range []*Bucket{before, after} {
		if b.Describe().Policy.PlacementGroup != defaultPlacementGroup.String() {
			t.Fatal("unexpected placement", b.Describe().Policy)
		}
	}
}

func TestEncryptedPrefixPlacementAcrossCluster(t *testing.T) {
	a, b := startAutomaticDaemonPair(t)
	for _, node := range []*daemonTestNode{a, b} {
		addTestVolume(t, node.node, "data", "hdd", 16<<20)
	}
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	user := prefixTestUser(t, a.node, "pguser", -1)
	id, err := parseID(user.User.ID)
	if err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	e.ID(client.ID(id))
	e.U64(1 << 20)
	e.ID(client.ID(group))
	if _, status := a.node.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, a.node)); status != 200 {
		t.Fatal("assign", status)
	}
	entry := a
	if a.node.control.ledger.node == a.node.cowMembers()[0] {
		entry = b
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	bucket, err := client.CreateEncryptedPrefixBucket(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", "pguser-home")
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range []*daemonTestNode{a, b} {
		obj, err := node.node.Bucket(volume.ID(bucket))
		if err != nil {
			t.Fatal(err)
		}
		d := obj.Describe()
		if d.Policy.PlacementGroup != group.String() || !d.Encrypted || len(d.Grants) != 1 || d.Grants[0].UserID != user.User.ID || !validPackedBucketKey(d.Grants[0].PackedKey) {
			t.Fatal("owner grant or placement lost")
		}
	}
}
