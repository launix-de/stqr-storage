package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestUserSelfHomeNeverEnumeratesOrAdoptsForeignBucket(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "home-test", "hdd", 16<<20)
	alice := prefixTestUser(t, s, "alice", -1)
	bob := prefixTestUser(t, s, "bob", 0)
	alice.User, alice.referenceAuth, _ = s.findAccountWithReferenceStamp("alice")
	bob.User, bob.referenceAuth, _ = s.findAccountWithReferenceStamp("bob")
	request := client.Message{Kind: client.Request, Opcode: client.UserSelfGet, ID: client.NewRequestID()}
	if _, status := s.dispatchAs(request, nil, bob); status != 403 {
		t.Fatalf("quota-zero login: %d", status)
	}
	if raw, status := s.dispatchAs(request, nil, alice); status != 200 {
		t.Fatalf("self lookup: %d %x", status, raw)
	}
	bucket := prefixCreate(t, s, alice, "alice-home")
	raw, err := s.userSelf(request, alice)
	if err != nil {
		t.Fatal(err)
	}
	d := client.Decoder{B: raw}
	if d.ID().String() != alice.User.ID || d.Text() != "alice" || int64(d.U64()) != -1 || !d.Bool() || d.ID() != client.ID(bucket.ID()) || d.Done() != nil {
		t.Fatal("wrong authenticated home identity")
	}
	_, _ = createProtocolBucket(t, s, "charlie-home")
	charlie := prefixTestUser(t, s, "charlie", 1)
	charlie.User, charlie.referenceAuth, _ = s.findAccountWithReferenceStamp("charlie")
	if _, status := s.dispatchAs(request, nil, charlie); status != 403 {
		t.Fatalf("foreign home adopted: %d", status)
	}
}

func TestUserSelfHomeThroughAuthenticatedClient(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "home-sdk", "hdd", 16<<20)
	p := prefixTestUser(t, s, "homeuser", -1)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx := context.Background()
	info, err := client.GetSelfHome(ctx, host.URL, p.User.Name, "prefix-password")
	if err != nil || info.Exists || info.Name != p.User.Name || info.Quota != -1 {
		t.Fatalf("self: %+v %v", info, err)
	}
	if _, err := client.CreatePrefixBucket(ctx, host.URL, p.User.Name, "prefix-password", "homeuser-home"); err != nil {
		t.Fatal(err)
	}
	info, err = client.GetSelfHome(ctx, host.URL, p.User.Name, "prefix-password")
	if err != nil || !info.Exists || info.Bucket == (client.BucketID{}) {
		t.Fatalf("home: %+v %v", info, err)
	}
	if _, err := client.GetSelfHome(ctx, host.URL, p.User.Name, "wrong-password"); err == nil {
		t.Fatal("wrong password returned home")
	}
}
