// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestUserHomeUsesPrefixQuotaAndOwnedBucket(t *testing.T) {
	admin, _, _ := imageTestNode(t)
	ctx := context.Background()
	create := func(name string) client.ID {
		t.Helper()
		id := client.NewRequestID()
		e := client.Encoder{}
		e.ID(id)
		e.Text(name)
		e.U8(0)
		e.Bool(false)
		public, err := client.NewPublicCredential("password")
		if err != nil {
			t.Fatal(err)
		}
		e.Text(public)
		if _, err := control(ctx, admin, client.UserCreate, e.B); err != nil {
			t.Fatal(err)
		}
		return id
	}
	zeroID := create("zero")
	zero := config{URI: admin.URI, Username: "zero", Password: "password"}
	if _, err := userHome(ctx, zero, "zero", true); !homeStatus(err, http.StatusForbidden) {
		t.Fatal("zero quota accepted", zeroID, err)
	}
	aliceID := create("alice")
	if err := client.SetUserQuota(ctx, admin.URI, admin.Username, admin.Password, aliceID, 1<<20, client.NewRequestID()); err != nil {
		t.Fatal(err)
	}
	alice := config{URI: admin.URI, Username: "alice", Password: "password"}
	home, err := userHome(ctx, alice, "alice", false)
	if err != nil || home["id"] != aliceID.String() || home["name"] != "alice" || home["bucket"] == "" {
		t.Fatal("first home login", home, err)
	}
	again, err := userHome(ctx, alice, "alice", true)
	if err != nil || again["bucket"] != home["bucket"] {
		t.Fatal("existing home login", again, err)
	}
	bobID := create("bob")
	if err := client.SetUserQuota(ctx, admin.URI, admin.Username, admin.Password, bobID, 1<<20, client.NewRequestID()); err != nil {
		t.Fatal(err)
	}
	bob := config{URI: admin.URI, Username: "bob", Password: "password"}
	first, err := userHome(ctx, bob, "bob", true)
	if err != nil {
		t.Fatal(err)
	}
	id := client.ObjectID{17}
	writer, err := client.DialBucket(ctx, bob.URI, bob.Username, bob.Password, "bob-home", "fs")
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.Put(ctx, id, []byte("home data"), client.PutOptions{})
	writer.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{false, true} {
		next, err := userHome(ctx, bob, "bob", enabled)
		if err != nil || next["bucket"] != first["bucket"] {
			t.Fatal("encrypted home reuse", next, err)
		}
	}
	for _, u := range []config{alice, bob} {
		conn, err := client.DialBucket(ctx, u.URI, u.Username, u.Password, u.Username+"-home", "fs")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if u.Username == "bob" {
			data, _, err := conn.Get(ctx, id)
			if err != nil || string(data) != "home data" {
				t.Fatal("encrypted home readback", err)
			}
		}
		if conn.Encrypted() != (u.Username == "bob") {
			t.Fatal("wrong encryption", u.Username)
		}
	}
	if _, err := userHome(ctx, alice, "zero", true); err == nil {
		t.Fatal("cross-user login accepted")
	}
}

func homeStatus(err error, status int) bool {
	var result *client.StatusError
	return errors.As(err, &result) && result.Status == status
}

func TestUserHomeRejectsForeignBucketEvenWithSuccessfulLookup(t *testing.T) {
	account := client.ID{1}
	foreign := client.ID{2}
	bucket := client.ID{3}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, "alice", "password") {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/session":
			w.Write([]byte(`{"username":"alice","id":"` + account.String() + `","prefix_quota":1024}`))
		case "/api/bucket-connect":
			if r.Header.Get(client.BucketHeader) != "alice-home" || r.Header.Get(client.FormatHeader) != "fs" {
				t.Error("wrong bucket selector")
			}
			w.Write([]byte(`{"bucket":"` + bucket.String() + `","prefix_owner":"` + foreign.String() + `"}`))
		default:
			t.Error("unexpected request", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer host.Close()
	if _, err := userHome(context.Background(), config{URI: host.URL, Username: "alice", Password: "password"}, "alice", true); !homeStatus(err, 403) {
		t.Fatal("foreign bucket accepted", err)
	}
}

func TestHomeLookupRetriesOnlyTemporaryStorageFailure(t *testing.T) {
	var calls atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, "alice", "password") {
			return
		}
		if r.URL.Path != "/api/bucket-connect" {
			t.Error("unexpected operation", r.URL.Path)
		}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(503)
		case 2:
			w.Write([]byte(`{"bucket":"01000000000000000000000000000000"}`))
		case 3:
			w.WriteHeader(403)
		default:
			w.WriteHeader(503)
		}
	}))
	defer host.Close()
	cfg := config{URI: host.URL, Username: "alice", Password: "password"}
	if _, err := inspectHome(context.Background(), cfg, "alice-home"); err != nil || calls.Load() != 2 {
		t.Fatal("temporary error did not recover", err)
	}
	if _, err := inspectHome(context.Background(), cfg, "alice-home"); !homeStatus(err, 403) || calls.Load() != 3 {
		t.Fatal("permission denial retried", err)
	}
	if _, err := inspectHome(context.Background(), cfg, "alice-home"); !errors.Is(err, errStorageUnavailable) || calls.Load() != 7 {
		t.Fatal("persistent outage not reported", err)
	}
}
