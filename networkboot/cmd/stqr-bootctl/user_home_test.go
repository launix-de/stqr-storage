// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
		e.Text("password")
		if _, err := control(ctx, admin, client.UserCreate, e.B); err != nil {
			t.Fatal(err)
		}
		return id
	}
	zeroID := create("zero")
	zero := config{URI: admin.URI, Username: "zero", Password: "password"}
	if _, err := userHome(ctx, zero, "zero"); !homeStatus(err, http.StatusForbidden) {
		t.Fatal("zero quota accepted", zeroID, err)
	}
	aliceID := create("alice")
	if err := client.SetUserQuota(ctx, admin.URI, admin.Username, admin.Password, aliceID, 1<<20, client.NewRequestID()); err != nil {
		t.Fatal(err)
	}
	alice := config{URI: admin.URI, Username: "alice", Password: "password"}
	home, err := userHome(ctx, alice, "alice")
	if err != nil || home["id"] != aliceID.String() || home["name"] != "alice" || home["bucket"] == "" {
		t.Fatal("first home login", home, err)
	}
	again, err := userHome(ctx, alice, "alice")
	if err != nil || again["bucket"] != home["bucket"] {
		t.Fatal("existing home login", again, err)
	}
	if _, err := userHome(ctx, alice, "zero"); err == nil {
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
		name, password, ok := r.BasicAuth()
		if !ok || name != "alice" || password != "password" {
			t.Error("wrong credentials")
			w.WriteHeader(401)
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
	if _, err := userHome(context.Background(), config{URI: host.URL, Username: "alice", Password: "password"}, "alice"); !homeStatus(err, 403) {
		t.Fatal("foreign bucket accepted", err)
	}
}
