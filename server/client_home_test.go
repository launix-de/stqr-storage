package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestClientHomeUsesAuthenticatedAccountAndGenericBucketLookup(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "home-sdk", "hdd", 16<<20)
	p := prefixTestUser(t, s, "homeuser", -1)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx := context.Background()
	request, _ := http.NewRequest(http.MethodGet, host.URL+"/api/session", nil)
	request.Header = testAuthHeaders(t, s, p.User.Name, "prefix-password")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var self map[string]any
	decodeErr := json.NewDecoder(response.Body).Decode(&self)
	response.Body.Close()
	if response.StatusCode != 200 || decodeErr != nil || len(self) != 3 || self["username"] != p.User.Name || self["id"] != p.User.ID || len(response.Cookies()) != 0 {
		t.Fatal("self account response", response.StatusCode, self, decodeErr)
	}
	request, _ = http.NewRequest(http.MethodPost, host.URL+"/api/session", nil)
	request.Header = testAuthHeaders(t, s, p.User.Name, "prefix-password")
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 403 {
		t.Fatal("ordinary account created admin session", response.StatusCode)
	}
	info, err := client.GetCurrentAccount(ctx, host.URL, p.User.Name, "prefix-password")
	if err != nil || info.Name != p.User.Name || info.PrefixQuota != -1 || info.ID.String() != p.User.ID {
		t.Fatalf("account: %+v %v", info, err)
	}
	if _, err := client.InspectBucket(ctx, host.URL, p.User.Name, "prefix-password", "homeuser-home", "fs"); !statusErrorCode(err, 404) {
		t.Fatal("missing bucket", err)
	}
	if _, err := client.CreatePrefixBucket(ctx, host.URL, p.User.Name, "prefix-password", "homeuser-home"); err != nil {
		t.Fatal(err)
	}
	bucket, err := client.InspectBucket(ctx, host.URL, p.User.Name, "prefix-password", "homeuser-home", "fs")
	if err != nil || bucket.ID == (client.BucketID{}) || bucket.PrefixOwner != info.ID {
		t.Fatalf("home: %+v %v", info, err)
	}
	conn, err := client.DialBucket(ctx, host.URL, p.User.Name, "prefix-password", "homeuser-home", "fs")
	if err != nil || conn.BucketID() != bucket.ID {
		t.Fatal("home connection", err)
	}
	if access, err := conn.BucketAccess(ctx); err != nil || access != client.BucketAccessReadWrite {
		t.Fatal("home permissions", access, err)
	}
	conn.Close()
	if _, err := client.GetCurrentAccount(ctx, host.URL, p.User.Name, "wrong-password"); err == nil {
		t.Fatal("wrong password returned home")
	}
	zero := prefixTestUser(t, s, "zero", 0)
	account, err := client.GetCurrentAccount(ctx, host.URL, zero.User.Name, "prefix-password")
	if err != nil || account.PrefixQuota != 0 {
		t.Fatal("zero quota hidden", account, err)
	}
	b, _ := createProtocolBucket(t, s, "foreign-home")
	foreign := prefixTestUser(t, s, "foreign", 1)
	d := b.Describe()
	d.Grants = []BucketGrant{{UserID: foreign.User.ID, Permissions: BucketAllPermissions}}
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	foreignAccount, err := client.GetCurrentAccount(ctx, host.URL, foreign.User.Name, "prefix-password")
	if err != nil {
		t.Fatal(err)
	}
	foreignBucket, err := client.InspectBucket(ctx, host.URL, foreign.User.Name, "prefix-password", "foreign-home", "fs")
	if err != nil || foreignBucket.PrefixOwner == foreignAccount.ID {
		t.Fatal("foreign bucket reported as owned", foreignBucket, err)
	}
}

func statusErrorCode(err error, status int) bool {
	var result *client.StatusError
	return errors.As(err, &result) && result.Status == status
}
