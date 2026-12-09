// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"golang.org/x/crypto/bcrypt"
)

func TestPublicCredentialChallengeAndLegacyRejection(t *testing.T) {
	s := testServer(t)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	admin := userPrincipal(t, s)
	create := func(name, credential string) {
		e := client.Encoder{}
		e.ID(client.NewRequestID())
		e.Text(name)
		e.U8(0)
		e.Bool(false)
		e.Text(credential)
		if _, status := s.dispatchAs(userMessage(client.UserCreate, e), nil, admin); status != 201 {
			t.Fatalf("create %s: %d", name, status)
		}
	}
	publicKey, err := client.NewPublicCredential("secret-password")
	if err != nil {
		t.Fatal(err)
	}
	create("public-user", publicKey)
	u, err := s.findAccount("public-user")
	if err != nil || u.PasswordHash != "" || u.PublicKey != publicKey {
		t.Fatalf("public record: %+v %v", u, err)
	}
	header, err := client.AuthenticationHeaders(context.Background(), host.URL, "public-user", "secret-password")
	if err != nil || !strings.HasPrefix(header.Get("Authorization"), "STQR ") || header.Get("X-STQR-Public-Key") != "" {
		t.Fatalf("public proof: %v %v", header, err)
	}
	second, err := client.AuthenticationHeaders(context.Background(), host.URL, "public-user", "secret-password")
	if err != nil || second.Get("Authorization") == header.Get("Authorization") {
		t.Fatal("challenge reused across authentication requests", err)
	}
	request := func(h http.Header) int {
		r := httptest.NewRequest("GET", "http://stqr.test/api/session", nil)
		r.RemoteAddr = "127.0.0.1:1234"
		r.Header = h.Clone()
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w.Code
	}
	if got := request(header); got != 200 {
		t.Fatalf("valid proof: %d", got)
	}
	if got := request(header); got != 401 {
		t.Fatalf("replayed proof: %d", got)
	}
	if got := request(second); got != 200 {
		t.Fatalf("independent challenge: %d", got)
	}
	wrong, err := client.AuthenticationHeaders(context.Background(), host.URL, "public-user", "wrong-password")
	if err != nil {
		t.Fatal(err)
	}
	if got := request(wrong); got != 401 {
		t.Fatalf("wrong password: %d", got)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte("old-password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	var image accountsImage
	if err := s.readBlob("accounts", &image); err != nil {
		t.Fatal(err)
	}
	image.Users = append(image.Users, account{ID: newID(), Name: "legacy-user", Role: "USER", PasswordHash: string(hash)})
	if err := s.writeBlob("accounts", image); err != nil {
		t.Fatal(err)
	}
	if _, err := client.AuthenticationHeaders(context.Background(), host.URL, "legacy-user", "old-password"); err == nil {
		t.Fatal("legacy account obtained proof")
	}
	u, err = s.findAccount("legacy-user")
	if err != nil || u.PasswordHash == "" || u.PublicKey != "" {
		t.Fatalf("legacy record was changed: %+v %v", u, err)
	}
}
