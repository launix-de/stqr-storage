package main

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

// Test-only issuer for protocol fixtures that do not run a real STQR server.
func testChallenge(t *testing.T, w http.ResponseWriter, r *http.Request, username, password string) bool {
	t.Helper()
	const salt = "000102030405060708090a0b0c0d0e0f"
	const nonce = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if r.URL.Path == "/api/auth/challenge" {
		if r.URL.Query().Get("username") != username {
			t.Error("wrong challenge user")
		}
		json.NewEncoder(w).Encode(map[string]string{"salt": salt, "nonce": nonce})
		return true
	}
	parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "STQR "), ":")
	if len(parts) != 3 || parts[0] != username || parts[1] != nonce {
		t.Error("missing signed authorization")
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	signature, err := hex.DecodeString(parts[2])
	if err != nil {
		t.Error(err)
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	private, _, err := client.DeriveCredential(password, [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	if err != nil || !ed25519.Verify(private.Public().(ed25519.PublicKey), client.ChallengeMessage(username, nonce), signature) {
		t.Error("invalid signed authorization", err)
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	return false
}
