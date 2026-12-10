package client

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
)

// Test wire peers share a synthetic challenge issuer. Real server tests cover
// nonce freshness and signature verification separately.
func newSignedTestServer(next http.Handler) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/auth/challenge" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]string{
				"salt":  "000102030405060708090a0b0c0d0e0f",
				"nonce": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			})
			return
		}
		next.ServeHTTP(w, r)
	}))
}

func validTestAuthorization(r *http.Request, username, password string) bool {
	const nonce = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "STQR "), ":")
	if len(parts) != 3 || parts[0] != username || parts[1] != nonce {
		return false
	}
	signature, err := hex.DecodeString(parts[2])
	if err != nil {
		return false
	}
	private, _, err := DeriveCredential(password, [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	return err == nil && ed25519.Verify(private.Public().(ed25519.PublicKey), ChallengeMessage(username, nonce), signature)
}
