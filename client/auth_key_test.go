// SPDX-License-Identifier: GPL-3.0-only
package client

import "testing"

func TestPublicCredentialMatchesBrowserDerivation(t *testing.T) {
	salt := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	_, got, err := DeriveCredential("secret-password", salt)
	if err != nil {
		t.Fatal(err)
	}
	want := "stqr-pk1:000102030405060708090a0b0c0d0e0f:93ce7689471b47de075acc18ea9e6660f766770bb23701ed3cf0600a7600358d:4a284d1b239d41d1393b5b48c6e5b1302eb96bbd5055e88ae22455d745169523"
	if got != want {
		t.Fatalf("Go/browser key mismatch: %s", got)
	}
	if _, err := ParsePublicCredential(got); err != nil {
		t.Fatal(err)
	}
	if _, err := ParsePublicCredential(got[:len(got)-2]); err == nil {
		t.Fatal("truncated credential accepted")
	}
	sealed, err := SealForCredential(got, []byte("private data"))
	if err != nil { t.Fatal(err) }
	plain, err := OpenCredential("secret-password", got, sealed)
	if err != nil || string(plain) != "private data" { t.Fatalf("decrypt: %q %v", plain, err) }
	if _, err := OpenCredential("wrong-password", got, sealed); err == nil { t.Fatal("wrong password decrypted") }
	sealed[len(sealed)-1] ^= 1
	if _, err := OpenCredential("secret-password", got, sealed); err == nil { t.Fatal("tampered ciphertext decrypted") }
}
