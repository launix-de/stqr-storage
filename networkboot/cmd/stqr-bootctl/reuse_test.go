// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestReuseIdentityStableAndBoundToSecretImageMAC(t *testing.T) {
	secret := bytes.Repeat([]byte{0x42}, 32)
	u, b, p, err := reuseIdentity(secret, "ubuntu", "001122334455")
	if err != nil {
		t.Fatal(err)
	}
	u2, b2, p2, err := reuseIdentity(secret, "ubuntu", "001122334455")
	if err != nil || u != u2 || b != b2 || p != p2 {
		t.Fatal("identity is not stable")
	}
	for _, variant := range []struct {
		secret     []byte
		image, mac string
	}{
		{secret, "debian", "001122334455"},
		{secret, "ubuntu", "001122334466"},
		{bytes.Repeat([]byte{0x43}, 32), "ubuntu", "001122334455"},
	} {
		x, y, z, err := reuseIdentity(variant.secret, variant.image, variant.mac)
		if err != nil || x == u || y == b || z == p {
			t.Fatal("identity is not bound to all inputs")
		}
	}
	if _, _, _, err := reuseIdentity(secret, "ubuntu", "00:11:22:33:44:55"); err == nil {
		t.Fatal("noncanonical MAC accepted")
	}
}

func TestReuseSecretRequiresPrivateExactLength(t *testing.T) {
	file := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(file, bytes.Repeat([]byte{1}, 32), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readReuseSecret(file); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readReuseSecret(file); err == nil {
		t.Fatal("public secret accepted")
	}
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("short"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readReuseSecret(file); err == nil {
		t.Fatal("short secret accepted")
	}
}
