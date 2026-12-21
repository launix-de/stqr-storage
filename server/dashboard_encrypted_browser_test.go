// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestEncryptedBucketBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	s := storageTestServer(t)
	addTestVolume(t, s, "encrypted-browser", "hdd", 96<<20)
	first := bucketProtocolUser(t, s)
	_, secondPublic, err := client.DeriveCredential("second-bucket-password", [16]byte{16, 14, 12, 10, 8, 6, 4, 2, 15, 13, 11, 9, 7, 5, 3, 1})
	if err != nil {
		t.Fatal(err)
	}
	second := account{ID: newID(), Name: "second-bucket-user", Role: "USER", PublicKey: secondPublic}
	var image accountsImage
	if err := s.readBlob("accounts", &image); err != nil {
		t.Fatal(err)
	}
	image.Users = append(image.Users, second)
	if err := s.writeBlob("accounts", image); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	admin := s.cfg.Auth.BootstrapAdmin
	input, err := json.Marshal(map[string]string{
		"url":            host.URL,
		"username":       admin.Username,
		"password":       admin.Password,
		"bucketName":     "encrypted-browser-bucket",
		"firstUser":      first.Name,
		"firstUserID":    first.ID,
		"firstPassword":  "bucket-test-password",
		"secondUser":     second.Name,
		"secondUserID":   second.ID,
		"secondPassword": "second-bucket-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "dashboard/encrypted-browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("encrypted bucket browser: %v\n%s", err, out)
	}
	t.Log(string(out))
	b, err := s.BucketByName("encrypted-browser-bucket")
	if err != nil {
		t.Fatal(err)
	}
	d := b.Describe()
	if !d.Encrypted || len(d.Grants) != 2 {
		t.Fatal("browser did not create an encrypted bucket with two grants", d)
	}
	for _, grant := range d.Grants {
		if grant.PackedKey == "" {
			t.Fatal("browser left a grant without its wrapped key", grant.UserID)
		}
	}
}
