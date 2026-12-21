// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"

	"os"
	"os/exec"
	"testing"
	"time"
)

func TestEncryptedBucketBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	s := startDaemonTestNode(t, t.TempDir()+"/encrypted.yaml", nil, false).node
	addTestVolume(t, s, "encrypted-browser", "hdd", 96<<20)
	create := func(name, password string) account {
		m, id := createUserMessage(name, password)
		if _, status := s.dispatchAs(m, nil, userPrincipal(t, s)); status != 201 {
			t.Fatal("create user", status)
		}
		u, err := s.findAccountID(id.String())
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	first := create("bucket-user", "bucket-test-password")
	second := create("second-bucket-user", "second-bucket-password")
	admin := s.cfg.Auth.BootstrapAdmin
	input, err := json.Marshal(map[string]string{
		"url":            s.cfg.Node.Advertise,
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
