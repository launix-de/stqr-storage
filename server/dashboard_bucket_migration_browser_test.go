// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDashboardBucketMigrationBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	s := testServer(t)
	addTestVolume(t, s, "migration-data", "hdd", 64<<20)
	user := bucketProtocolUser(t, s)
	b, _ := createProtocolBucket(t, s, "migration-source")
	object := volume.ObjectID{0x71}
	secret := []byte("browser migration plaintext marker 2026")
	if _, err := b.Put(context.Background(), userPrincipal(t, s), object, secret, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	uid, _ := parseID(user.ID)
	grant := client.Encoder{}
	grant.ID(client.ID(b.ID()))
	grant.ID(client.ID(uid))
	grant.U32(uint32(BucketAllPermissions))
	if _, status, reply := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
		t.Fatal("grant", status, reply)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	admin := s.cfg.Auth.BootstrapAdmin
	input, _ := json.Marshal(map[string]string{"url": host.URL, "username": admin.Username, "password": admin.Password,
		"bucketID": b.ID().String(), "userID": user.ID, "userPassword": "bucket-test-password", "objectID": hex.EncodeToString(object[:]), "secret": string(secret)})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "dashboard_bucket_migration_browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	var output bytes.Buffer
	cmd.Stdout = io.MultiWriter(&output, os.Stdout)
	cmd.Stderr = io.MultiWriter(&output, os.Stderr)
	err := cmd.Run()
	if err != nil {
		t.Fatalf("bucket migration browser: %v\n%s", err, output.String())
	}
	converted, err := s.Bucket(b.ID())
	if err != nil || !converted.Describe().Encrypted {
		t.Fatal("public ID did not resolve to encrypted bucket", err)
	}
}
