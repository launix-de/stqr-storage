// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/launix-de/stqr-storage/client"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestDashboardBucketTransferBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	a := startDaemonTestNode(t, filepath.Join(t.TempDir(), "a.yaml"), nil, false)
	b := startDaemonTestNode(t, filepath.Join(t.TempDir(), "b.yaml"), nil, false)
	addTestVolume(t, a.node, "data", "hdd", 8<<20)
	addTestVolume(t, b.node, "data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, a.node, "transfer-source")
	dst, _ := createProtocolBucket(t, b.node, "transfer-target")
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	c := transferTestDial(t, ctx, a, src)
	if _, err := c.Put(ctx, client.ObjectID{1}, []byte("dashboard transfer"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	admin, target := a.node.cfg.Auth.BootstrapAdmin, b.node.cfg.Auth.BootstrapAdmin
	input, _ := json.Marshal(map[string]string{"url": a.node.cfg.Node.Advertise, "username": admin.Username, "password": admin.Password, "source": src.ID().String(), "target": b.node.cfg.Node.Advertise, "targetUsername": target.Username, "targetPassword": target.Password, "targetBucket": dst.Describe().Name})
	cmd := exec.CommandContext(ctx, "node", "dashboard_bucket_transfer_browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("dashboard transfer: %v\n%s", err, out)
	}
	t.Log(string(out))
	check := transferTestDial(t, ctx, b, dst)
	defer check.Close()
	data, _, err := check.Get(ctx, client.ObjectID{1})
	if err != nil || string(data) != "dashboard transfer" {
		t.Fatal(string(data), err)
	}
}
