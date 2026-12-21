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
	"github.com/launix-de/stqr-storage/volume"
)

func TestDashboardBucketCopyBrowser(t *testing.T)        { dashboardBucketCopyBrowser(t, false) }
func TestDashboardBucketCopyClusterBrowser(t *testing.T) { dashboardBucketCopyBrowser(t, true) }

func dashboardBucketCopyBrowser(t *testing.T, cluster bool) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	var s *Server
	if cluster {
		first, _ := startAutomaticDaemonPair(t, false)
		s = first.node
	} else {
		s = storageTestServer(t)
	}
	addTestVolume(t, s, "backup-data", "hdd", 32<<20)
	b, _ := createProtocolBucket(t, s, "backup-source")
	actor := userPrincipal(t, s)
	object := volume.ObjectID{7}
	if _, err := b.Put(context.Background(), actor, object, []byte("before backup"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if err := s.openBucketFormat(context.Background(), b.ID().String(), "backup-test", actor); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	a := s.cfg.Auth.BootstrapAdmin
	input, _ := json.Marshal(map[string]any{"url": host.URL, "username": a.Username, "password": a.Password, "id": b.ID().String(), "name": b.Describe().Name})
	cmd := exec.CommandContext(ctx, "node", "dashboard_bucket_copy_browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bucket copy browser: %v\n%s", err, out)
	}
	t.Log(string(out))
	backup, err := s.BucketByName("backup-source-2026-11-30_14-05")
	if err != nil {
		t.Fatal(err)
	}
	desc := backup.Describe()
	if desc.Format != "backup-test" || len(desc.ClonePeers) != 1 || desc.ClonePeers[0].Bucket != b.ID().String() || desc.ClonePeers[0].Direction != "parent" || desc.CloneDetach || storagePolicy(b.Describe().Policy) != storagePolicy(desc.Policy) {
		t.Fatal("backup lost its COW source, format or storage policy", desc)
	}
	// A successful dashboard action must publish a COW link, not copy payloads.
	for _, store := range backup.allVolumes() {
		h, err := store.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		page, err := h.ScanBucketObjects(backup.ID(), nil, 1)
		h.Close()
		if err != nil || len(page) != 0 {
			t.Fatal("backup copied data up front", page, err)
		}
	}
	check := func(bucket *Bucket, expected string) {
		t.Helper()
		data, _, err := bucket.Get(ctx, actor, object)
		if err != nil || string(data) != expected {
			t.Fatal("COW isolation", bucket.ID(), string(data), expected, err)
		}
	}
	check(backup, "before backup")
	if _, err := b.Put(ctx, actor, object, []byte("source changed"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	check(backup, "before backup")
	if _, err := backup.Put(ctx, actor, object, []byte("backup changed"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	check(b, "source changed")
	check(backup, "backup changed")
}
