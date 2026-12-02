// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
)

func TestDashboardBucketFormatCreateBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	for _, entry := range []string{"coordinator", "follower"} {
		t.Run(entry, func(t *testing.T) { testDashboardBucketFormatCreateBrowser(t, entry) })
	}
}

func testDashboardBucketFormatCreateBrowser(t *testing.T, entry string) {
	source, target := startAutomaticDaemonPair(t)
	bootstrap := source.node
	a := source.node.cfg.Auth.BootstrapAdmin
	if source.node.cfg.Node.ID > target.node.cfg.Node.ID {
		source, target = target, source
	}
	s := source.node
	if entry == "follower" {
		s = target.node
	}
	addTestVolume(t, source.node, "bucket-format-create", "hdd", 64<<20)
	addTestVolume(t, target.node, "bucket-format-create", "hdd", 64<<20)
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy.Mode = "replication"
	storage.Redundancy.Replicas = 2
	mask := PlacementMask{Storage: &storage, Nodes: []PlacementNode{{NodeID: source.node.cfg.Node.ID, Mode: VolumesAll}, {NodeID: target.node.cfg.Node.ID, Mode: VolumesAll}}}
	raw, err := json.Marshal(mask)
	if err != nil {
		t.Fatal(err)
	}
	group := client.NewRequestID()
	e := client.Encoder{}
	e.U16(2)
	e.ID(group)
	e.U64(0)
	e.Text("issue-214")
	e.Blob(raw)
	if _, status, reply := adminBucketMessage(t, bootstrap, placementGroupSet, e.B); status != 201 {
		t.Fatalf("create replicated placement group: %d, %+v", status, reply)
	}
	user := bucketProtocolUser(t, s)
	dir := t.TempDir()
	s.mu.Lock()
	s.cfg.FormatPluginsDir = dir
	s.mu.Unlock()
	custom := `export const apiVersion=1;export function open(){};export async function initialize({connect,state,initializationID,signal}){state.attempts=(state.attempts??0)+1;const client=await connect();await client.put('a'.repeat(64),new TextEncoder().encode('initialized'),{requestId:initializationID,signal});if(state.attempts===1)throw Error('Bitte Initialisierung wiederholen');}`
	for name, source := range map[string]string{"custom-init.mjs": custom, "broken.mjs": `export const apiVersion=1;export function open(){};export const initialize=true;`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
	}
	// Browsers hide the HTTP rejection status. A transient cluster exclusion
	// during the first format bind must be retried without recreating the bucket.
	var rejected atomic.Bool
	handler := s.Handler()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, protocol := range websocket.Subprotocols(r) {
			if strings.HasPrefix(protocol, "bucket.") && rejected.CompareAndSwap(false, true) {
				httpError(w, 503, fail(503, "temporary cluster exclusion"))
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	input, _ := json.Marshal(map[string]string{"url": host.URL, "username": a.Username, "password": a.Password, "ownerID": user.ID, "groupID": group.String()})
	cmd := exec.CommandContext(ctx, "node", "dashboard_bucket_format_browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bucket format creation: %v\n%s", err, out)
	}
	t.Log(string(out))
	if !rejected.Load() {
		t.Fatal("browser never exercised the rejected bucket upgrade")
	}
	for _, format := range []string{"", "bd", "s3", "fs", "custom-init"} {
		name := "created-" + format
		if format == "" {
			name = "created-bare"
		}
		bucket, err := s.BucketByName(name)
		if err != nil {
			t.Fatal(name, err)
		}
		if bucket.Describe().Format != format {
			t.Fatal(name, bucket.Describe().Format)
		}
		if format == "" {
			continue
		}
		c, err := client.Dial(ctx, host.URL, a.Username, a.Password, client.ID(bucket.ID()), format)
		if err != nil {
			t.Fatal(err)
		}
		switch format {
		case "fs":
			f, err := client.OpenFilesystem(ctx, c, client.FSOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			entries, err := f.ReadDir(ctx, client.FilesystemRootID())
			if err != nil || len(entries) != 0 {
				t.Fatal(entries, err)
			}
			info, err := f.Stat(ctx, client.FilesystemRootID())
			if err != nil || info.Nlink != 2 || info.Mode != 0755 {
				t.Fatal(info, err)
			}
		case "bd":
			devices, err := nbd.NewCatalog(c).List(ctx)
			if err != nil || len(devices) != 0 {
				t.Fatal(devices, err)
			}
			objects, _, err := c.ScanObjects(ctx, nil, 100)
			if err != nil || len(objects) != 0 {
				t.Fatal("BD must remain empty", objects, err)
			}
		case "s3":
			keys, err := client.NewS3(c).Keys(ctx, "")
			if err != nil || len(keys) != 0 {
				t.Fatal(keys, err)
			}
			objects, _, err := c.ScanObjects(ctx, nil, 100)
			if err != nil || len(objects) != 0 {
				t.Fatal("S3 must remain empty", objects, err)
			}
		case "custom-init":
			var id client.ObjectID
			for i := range id {
				id[i] = 0xaa
			}
			data, _, err := c.Get(ctx, id)
			if err != nil || string(data) != "initialized" {
				t.Fatal(string(data), err)
			}
		}
		c.Close()
	}
	if _, err := s.BucketByName("created-broken"); err == nil {
		t.Fatal("invalid plugin created a bucket")
	}
}
