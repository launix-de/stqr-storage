// SPDX-License-Identifier: GPL-3.0-only
//go:build rustintegration

package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestRustPullBackup(t *testing.T) {
	dir := t.TempDir()
	targetDir := os.Getenv("STQR_RUST_TARGET")
	if targetDir == "" {
		targetDir = "../tools/stqr-backup/target"
	}
	bin, err := filepath.Abs(filepath.Join(targetDir, "debug/stqr-backup"))
	if err != nil {
		t.Fatal(err)
	}
	if out, e := exec.Command("cargo", "build", "--locked", "--manifest-path", "../tools/stqr-backup/Cargo.toml", "--target-dir", targetDir).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	src, a := cTestHost(t)
	dst, b := cTestHost(t)
	recovery, h := cTestHost(t)
	addTestVolume(t, recovery, "restore", "hdd", 128<<20)
	bucketProtocolUser(t, recovery)
	h.Start()
	addTestVolume(t, src, "data", "hdd", 128<<20)
	addTestVolume(t, dst, "backup", "hdd", 128<<20)
	reader := prefixTestUser(t, src, "reader", -1).User
	prefixTestUser(t, dst, "archive", -1)
	owner := bucketProtocolUser(t, src)
	src.mu.Lock()
	src.cfg.BackupReaders = []string{"reader"}
	src.cfg.ClientPriorities = map[string]string{"reader": "background"}
	src.mu.Unlock()
	a.Start()
	b.Start()
	admin := recovery.cfg.Auth.BootstrapAdmin
	for file, value := range map[string]string{"reader": "prefix-password", "admin": admin.Password, "test.yaml": fmt.Sprintf(`
source: {endpoint: %q, username: reader, password_file: reader}
destination: {endpoint: %q, username: archive, password_file: reader}
recovery: {endpoint: %q, username: %q, password_file: admin}
interval: 1s
parallel: 4
buckets: {exclude: ['^ignored', '^restored']}
snapshots:
  - name: daily
    interval: 1s
    keep: 2
    buckets: {include: ['^enc$']}
`, a.URL, b.URL, h.URL, admin.Username)} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, append([]string{"--config", filepath.Join(dir, "test.yaml")}, args...)...)
		if out, e := cmd.CombinedOutput(); e != nil {
			t.Fatalf("%v: %s", e, out)
		} else {
			t.Log(string(out))
		}
	}
	dial := func(name string) *client.Client {
		t.Helper()
		node, url := src, a.URL
		if strings.HasPrefix(name, "restored-") {
			node, url = recovery, h.URL
		}
		bk, e := node.BucketByName(name)
		if e != nil {
			t.Fatal(e)
		}
		c, e := client.Dial(t.Context(), url, owner.Name, "bucket-test-password", client.ID(bk.ID()), "fs")
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	for _, name := range []string{"plain", "enc", "ignored", "hidden"} {
		draft := newTestBucket(t, name)
		create := client.Encoder{B: bucketPolicyBody(t, draft)}
		create.Bool(name == "enc")
		if _, code, _ := adminBucketMessage(t, src, client.BucketCreate, create.B); code != 201 {
			t.Fatal(code)
		}
		for _, user := range []account{reader, owner} {
			if name == "hidden" && user.ID == reader.ID {
				continue
			}
			uid, _ := parseID(user.ID)
			var key []byte
			rights := BucketRead
			if user.ID == owner.ID {
				rights = BucketAllPermissions
				if name == "enc" {
					key, err = client.SealForCredential(user.PublicKey, bytes.Repeat([]byte{77}, 32))
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			g := client.Encoder{}
			g.ID(client.ID(draft.ID()))
			g.ID(client.ID(uid))
			g.U32(uint32(rights))
			g.Text(hex.EncodeToString(key))
			if _, code, _ := adminBucketMessage(t, src, client.BucketGrant, g.B); code != 200 {
				t.Fatal(code)
			}
		}
		c := dial(name)
		for _, key := range []byte{0, 1, 2, 3, 255} {
			if _, e := c.Put(t.Context(), client.ObjectID{key}, []byte("first"), client.PutOptions{}); e != nil {
				t.Fatal(e)
			}
		}
		if name == "plain" {
			for i := range 1001 {
				if _, e := c.Put(t.Context(), client.ObjectID{10, byte(i >> 8), byte(i)}, []byte("paged"), client.PutOptions{}); e != nil {
					t.Fatal(e)
				}
			}
		}
		c.Close()
	}
	run()
	var snap string
	for _, d := range dst.bucketSnapshots() {
		if strings.HasPrefix(d.Name, "archive-enc@") {
			snap = d.Name
		}
		if strings.HasPrefix(d.Name, "archive-plain@") || d.Name == "archive-hidden" || d.Name == "archive-ignored" {
			t.Fatal(d.Name)
		}
		if d.Name == "archive-enc" && (!d.Encrypted || len(d.Grants) != 1 || d.Grants[0].PackedKey != "") {
			t.Fatal("not raw")
		}
	}
	if snap == "" {
		t.Fatal("no snapshot")
	}
	for _, name := range []string{"plain", "enc"} {
		c := dial(name)
		if _, e := c.Put(t.Context(), client.ObjectID{1}, []byte("other"), client.PutOptions{}); e != nil {
			t.Fatal(e)
		}
		if e := c.Delete(t.Context(), client.ObjectID{2}, client.DeleteOptions{}); e != nil {
			t.Fatal(e)
		}
		c.Close()
	}
	run()
	for _, name := range []string{"plain", "enc", "old"} {
		args := []string{"--restore", name, "--as", "restored-" + name}
		if name == "old" {
			args[1] = "enc"
			args = append(args, "--snapshot", snap)
		}
		run(append(args, "--create-users")...)
		c := dial("restored-" + name)
		if name == "plain" {
			first, next, err := c.ScanObjectsWithGeneration(t.Context(), nil, 1000)
			if err != nil || len(first) != 1000 || next == nil || first[0].Generation == 0 {
				t.Fatal("missing generation page", len(first), err)
			}
			last, next, err := c.ScanObjects(t.Context(), next, 1000)
			if err != nil || len(last) != 5 || next != nil || last[4].Generation != 0 || last[4].ID[0] != 255 {
				t.Fatal("incomplete second page", len(last), err)
			}
		}
		want := "other"
		if name == "old" {
			want = "first"
		}
		v, _, e := c.Get(t.Context(), client.ObjectID{1})
		if e != nil || string(v) != want {
			t.Fatal(name, string(v), e)
		}
		v, _, e = c.Get(t.Context(), client.ObjectID{2})
		if name == "old" && (e != nil || string(v) != "first") || name != "old" && e == nil {
			t.Fatal(name, string(v), e)
		}
	}

	for i := 0; i < 2; i++ {
		time.Sleep(time.Second)
		run()
	}
	count := 0
	for _, d := range dst.bucketSnapshots() {
		if strings.HasPrefix(d.Name, "archive-enc@") && d.State == BucketActive {
			count++
			if d.Name == snap {
				t.Fatal("expired snapshot retained")
			}
		}
	}
	if count != 2 {
		t.Fatalf("expected 2 retained snapshots, got %d", count)
	}
	for _, d := range src.bucketSnapshots() {
		if strings.HasPrefix(d.Name, "reader-@pull-") && d.State == BucketActive {
			t.Fatal("leaked source snapshot")
		}
	}
}
