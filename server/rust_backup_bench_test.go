// SPDX-License-Identifier: GPL-3.0-only
//go:build backupbench

package server

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Opt in with -tags backupbench. TMPDIR selects the volume backing store.
// Every subtest gets fresh source, archive and recovery nodes.
func TestRustBackupThroughput(t *testing.T) {
	bin, err := filepath.Abs("../tools/stqr-backup/target/release/stqr-backup")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ n, size, workers int }{
		{512, 1 << 20, 1}, {512, 1 << 20, 16}, {50000, 4096, 16}, {128, 16 << 20, 12},
	} {
		n, size, workers := tc.n, tc.size, tc.workers
		spec := fmt.Sprintf("%dx%dx%d", n, size, workers)
		t.Run(spec, func(t *testing.T) {
			dir := t.TempDir()
			src, a := cTestHost(t)
			dst, b := cTestHost(t)
			recovery, h := cTestHost(t)
			for _, s := range []*Server{src, dst, recovery} {
				op := addTestVolume(t, s, "data", "hdd", int64(768<<20+n*(size+16384)*2))
				if op.State != "fulfilled" {
					waitOperation(t, s, op.ID, "fulfilled")
				}
			}
			reader := prefixTestUser(t, src, "reader", -1)
			prefixTestUser(t, dst, "archive", -1)
			bk, _ := createProtocolBucket(t, src, "prod")
			prefixReadGrant(t, src, bk, reader, BucketRead)
			src.mu.Lock()
			src.cfg.BackupReaders = []string{"reader"}
			src.cfg.ClientPriorities = map[string]string{"reader": "background"}
			src.mu.Unlock()
			h.Start()
			a.Start()
			b.Start()
			admin := src.cfg.Auth.BootstrapAdmin
			ctx := t.Context()
			c, e := client.Dial(ctx, a.URL, admin.Username, admin.Password, client.ID(bk.ID()), "bench")
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			yaml := fmt.Sprintf(`
source: {endpoint: %q, username: reader, password_file: pass}
destination: {endpoint: %q, username: archive, password_file: pass}
recovery: {endpoint: %q, username: %q, password_file: admin}
interval: 15m
parallel: %d
snapshots:
 - name: daily
   interval: 24h
   keep: 3
`, a.URL, b.URL, h.URL, recovery.cfg.Auth.BootstrapAdmin.Username, workers)
			path := filepath.Join(dir, "job.yaml")
			if e := os.WriteFile(path, []byte(yaml), 0600); e != nil {
				t.Fatal(e)
			}
			if e := os.WriteFile(filepath.Join(dir, "pass"), []byte("prefix-password"), 0600); e != nil {
				t.Fatal(e)
			}
			if err := os.WriteFile(filepath.Join(dir, "admin"), []byte(recovery.cfg.Auth.BootstrapAdmin.Password), 0600); err != nil {
				t.Fatal(err)
			}
			key := func(i int) client.ObjectID { return client.ObjectID(sha256.Sum256([]byte(strconv.Itoa(i)))) }
			put := func(count, round int) {
				data := make([]byte, size)
				rand.New(rand.NewSource(int64(round + 50))).Read(data)
				for j := 0; j < count; j++ {
					i := j * n / count
					copy(data, strconv.Itoa(i)+"-")
					if _, e := c.PutFrom(ctx, key(i), bytes.NewReader(data), uint64(len(data)), client.PutOptions{}); e != nil {
						t.Fatal(j, e)
					}
				}
				if e := c.Sync(ctx); e != nil {
					t.Fatal(e)
				}
			}
			run := func(stage string, expected int, args ...string) {
				t.Helper()
				cmd := exec.CommandContext(ctx, bin, append([]string{"--config", path}, args...)...)
				start := time.Now()
				out, err := cmd.CombinedOutput()
				elapsed := time.Since(start)
				if err != nil {
					t.Fatalf("%s: %v: %s", stage, err, out)
				}
				want := fmt.Sprintf("transfer scanned=%d copied=%d bytes=%d deleted=0 ", n, expected, expected*size)
				if !bytes.Contains(out, []byte(want)) {
					t.Fatalf("%s: expected %q, got %s", stage, want, out)
				}
				t.Logf("MEASURE %s %s wall_ms=%.3f MiB/s=%.2f %s", spec, stage, elapsed.Seconds()*1e3, float64(expected*size)/(1<<20)/elapsed.Seconds(), strings.SplitN(string(out), "\n", 2)[0])
			}
			put(n, 0)
			run("full", n)
			run("idle", 0)
			put(5, 1)
			run("delta", 5)
			run("restore", n, "--restore", "prod", "--as", "recovered", "--create-users")
			target, e := recovery.BucketByName("recovered")
			if e != nil {
				t.Fatal(e)
			}
			admin = recovery.cfg.Auth.BootstrapAdmin
			verify, e := client.Dial(ctx, h.URL, admin.Username, admin.Password, client.ID(target.ID()), "bench")
			if e != nil {
				t.Fatal(e)
			}
			defer verify.Close()
			// Compare the five overwritten keys and five unchanged neighbours outside timing.
			for j := 0; j < 10; j++ {
				id := key((j/2)*n/5 + j%2)
				v := sha256.New()
				if _, e := verify.GetTo(ctx, id, v); e != nil {
					t.Fatal(e)
				}
				u := sha256.New()
				if _, e := c.GetTo(ctx, id, u); e != nil {
					t.Fatal(e)
				}
				if !bytes.Equal(u.Sum(nil), v.Sum(nil)) {
					t.Fatal("mismatch", j)
				}
			}
		})
	}
}
