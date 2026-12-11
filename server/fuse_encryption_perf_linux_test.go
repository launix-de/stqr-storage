// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// TestFUSEEncryptionPerformance runs a paired kernel FUSE workload against one
// local server. It is opt-in because it measures the host, not a CI threshold.
func TestFUSEEncryptionPerformance(t *testing.T) {
	if os.Getenv("STQR_TEST_FUSE_PERF") != "1" {
		t.Skip("set STQR_TEST_FUSE_PERF=1 on a host with /dev/fuse")
	}
	s := testServer(t)
	addTestVolume(t, s, "fuse-perf", "hdd", 256<<20)
	raw, _ := createProtocolBucket(t, s, "fuse-perf-raw")
	admin := s.cfg.Auth.BootstrapAdmin
	draft := newTestBucket(t, "fuse-perf-encrypted")
	create := client.Encoder{B: bucketPolicyBody(t, draft)}
	create.Bool(true)
	if _, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B); status != 201 {
		t.Fatalf("encrypted bucket create: %d", status)
	}
	encrypted, err := s.Bucket(draft.ID())
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatal(err)
	}
	packed, err := client.SealForCredential(admin.PublicKey, key[:])
	if err != nil {
		t.Fatal(err)
	}
	adminAccount, err := s.findAccount(admin.Username)
	if err != nil {
		t.Fatal(err)
	}
	adminID, err := parseID(adminAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	grant := client.Encoder{}
	grant.ID(client.ID(encrypted.ID()))
	grant.ID(client.ID(adminID))
	grant.U32(uint32(BucketAllPermissions))
	grant.Text(hex.EncodeToString(packed))
	if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
		t.Fatalf("encrypted grant: %d", status)
	}
	host := httptest.NewServer(s.Handler())
	t.Cleanup(host.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	type mount struct {
		name string
		path string
	}
	mounts := make([]mount, 0, 2)
	for _, variant := range []struct {
		name string
		id   client.ID
	}{{"raw", client.ID(raw.ID())}, {"encrypted", client.ID(encrypted.ID())}} {
		c, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, variant.id, "fs")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		filesystem, err := client.OpenFilesystem(ctx, c, client.FSOptions{Create: true, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
		if err != nil {
			t.Fatal(err)
		}
		path := t.TempDir()
		mounted, err := filesystem.Mount(path, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := mounted.Unmount(); err != nil {
				t.Error(err)
			}
			mounted.Wait()
		})
		mounts = append(mounts, mount{variant.name, path})
	}
	const fileSize = 4 << 20
	const trials = 5
	data := bytes.Repeat([]byte("fuse-encryption-performance-"), fileSize/len("fuse-encryption-performance-")+1)[:fileSize]
	type sample struct {
		write, read, patch, small time.Duration
	}
	measurements := map[string][]sample{"raw": {}, "encrypted": {}}
	for trial := 0; trial < trials; trial++ {
		order := mounts
		if trial%2 == 1 {
			order = []mount{mounts[1], mounts[0]}
		}
		for _, m := range order {
			name := filepath.Join(m.path, fmt.Sprintf("large-%d", trial))
			var result sample
			start := time.Now()
			if err := os.WriteFile(name, data, 0600); err != nil {
				t.Fatal(err)
			}
			result.write = time.Since(start)
			start = time.Now()
			got, err := os.ReadFile(name)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatal("initial FUSE read mismatch", err)
			}
			result.read = time.Since(start)
			file, err := os.OpenFile(name, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Clone(data)
			patch := bytes.Repeat([]byte{0x5a}, 4096)
			start = time.Now()
			for i := 0; i < 64; i++ {
				offset := int64((i * 7919 % (fileSize / 4096)) * 4096)
				if _, err := file.WriteAt(patch, offset); err != nil {
					t.Fatal(err)
				}
				copy(want[offset:], patch)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			result.patch = time.Since(start)
			got, err = os.ReadFile(name)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal("patched FUSE read mismatch", err)
			}
			smallDir := filepath.Join(m.path, fmt.Sprintf("small-%d", trial))
			if err := os.Mkdir(smallDir, 0700); err != nil {
				t.Fatal(err)
			}
			start = time.Now()
			for i := 0; i < 64; i++ {
				path := filepath.Join(smallDir, fmt.Sprintf("file-%d", i))
				if err := os.WriteFile(path, []byte("small payload"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			result.small = time.Since(start)
			measurements[m.name] = append(measurements[m.name], result)
			t.Logf("%s trial %d: write=%s read=%s patch=%s small=%s", m.name, trial, result.write, result.read, result.patch, result.small)
		}
	}
	median := func(name string, field func(sample) time.Duration) time.Duration {
		values := make([]time.Duration, 0, trials)
		for _, result := range measurements[name] {
			values = append(values, field(result))
		}
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		return values[len(values)/2]
	}
	for _, item := range []struct {
		name string
		get  func(sample) time.Duration
	}{{"write", func(s sample) time.Duration { return s.write }}, {"read", func(s sample) time.Duration { return s.read }}, {"patch", func(s sample) time.Duration { return s.patch }}, {"small", func(s sample) time.Duration { return s.small }}} {
		rawTime := median("raw", item.get)
		encTime := median("encrypted", item.get)
		t.Logf("MEDIAN %s: raw=%s encrypted=%s ratio=%.2fx", item.name, rawTime, encTime, float64(encTime)/float64(rawTime))
	}
}
