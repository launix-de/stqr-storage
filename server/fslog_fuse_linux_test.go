// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Opt in to the real Linux VFS -> FUSE -> WebSocket -> native volume path.
// This must fail (rather than skip) if a requested mount cannot be established.
func TestFSLogMountedFuse(t *testing.T) {
	if os.Getenv("STQR_TEST_FUSE") != "1" {
		t.Skip("set STQR_TEST_FUSE=1 to require real FUSE mounts")
	}
	s := storageTestServer(t)
	addTestVolume(t, s, "logs", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "flat-logs")
	user := bucketProtocolUser(t, s)
	d := b.Describe()
	d.Grants = []BucketGrant{{UserID: user.ID, Permissions: BucketAppend}}
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	mount := func(username, password string) (*client.Client, string) {
		t.Helper()
		c, err := client.Dial(ctx, host.URL, username, password, client.BucketID(b.ID()), client.FSLogFormat)
		if err != nil {
			t.Fatal(err)
		}
		fs, err := client.OpenFSLog(ctx, c, client.FSLogOptions{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
		if err != nil {
			c.Close()
			t.Fatal(err)
		}
		dir := t.TempDir()
		fuse, err := client.MountFSLog(fs, dir, client.FSMountOptions{})
		if err != nil {
			c.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := fuse.Unmount(); err != nil {
				t.Error(err)
			}
			fuse.Wait()
			c.Close()
		})
		return c, dir
	}
	admin := s.cfg.Auth.BootstrapAdmin
	c, rw := mount(admin.Username, admin.Password)
	_, appendDir := mount(user.Name, "bucket-test-password")
	log := filepath.Join(rw, "access.log")
	appendLog := filepath.Join(appendDir, "access.log")
	if err := os.WriteFile(log, []byte("first\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(log); err != nil || string(got) != "first\n" {
		t.Fatalf("read %q %v", got, err)
	}
	entries, err := os.ReadDir(appendDir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "access.log" {
		t.Fatalf("append-only list %v %v", entries, err)
	}
	if _, err := os.ReadFile(appendLog); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("append-only read: %v", err)
	}
	// RDWR is allowed. Only its individual reads are denied.
	f, err := os.OpenFile(appendLog, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Read(make([]byte, 1)); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("RDWR read %v", err)
	}
	if _, err := f.WriteAt([]byte("x"), 0); err == nil {
		t.Fatal("interior write succeeded")
	}
	if _, err := f.WriteAt([]byte("positioned\n"), 6); err != nil {
		t.Fatalf("positioned append %v", err)
	}
	f.Close()
	if f, err := os.OpenFile(appendLog, os.O_WRONLY|os.O_TRUNC, 0); err == nil {
		f.Close()
		t.Fatal("truncated nonempty log")
	}
	if got, err := os.ReadFile(log); err != nil || string(got) != "first\npositioned\n" {
		t.Fatalf("preservation %q %v", got, err)
	}
	empty := filepath.Join(appendDir, "empty.log")
	f, err = os.OpenFile(empty, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatalf("create empty %v", err)
	}
	f.Close()
	f, err = os.OpenFile(empty, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		t.Fatalf("truncate empty %v", err)
	}
	f.Close()
	// Multiple descriptors append independent fixed records without lost writes.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f, err := os.OpenFile(appendLog, os.O_WRONLY|os.O_APPEND, 0)
			if err == nil {
				_, err = f.WriteString(fmt.Sprintf("record-%02d\n", i))
				closeErr := f.Close()
				if err == nil {
					err = closeErr
				}
			}
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if strings.Count(string(got), fmt.Sprintf("record-%02d\n", i)) != 1 {
			t.Fatalf("lost/duplicate append: %q", got)
		}
	}
	long := filepath.Join(rw, strings.Repeat("n", 33))
	if err := os.WriteFile(long, nil, 0600); !errors.Is(err, syscall.ENAMETOOLONG) {
		t.Fatalf("long name %v", err)
	}
	if err := os.WriteFile(filepath.Join(rw, strings.Repeat("n", 32)), nil, 0600); err != nil {
		t.Fatalf("32-byte name %v", err)
	}
	if err := os.Mkdir(filepath.Join(rw, "directory"), 0700); err == nil {
		t.Fatal("created directory")
	}
	if err := os.Remove(appendLog); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("append-only delete %v", err)
	}
	// Check the raw bucket to prove there are no hidden root/metadata objects.
	objects, next, err := c.ScanObjects(ctx, nil, 1000)
	if err != nil || next != nil || len(objects) != 3 {
		t.Fatalf("objects %d next %v: %v", len(objects), next, err)
	}
	id, _ := client.FSLogObjectID("access.log")
	raw, _, err := c.Get(ctx, id)
	if err != nil || string(raw) != string(got) {
		t.Fatalf("raw content %q %v", raw, err)
	}
	if err := os.Remove(log); err != nil {
		t.Fatal(err)
	}
	t.Log("ISSUE220_REAL_FUSE_OK")
}
