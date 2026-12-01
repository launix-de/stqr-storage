// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"path/filepath"
	"testing"
)

// A volume is a discovered unmounted blockdevice or a regular file directly
// inside VOLUMES_DIR. No administrator input may place, format, lock or open a
// volume file elsewhere (for example ~/.ssh/authorized_keys).
func TestVolumeLocationConfinesFilesToVolumesDir(t *testing.T) {
	s := testServer(t)
	dir, err := filepath.Abs(s.volumesDir)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "authorized_keys")
	if err = os.WriteFile(outside, make([]byte, 1<<20), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(outside, filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "plain-file"), make([]byte, 1<<20), 0600); err != nil {
		t.Fatal(err)
	}
	for _, location := range []string{outside, "../authorized_keys", "a..b", dir + "/../" + filepath.Base(dir) + "/data", dir + "/sub/data", "sub/data", "escape", filepath.Join(dir, "escape"), "relative/" + filepath.Base(dir) + "/data"} {
		if _, err := s.StageRecoveryVolume("rescued", location); statusOf(err) != 400 {
			t.Fatalf("recovery staging admitted %q: %v", location, err)
		}
		if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: "data", Class: "hdd", Path: location, SizeBytes: 1 << 20}); statusOf(err) != 400 {
			t.Fatalf("file volume admitted %q: %v", location, err)
		}
		// A blockdevice source never accepts a regular file or a symlink.
		if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: "data", Source: 1, Class: "hdd", Path: location}); statusOf(err) != 409 && statusOf(err) != 400 {
			t.Fatalf("blockdevice source admitted %q: %v", location, err)
		}
	}
	for _, name := range []string{"a..b", "x..", "escape"} {
		if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: name, Class: "hdd", SizeBytes: 1 << 20}); statusOf(err) != 400 {
			t.Fatalf("file volume name %q admitted: %v", name, err)
		}
	}
	if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: "plain-file", Source: 1, Class: "hdd", Path: filepath.Join(dir, "plain-file")}); statusOf(err) != 409 {
		t.Fatal("a regular file was admitted as blockdevice", err)
	}
	if b, err := os.ReadFile(outside); err != nil || len(b) != 1<<20 || string(b[:8]) != string(make([]byte, 8)) {
		t.Fatal("outside file was touched", err)
	}
	// Both spellings of an entry directly inside VOLUMES_DIR stay valid.
	if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: "data", Class: "hdd", Path: filepath.Join(dir, "data"), SizeBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	for _, location := range []string{"missing", filepath.Join(dir, "missing")} {
		if _, err := s.StageRecoveryVolume("rescued", location); !os.IsNotExist(err) {
			t.Fatalf("recovery staging of %q did not reach the open: %v", location, err)
		}
	}
}
