// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPlacementMapperPartitionsShareDisk(t *testing.T) {
	root := t.TempDir()
	mkdir := func(rel string) string {
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
		return path
	}
	mkdir("sda/slaves")
	mkdir("sdb/slaves")
	for _, name := range []string{"dm-0", "dm-2"} {
		dir := mkdir(name + "/slaves")
		part := mkdir("sda/part-" + name)
		if err := os.WriteFile(filepath.Join(part, "partition"), []byte("1"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(part, filepath.Join(dir, "leaf")); err != nil {
			t.Fatal(err)
		}
		if got := backingMedium(filepath.Join(root, name), 8); got != filepath.Join(root, "sda") {
			t.Fatal(name, got)
		}
	}
	if got := backingMedium(filepath.Join(root, "sdb"), 8); got != filepath.Join(root, "sdb") {
		t.Fatal(got)
	}
}
