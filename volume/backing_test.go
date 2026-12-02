// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBackingLost(t *testing.T) {
	for _, mode := range []string{"unlink", "rename", "replace", "parent-rename"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "volumes")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "data")
			v, err := New(path, 4<<20, HDD)
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			key := Key{Bucket: ID{1}, Object: ObjectID{2}}
			h, err := v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = h.Put(key, []byte("safe"), Options{}); err != nil {
				t.Fatal(err)
			}
			h.Close()
			if err := v.Health(); err != nil {
				t.Fatal(err)
			}
			h, err = v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			if data, _, err := h.Get(key); err != nil || string(data) != "safe" {
				t.Fatalf("read before removal: %q, %v", data, err)
			}
			switch mode {
			case "unlink", "replace":
				err = os.Remove(path)
			case "rename":
				err = os.Rename(path, path+".moved")
			case "parent-rename":
				err = os.Rename(dir, dir+".moved")
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "replace" {
				if err = os.WriteFile(path, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err = h.Get(key); !errors.Is(err, ErrRecovery) {
				t.Fatalf("existing handle read: %v", err)
			}
			if _, err = h.Put(key, []byte("unsafe"), Options{Accepted: true}); !errors.Is(err, ErrRecovery) {
				t.Fatalf("existing handle write: %v", err)
			}
			h.Close()
			if err = v.Health(); !errors.Is(err, ErrRecovery) || !strings.Contains(err.Error(), "data at risk on restart") {
				t.Fatalf("health: %v", err)
			}
			if v.State() != Failed {
				t.Fatal("volume is still healthy")
			}
			for _, write := range []bool{false, true} {
				if h, err = v.Open(write); !errors.Is(err, ErrRecovery) {
					if h != nil {
						h.Close()
					}
					t.Fatalf("open write=%v: %v", write, err)
				}
			}
			if err = v.Sync(); !errors.Is(err, ErrRecovery) {
				t.Fatalf("sync: %v", err)
			}
			if err = v.dev.Sync(); !errors.Is(err, ErrRecovery) {
				t.Fatalf("device sync: %v", err)
			}
		})
	}
}

func TestBackingRAM(t *testing.T) {
	v, err := NewRAM(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err := v.Health(); err != nil {
		t.Fatal(err)
	}
	if v.State() == Failed {
		t.Fatal("RAM marked failed")
	}
}
