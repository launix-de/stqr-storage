// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKernelDirectoryCacheMemoryHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	read := func(p string) string {
		b, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		return string(b)
	}
	span := func(s, a, b string) string {
		i := strings.Index(s, a)
		if i < 0 {
			t.Fatal(a)
		}
		j := strings.Index(s[i:], b)
		if j < 0 {
			t.Fatal(b)
		}
		return s[i : i+j]
	}
	cache := read("../kernel/kstqr/cache.c")
	actual := span(cache, "static void discard_directory(", "static void discard_data(") + span(cache, "static int copy_entry(", "/* Certify only the bytes") + span(cache, "int ks_cache_directory_get(", "int ks_cache_get(")
	source := read("../kernel/kstqr/objects.c")
	objects := span(source, "static bool directory_cacheable(", "#include \"directory_lookup.h\"")
	objects += span(read("../kernel/kstqr/overlay_lookup.h"), "static int ov_metadata_error(", "/* A retired transaction")
	objects += span(read("../kernel/kstqr/overlay.c"), "static int ov_lower_child(", "/* Point lookups")
	fetch := span(source, "static int ks_snapshot_mode(", "\t\tif (!marker(")
	fetch = strings.Replace(fetch, ", bool observe)", ")", 1)
	fetch = strings.Replace(fetch, "static int ks_snapshot_mode(", "static int snapshot_fetch(", 1) + "(void)delay; (void)txid; return 0; } return -EIO; }\n"
	fetch += span(source, "int ks_validate_open_cache(", "int ks_snapshot(")
	for _, name := range []string{"plain", "sanitized", "contiguous-allocation-negative", "raw-contiguous-negative", "wrong-free-negative", "raw-caller-negative", "open-caller-negative", "optional-error-negative", "copied-lookup-negative", "unguarded-absence-negative"} {
		t.Run(name, func(t *testing.T) {
			c, o, f := actual, objects, fetch
			switch name {
			case "contiguous-allocation-negative":
				c = strings.Replace(c, "copy = sq_alloc(cost);", "copy = kmemdup(entries, cost, GFP_NOFS);", 1)
			case "raw-caller-negative":
				f = strings.Replace(f, "err == -ENODATA || err == -ENOMEM", "err == -ENODATA", 1)
			case "open-caller-negative":
				f = strings.Replace(f, "bool copy_failed = err == -ENOMEM;", "bool copy_failed = false;", 1)
			case "wrong-free-negative":
				c = strings.Replace(c, "sq_free(e->directory);", "kfree(e->directory);", 1)
			case "raw-contiguous-negative":
				c = strings.Replace(c, "*p = sq_alloc(e->size);", "*p = kmemdup(e->raw, e->size, GFP_NOFS);", 1)
			case "optional-error-negative":
				c = strings.Replace(c, "} /* An optional copy failure is a cache miss, not filesystem failure. */", "} else err = -ENOMEM;", 1)
				o = strings.Replace(o, "err != -ENODATA && err != -ENOMEM", "err != -ENODATA", 1)
			case "copied-lookup-negative":
				o = strings.Replace(o, "err = ks_cache_directory_lookup(f, node, name, length, id, found);", "err=-ENODATA; /* old full copy on every lookup */", 1)
			case "unguarded-absence-negative":
				o = strings.Replace(o, "err = directory_cache_guard(f, node);", "err=0; /* unsafe cache-only absence */", 1)
			}
			dir := t.TempDir()
			for p, b := range map[string]string{"directory_cache_actual.h": c, "directory_objects_actual.h": o, "snapshot_fetch_actual.h": f} {
				if err := os.WriteFile(filepath.Join(dir, p), []byte(b), 0600); err != nil {
					t.Fatal(err)
				}
			}
			out := filepath.Join(dir, "cache")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-pthread", "-I" + dir, "../kernel/kstqr/tests/directory_cache_memory.c", "-o", out}
			if name == "unguarded-absence-negative" {
				args = append([]string{"-DUNSAFE_GUARD_CONTROL"}, args...)
			}
			if name == "optional-error-negative" {
				args = append([]string{"-DOPTIONAL_ERROR_CONTROL"}, args...)
			}
			if name == "sanitized" {
				args = append([]string{"-fsanitize=address,undefined", "-fno-omit-frame-pointer", "-fno-pie", "-no-pie"}, args...)
			}
			if b, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("actual source compile: %v\n%s", err, b)
			}
			cmd := exec.Command(out)
			cmd.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=1:halt_on_error=1")
			b, err := cmd.CombinedOutput()
			if strings.HasSuffix(name, "-negative") {
				if err == nil {
					t.Fatalf("negative control unexpectedly passed\n%s", b)
				}
				t.Logf("negative rejected: %s", b)
				return
			}
			if err != nil || !strings.Contains(string(b), "DIRECTORY_CACHE_MEMORY_PASS") {
				t.Fatalf("actual source fixture: %v\n%s", err, b)
			}
			t.Log(string(b))
		})
	}
}
