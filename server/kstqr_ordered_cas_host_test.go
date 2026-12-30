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

func TestKernelOrderedCASCacheHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	read := func(path string) string {
		raw, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		return string(raw)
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
	helper := span(read("../kernel/kstqr/cache.c"), "/* Caller owns the shared SDK framing lock.", "int ks_cache_peek(")
	cas := span(read("../kernel/kstqr/objects.c"), "static int cas_object(", "/* One deletion attempt;")
	for _, name := range []string{"plain", "sanitized", "bytes-only-negative", "old-pre-forget-negative"} {
		t.Run(name, func(t *testing.T) {
			h, c := helper, cas
			if name == "bytes-only-negative" {
				h = strings.Replace(h, "matches = stqr_subscription_scope_matches(c->client, e->subscription, scope);", "matches = true; /* unsafe bytes-only control */", 1)
			}
			if name == "old-pre-forget-negative" {
				c = strings.Replace(c, "if (!ordered)\n\t\tks_cache_forget(f, id);", "ks_cache_forget(f, id); /* old unconditional pre-forget */", 1)
			}
			dir := t.TempDir()
			for path, body := range map[string]string{"ordered_cache_actual.h": h, "ordered_cas_actual.h": c} {
				if err := os.WriteFile(filepath.Join(dir, path), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			outpath := filepath.Join(dir, "cas")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-I" + dir, "../kernel/kstqr/tests/ordered_cas_cache.c", "-o", outpath}
			if name == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile %v: %s", err, out)
			}
			cmd := exec.Command(outpath)
			cmd.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=1")
			out, err := cmd.CombinedOutput()
			if strings.HasSuffix(name, "negative") {
				if err == nil || !strings.Contains(string(out), map[string]string{"bytes-only-negative": "fs.forgets==expected_forgets", "old-pre-forget-negative": "active->forgets==0"}[name]) {
					t.Fatalf("negative %v: %s", err, out)
				}
				return
			}
			if err != nil || !strings.Contains(string(out), "KSTQR_ORDERED_CAS_CACHE_PASS") {
				t.Fatalf("actual source %v: %s", err, out)
			}
			t.Log(string(out))
		})
	}
}

// Exercise the actual C owner-binding comparison, not the kernel mock accessor.
func TestCOrderedMutationScopeNegative(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	dir := t.TempDir()
	for _, path := range []string{"src/core.c", "src/encrypted.c", "src/async.c", "src/port.h", "src/udp.h", "src/posix.c", "include/stqr.h", "tests/async_state.c"} {
		raw, e := os.ReadFile(filepath.Join("../client/c", path))
		if e != nil {
			t.Fatal(e)
		}
		if path == "src/core.c" {
			old := "return b->scope_session==scope->session;"
			if !strings.Contains(string(raw), old) {
				t.Fatal("missing exact scope guard")
			}
			raw = []byte(strings.Replace(string(raw), old, "return 1; /* unsafe no-session-match control */", 1))
		}
		target := filepath.Join(dir, path)
		if err = os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(target, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	binary := filepath.Join(dir, "state")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-but-set-variable", "-O1", "-I" + filepath.Join(dir, "include"), "-I" + filepath.Join(dir, "src"), filepath.Join(dir, "tests/async_state.c"), filepath.Join(dir, "src/posix.c"), "-lcrypto", "-o", binary}
	if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
		t.Fatalf("compile control %v: %s", err, out)
	}
	out, err := exec.Command(binary).CombinedOutput()
	if err == nil || !strings.Contains(string(out), "scope.session==2&&!stqr_subscription_scope_matches") {
		t.Fatalf("scope guard control %v: %s", err, out)
	}
}
