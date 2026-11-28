//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKernelOverlayRootStampsHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	read := func(name string) string {
		t.Helper()
		raw, e := os.ReadFile(name)
		if e != nil {
			t.Fatal(e)
		}
		return string(raw)
	}
	cache := read("../kernel/kstqr/cache.c")
	overlay := read("../kernel/kstqr/overlay.c")
	span := func(source, start, end string) string {
		t.Helper()
		a := strings.Index(source, start)
		if a < 0 {
			t.Fatal("missing actual function", start)
		}
		b := strings.Index(source[a:], end)
		if b < 0 {
			t.Fatal("missing actual boundary", end)
		}
		return source[a : a+b]
	}
	stamp := span(cache, "bool ks_cache_stamp_bytes(", "bool ks_cache_stamp_current(")
	stamp += span(cache, "bool ks_cache_stamp_current(", "/* Caller owns the shared SDK framing lock.")
	acquire := span(overlay, "static struct ks_overlay_state *ov_cached_state(", "static int ov_state_once(")
	cached := span(overlay, "static int ks_overlay_snapshot_cached(", "\nint ks_overlay_snapshot(")
	once := span(overlay, "static int ov_state_once(", "static int ov_state(")
	early := span(once, "\ts = ov_cached_state(f);", "\t// Resolve the same STFL/STFT intent")
	caller := "static int test_foreground_fast(struct ks_fs *f, struct ks_overlay_state **out) { struct ks_overlay_state *s;\n" + early + "slow_reads++;return -ENODATA;\n}\n"
	// The certificate must describe fully validated immutable bytes, not a
	// pre-read STFL marker or an optimistic stamp taken after publication.
	capture := strings.Index(once, "s->root_stamp_valid = ks_cache_stamp_bytes(")
	if capture < strings.Index(once, "err = ov_decode(") || capture > strings.Index(once, "f->overlay_state = s;") {
		t.Fatal("stamp must follow guarded decode and precede publication")
	}
	edit := span(overlay, "static int ov_edit(", "static int ov_publish(")
	if strings.Contains(edit, "root_stamp") {
		t.Fatal("mutable edit inherits immutable certificate")
	}
	for _, scenario := range []string{"fixed", "legacy-root-copy-negative", "sanitized"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			body := stamp + acquire + caller
			if scenario != "legacy-root-copy-negative" {
				body += cached
			}
			if err := os.WriteFile(filepath.Join(dir, "overlay_stamp_actual.h"), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "overlay-stamps")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + dir, "-I../kernel/kstqr/tests", "../kernel/kstqr/tests/overlay_stamps.c", "-o", binary}
			if scenario == "legacy-root-copy-negative" {
				args = append(args, "-DLEGACY_SOURCE")
			}
			if scenario == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			cmd := exec.Command(cc, args...)
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("compile actual stamp/cached callers: %v\n%s", err, output)
			}
			run := exec.Command(binary)
			if scenario == "sanitized" {
				// LeakSanitizer cannot inspect threads under the sandbox tracer;
				// ASan/UBSan remain enabled for the actual pointer/algorithm checks.
				run.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=0")
			}
			output, err := run.CombinedOutput()
			if scenario == "legacy-root-copy-negative" {
				if err == nil || !strings.Contains(string(output), "root_copies==0") {
					t.Fatalf("legacy caller did not demonstrate repeated root copies: %v\n%s", err, output)
				}
				t.Log("Exact pre-change cached caller fails warm-root zero-copy assertion")
			} else if err != nil || !strings.Contains(string(output), "KSTQR_OVERLAY_STAMPS_PASS") {
				t.Fatalf("actual stamped overlay caller: %v\n%s", err, output)
			} else {
				t.Log(string(output))
			}
		})
	}
}
