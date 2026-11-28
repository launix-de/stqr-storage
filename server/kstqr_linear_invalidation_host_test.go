//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestKernelLinearInvalidationHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/vfs.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "static void ks_invalidation_worker(")
	if start < 0 {
		t.Fatal("actual worker missing")
	}
	end := strings.Index(source[start:], "static struct inode *ks_alloc_inode(")
	if end < 0 {
		t.Fatal("actual worker boundary missing")
	}
	body := source[start : start+end]
	evictStart := strings.Index(source, "static void ks_evict(")
	if evictStart < 0 {
		t.Fatal("actual eviction missing")
	}
	evictEnd := strings.Index(source[evictStart:], "static void ks_close_lower(")
	if evictEnd < 0 {
		t.Fatal("actual eviction boundary missing")
	}
	eviction := source[evictStart : evictStart+evictEnd]
	legacy, err := os.ReadFile("../kernel/kstqr/tests/linear_invalidation_legacy.h")
	if err != nil {
		t.Fatal(err)
	}
	a := strings.Index(body, "\t\t/* The retained anchor")
	b := strings.LastIndex(body, "\n\t}\n}")
	old := string(legacy)
	c := strings.Index(old, "\t\tfor (;;) {")
	if a < 0 || b < a || c < 0 {
		t.Fatal("missing actual/legacy sweep boundaries")
	}
	old = body[:a] + old[c:] + body[b:]
	for _, scenario := range []string{"actual", "old-quadratic-negative", "sanitized"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			text := body
			if scenario == "old-quadratic-negative" {
				text = old
			}
			if err := os.WriteFile(filepath.Join(dir, "linear_invalidation_actual.h"), []byte(text+eviction), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "linear-invalidation")
			args := []string{"-std=gnu11", "-Wall", "-Wextra", "-Werror", "-I" + dir, "../kernel/kstqr/tests/linear_invalidation.c", "-o", binary}
			if scenario == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if output, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile actual worker: %v\n%s", err, output)
			}
			for mode := 0; mode < 3; mode++ {
				run := exec.Command(binary, strconv.Itoa(mode))
				if scenario == "sanitized" {
					run.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=0")
				}
				output, err := run.CombinedOutput()
				if scenario == "old-quadratic-negative" {
					if err == nil || !strings.Contains(string(output), "NONLINEAR_SWEEP") {
						t.Fatalf("old worker did not fail linear visit bound: %v\n%s", err, output)
					}
					t.Log(strings.TrimSpace(string(output)))
				} else if err != nil || !strings.Contains(string(output), "KSTQR_LINEAR_INVALIDATION_PASS") {
					t.Fatalf("actual worker mode%d: %v\n%s", mode, err, output)
				} else {
					t.Log(string(output))
				}
			}
		})
	}
}
