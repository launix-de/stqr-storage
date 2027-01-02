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

// Run the actual close callbacks with publication held back by the scheduler.
// Closing must return while the worker still owns the inode and orphan guard.
func TestKernelAsyncCloseLifetimeHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/vfs.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	section := func(start, end string) string {
		a := strings.Index(source, start)
		if a < 0 {
			t.Fatal("missing", start)
		}
		b := strings.Index(source[a:], end)
		if b < 0 {
			t.Fatal("missing", end)
		}
		return source[a : a+b]
	}
	body := section("struct ks_file_handle {", "/* Only open groups") +
		section("static int ks_fsync(", "static void ks_put_reference(") +
		section("static bool ks_close_busy(", "void ks_schedule_orphans(")
	old := strings.Replace(body, "return file_check_and_advance_wb_err(file);", "return file_write_and_wait_range(file, 0, LLONG_MAX);", 1)
	if old == body {
		t.Fatal("missing nonwaiting flush callback")
	}
	for _, test := range []struct {
		name, body string
		negative   bool
	}{{"actual", body, false}, {"blocking-close-control", old, true}} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "close_actual.h"), []byte(test.body), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "close-test")
			out, err := exec.Command(cc, "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-O2", "-I"+dir, "../kernel/kstqr/tests/async_close.c", "-o", binary).CombinedOutput()
			if err != nil {
				t.Fatalf("compile actual close callbacks: %v\n%s", err, out)
			}
			out, err = exec.Command(binary).CombinedOutput()
			if test.negative {
				if err == nil || !strings.Contains(string(out), "CLOSE_WAITED_FOR_PUBLICATION") {
					t.Fatalf("old callback failed to reproduce blocking: %v\n%s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "ASYNC_CLOSE_PASS") {
				t.Fatalf("close lifetime regression: %v\n%s", err, out)
			}
		})
	}
}
