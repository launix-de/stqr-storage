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

func TestKernelOrphanWakeHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/orphans.c")
	if err != nil {
		t.Fatal(err)
	}
	vfs, err := os.ReadFile("../kernel/kstqr/vfs.c")
	if err != nil {
		t.Fatal(err)
	}
	span := func(s, start, end string) string {
		a := strings.Index(s, start)
		if a < 0 {
			t.Fatal(start)
		}
		b := strings.Index(s[a:], end)
		if b < 0 {
			t.Fatal(end)
		}
		return s[a : a+b]
	}
	helpers := span(string(raw), "struct ks_orphan_waiter {", "static int orphan_root(")
	collect := string(raw[strings.Index(string(raw), "int ks_collect_orphans("):])
	worker := span(string(vfs), "static void ks_orphan_worker(", "static const struct address_space_operations ks_aops")
	release := span(string(vfs), "static void ks_release_reference(", "static void ks_retire_reference(")
	for _, name := range []string{"plain", "sanitized", "old-close-wake-negative"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			r := release
			if name == "old-close-wake-negative" {
				r = strings.Replace(r, "ks_orphan_released(f, ref->id);", "ks_schedule_orphans(f);", 1)
			}
			for p, s := range map[string]string{"orphan_wait_actual.h": helpers, "orphan_collect_actual.h": collect, "orphan_release_actual.h": r, "orphan_worker_actual.h": worker} {
				if err := os.WriteFile(filepath.Join(dir, p), []byte(s), 0600); err != nil {
					t.Fatal(err)
				}
			}
			binary := filepath.Join(dir, "wake")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-misleading-indentation", "-I" + dir, "../kernel/kstqr/tests/orphan_wake.c", "-o", binary}
			if name == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile %v: %s", err, out)
			}
			cmd := exec.Command(binary)
			cmd.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=1")
			out, err := cmd.CombinedOutput()
			if name == "old-close-wake-negative" {
				if err == nil || !strings.Contains(string(out), "f.kicks == 0 && claims == 1") {
					t.Fatalf("old close control %v: %s", err, out)
				}
				t.Log("old unconditional close wake fails unrelated-close assertion")
				return
			}
			if err != nil || !strings.Contains(string(out), "KSTQR_ORPHAN_WAKE_PASS") {
				t.Fatalf("wake invariants %v: %s", err, out)
			}
			t.Log(string(out))
		})
	}
}
