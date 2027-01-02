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

func TestKernelInotifyLocalMutationMaskHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/notify.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "static bool ks_notify_content_changed(")
	end := strings.Index(source, "u32 ks_notify_local_mask(")
	if start < 0 || end <= start {
		t.Fatal("missing actual notification comparison")
	}
	body := source[start:end]
	old := strings.Replace(body, "return ks_notify_node_mask(old, new) & ~local_mask;", "if (local_mask) return 0; /* old all-or-nothing suppression */\n return ks_notify_node_mask(old, new);", 1)
	if old == body {
		t.Fatal("missing event-class suppression")
	}
	for _, tc := range []struct {
		name, body string
		negative   bool
	}{{"actual", body, false}, {"old-local-flag", old, true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "inotify_actual.h"), []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			outpath := filepath.Join(dir, "mask-test")
			out, err := exec.Command(cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-I"+dir, "../kernel/kstqr/tests/inotify_local_mask.c", "-o", outpath).CombinedOutput()
			if err != nil {
				t.Fatalf("compile actual mask: %v\n%s", err, out)
			}
			out, err = exec.Command(outpath).CombinedOutput()
			if tc.negative {
				if err == nil || !strings.Contains(string(out), "remote chmod must survive local write") {
					t.Fatalf("old suppression failed to reproduce: %v\n%s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "INOTIFY_LOCAL_MASK_PASS") {
				t.Fatalf("event mask regression: %v\n%s", err, out)
			}
		})
	}
}
