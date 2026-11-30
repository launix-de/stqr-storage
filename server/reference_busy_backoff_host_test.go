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

func TestKernelReferenceBusyBackoffHost(t *testing.T) {
	compiler, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("POSIX C compiler is required")
	}
	source, err := os.ReadFile("../kernel/kstqr/reference_redo.c")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"actual", "sanitized", "old-one-ms-negative"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			text := string(source)
			if mode == "old-one-ms-negative" {
				for _, call := range []string{"ks_reference_busy_pause(&pin_delay)", "ks_reference_busy_pause(&claim_delay)"} {
					if !strings.Contains(text, call) {
						t.Fatalf("missing actual busy loop: %s", call)
					}
					text = strings.ReplaceAll(text, call, "sq_pause(1)")
				}
				text = strings.ReplaceAll(text, "unsigned depth = 0, pin_delay = 1;", "unsigned depth = 0;")
				text = strings.ReplaceAll(text, "\n\t\tpin_delay = 1;", "")
				text = strings.ReplaceAll(text, "\n\t\t\tunsigned claim_delay = 1;", "")
			}
			header := filepath.Join(dir, "reference-redo.h")
			if err := os.WriteFile(header, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "reference-busy")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-parameter", "-Wno-unused-function", "-Wno-unused-but-set-variable", "-pthread", "-DREFERENCE_REDO_SOURCE=\"" + header + "\"", "../kernel/kstqr/tests/reference_busy_backoff.c", "-o", binary}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer", "-g")
			}
			if output, err := exec.Command(compiler, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile: %v\n%s", err, output)
			}
			output, err := exec.Command(binary).CombinedOutput()
			if mode == "old-one-ms-negative" {
				if err == nil || !strings.Contains(string(output), "probes < 80") {
					t.Fatalf("old source must fail probe/backoff oracle: %v\n%s", err, output)
				}
			} else if err != nil || !strings.Contains(string(output), "KSTQR_REFERENCE_BUSY_BACKOFF_PASS") {
				t.Fatalf("actual helper: %v\n%s", err, output)
			}
			t.Logf("%s", output)
		})
	}
}
