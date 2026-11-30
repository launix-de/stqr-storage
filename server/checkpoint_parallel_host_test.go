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

func TestKernelCheckpointParallelHost(t *testing.T) {
	source, err := os.ReadFile("../kernel/kstqr/objects.c")
	if err != nil {
		t.Fatal(err)
	}
	span := func(a, b string) string {
		s := string(source)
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
	completion := span("struct ks_async_result {", "struct ks_rpc *ks_rpc_lock(")
	checkpoint := span("struct ks_fence_work {", "\nint ks_setattr(")
	for _, mode := range []string{"actual", "sanitized", "old-modern-serialization-negative"} {
		t.Run(mode, func(t *testing.T) {
			text := checkpoint
			if mode == "old-modern-serialization-negative" {
				// Restore only the old whole-call serialization, retaining the safe
				// capability/framing selection so the negative proves the intended cause.
				text = strings.Replace(text, " mutex_lock(&f->rpc[0].lock);\n /* Modern", " mutex_lock(&f->sync_lock);\n mutex_lock(&f->rpc[0].lock);\n /* Modern", 1)
				text = strings.Replace(text, "  sq_free(result.data);\n  return err;", "  sq_free(result.data);\n  mutex_unlock(&f->sync_lock);\n  return err;", 1)
				text = strings.Replace(text, " mutex_unlock(&f->rpc[0].lock);\n mutex_lock(&f->sync_lock);\n err = stqr_fence_reset", " mutex_unlock(&f->rpc[0].lock);\n err = stqr_fence_reset", 1)
				if text == checkpoint {
					t.Fatal("negative did not restore serialization")
				}
			}
			dir := t.TempDir()
			for name, body := range map[string]string{"checkpoint_result_actual.h": completion, "checkpoint_actual.h": text} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			binary := filepath.Join(dir, "checkpoint")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-pthread", "-g", "-O1", "-I" + dir, "../kernel/kstqr/tests/checkpoint_parallel.c", "-o", binary}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command("cc", args...).CombinedOutput(); err != nil {
				t.Fatalf("compile %v: %s", err, out)
			}
			out, err := exec.Command(binary).CombinedOutput()
			if mode == "old-modern-serialization-negative" {
				if err == nil || !strings.Contains(string(out), "parallel") {
					t.Fatalf("old source must fail concurrent submission: %v %s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "KSTQR_CHECKPOINT_PARALLEL_PASS") {
				t.Fatalf("actual %v: %s", err, out)
			}
			t.Logf("%s", out)
		})
	}
}
