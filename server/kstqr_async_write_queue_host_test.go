//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Execute the real submission/worker functions against a bounded two-slot
// scheduler. One outer write waits for dirty-folio completion; the second waits
// for its inode lock. The completion must run outside their occupied budget.
func TestKernelAsyncWriteQueueDependencyHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/vfs.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "struct ks_write_request {")
	if start < 0 {
		t.Fatal("missing actual async write request")
	}
	end := strings.Index(source[start:], "/* Queue contiguous windows")
	if end < 0 {
		t.Fatal("missing actual async write boundary")
	}
	body := source[start : start+end]
	old := strings.Replace(body, "queue_work(((struct ks_fs *)file_inode(job->file)->i_sb->s_fs_info)->write_queue, &job->work)", "queue_work(((struct ks_fs *)file_inode(job->file)->i_sb->s_fs_info)->read_queue, &job->work)", 1)
	if body == old {
		t.Fatal("outer write is not scheduled separately from its writeback dependency")
	}
	for _, test := range []struct {
		name, body string
		negative   bool
	}{{"actual", body, false}, {"shared-active-budget-control", old, true}} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "async_write_actual.h"), []byte(test.body), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "async-write")
			out, err := exec.Command(cc, "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-pthread", "-O2", "-I"+dir, "../kernel/kstqr/tests/async_write_queue.c", "-o", binary).CombinedOutput()
			if err != nil {
				t.Fatalf("compile actual async caller: %v\n%s", err, out)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out, err = exec.CommandContext(ctx, binary).CombinedOutput()
			if test.negative {
				if err == nil || !strings.Contains(string(out), "SATURATED_QUEUE_DEPENDENCY") {
					t.Fatalf("shared queue did not reproduce dependency cycle: %v\n%s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "SATURATED_QUEUE_PASS") {
				t.Fatalf("separate scheduling failed: %v\n%s", err, out)
			}
		})
	}
}
