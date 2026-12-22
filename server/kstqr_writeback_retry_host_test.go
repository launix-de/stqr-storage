// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func TestKernelWritebackRetryHost(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "retry")
	if out, err := exec.Command("cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "../kernel/kstqr/tests/writeback_retry.c", "-o", binary).CombinedOutput(); err != nil {
		t.Fatalf("build retry test: %v %s", err, out)
	}
	if out, err := exec.Command(binary).CombinedOutput(); err != nil {
		t.Fatalf("writeback backoff: %v %s", err, out)
	}
}
