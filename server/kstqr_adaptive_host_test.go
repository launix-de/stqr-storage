// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func TestKernelAdaptivePolicyHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	probe := filepath.Join(t.TempDir(), "adaptive")
	if out, err := exec.Command(cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "../kernel/kstqr/tests/adaptive_policy.c", "-o", probe).CombinedOutput(); err != nil {
		t.Fatalf("compile: %v\n%s", err, out)
	}
	if out, err := exec.Command(probe).CombinedOutput(); err != nil {
		t.Fatalf("policy: %v\n%s", err, out)
	}
}
