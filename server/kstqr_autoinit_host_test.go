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

func TestKernelAutomaticInitializationHost(t *testing.T) {
	raw, e := os.ReadFile("../kernel/kstqr/objects.c")
	if e != nil {
		t.Fatal(e)
	}
	s := string(raw)
	a := strings.Index(s, "int ks_open_root(")
	if a < 0 {
		t.Fatal("actual initialization helper missing")
	}
	z := strings.Index(s[a:], "int ks_create(")
	if z < 0 {
		t.Fatal("helper end")
	}
	actual := s[a : a+z]
	for _, mode := range []string{"actual", "sanitized", "old-explicit-init-negative"} {
		t.Run(mode, func(t *testing.T) {
			body := actual
			if mode == "old-explicit-init-negative" {
				body = `int ks_open_root(struct ks_fs*f,u32 uid,u32 gid,const char*w,struct ks_snapshot*r){(void)uid;(void)gid;(void)w;return ks_snapshot(f,ks_root_id,r);}`
			}
			dir := t.TempDir()
			if e := os.WriteFile(filepath.Join(dir, "autoinit_actual.h"), []byte(body), 0600); e != nil {
				t.Fatal(e)
			}
			bin := filepath.Join(dir, "autoinit")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-O1", "-g", "-I" + dir, "../kernel/kstqr/tests/autoinit.c", "-o", bin}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
				t.Fatalf("compile %v: %s", e, out)
			}
			out, e := exec.Command(bin).CombinedOutput()
			if mode == "old-explicit-init-negative" {
				if e == nil || !strings.Contains(string(out), "Assertion") {
					t.Fatalf("negative %v: %s", e, out)
				}
			} else if e != nil || !strings.Contains(string(out), "KSTQR_AUTOINIT_PASS") {
				t.Fatalf("actual %v: %s", e, out)
			} else {
				t.Log(string(out))
			}
		})
	}
}
