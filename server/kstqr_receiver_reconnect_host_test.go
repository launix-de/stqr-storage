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

func TestKernelReceiverReconnectIsolationHost(t *testing.T) {
	raw, e := os.ReadFile("../kernel/kstqr/objects.c")
	if e != nil {
		t.Fatal(e)
	}
	source := string(raw)
	span := func(a, b string) string {
		i := strings.Index(source, a)
		if i < 0 {
			t.Fatal(a)
		}
		j := strings.Index(source[i:], b)
		if j < 0 {
			t.Fatal(b)
		}
		return source[i : i+j]
	}
	worker := span("static int ks_reconnect_owner_wait(struct ks_fs *,", "struct ks_async_result {")
	helper := span("static int ks_reconnect_owner_wait(struct ks_fs *f,", "/* Software contract:")
	for _, mode := range []string{"actual", "inline-wait-negative", "unbounded-drain-negative"} {
		t.Run(mode, func(t *testing.T) {
			code := worker + helper
			if mode == "inline-wait-negative" {
				old := "ks_queue_fence_work(&rpc->reconnect);"
				if !strings.Contains(code, old) {
					t.Fatal("missing schedule")
				}
				code = strings.Replace(code, old, "ks_reconnect_wait(rpc->fs,rpc->client); /* old inline receiver wait */", 1)
			}
			if mode == "unbounded-drain-negative" {
				once := "result = rpc->client ? stqr_poll(rpc->client, 0) : 0;"
				if !strings.Contains(code, once) {
					t.Fatal("missing poll sweep")
				}
				code = strings.Replace(code, once, "do { "+once+" } while(result>0);", 1)
			}
			dir := t.TempDir()
			if e := os.WriteFile(filepath.Join(dir, "receiver_actual.h"), []byte(code), 0600); e != nil {
				t.Fatal(e)
			}
			binary := filepath.Join(dir, "receiver")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-g", "-pthread", "-I" + dir, "../kernel/kstqr/tests/receiver_reconnect.c", "-o", binary}
			if mode == "actual" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
				t.Fatalf("build %v: %s", e, out)
			}
			out, e := exec.Command(binary).CombinedOutput()
			if mode != "actual" {
				expected := map[string]string{"inline-wait-negative": "!receiver_running", "unbounded-drain-negative": "stream_remaining>0"}[mode]
				if e == nil || !strings.Contains(string(out), expected) {
					t.Fatalf("negative %v: %s", e, out)
				}
			} else if e != nil || !strings.Contains(string(out), "KSTQR_RECEIVER_RECONNECT_PASS") {
				t.Fatalf("actual %v: %s", e, out)
			}
		})
	}
}
