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

func TestCClientPartialOwnerFrames(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	for _, sanitize := range []bool{false, true} {
		name := "plain"
		if sanitize {
			name = "sanitized"
		}
		t.Run(name, func(t *testing.T) {
			binary := filepath.Join(t.TempDir(), "partial-frame")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-g", "-pthread", "-I../client/c/include", "-I../client/c/src", "../client/c/tests/partial_owner_frame.c", "../client/c/src/posix.c", "-lcrypto", "-o", binary}
			if sanitize {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command(cc, args...).CombinedOutput(); e != nil {
				t.Fatalf("compile: %v\n%s", e, out)
			}
			cmd := exec.Command(binary, "--require-fair")
			cmd.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=1:abort_on_error=1")
			if out, e := cmd.CombinedOutput(); e != nil || !strings.Contains(string(out), "PARTIAL_OWNER_FRAME_PASS") {
				t.Fatalf("actual SDK: %v\n%s", e, out)
			}
		})
	}
}
func TestKernelReceiveDeadlineHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/port.c")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	span := func(first, last string) string {
		a := strings.Index(text, first)
		if a < 0 {
			t.Fatal(first)
		}
		b := strings.Index(text[a:], last)
		if b < 0 {
			t.Fatal(last)
		}
		return text[a : a+b]
	}
	actual := span("static void sq_receive_timer(", "static void sq_data_ready(") + span("void sq_disconnect(", "/* Wait without consuming")
	for _, name := range []string{"plain", "ubuntu-6.8", "sanitized", "early-wake-negative"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			body := actual
			if name == "early-wake-negative" {
				body = strings.Replace(body, "+msecs_to_jiffies(ms)+1", "+msecs_to_jiffies(ms)", 1)
			}
			if e := os.WriteFile(filepath.Join(dir, "receive_timer_actual.h"), []byte(body), 0600); e != nil {
				t.Fatal(e)
			}
			binary := filepath.Join(dir, "timer")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-g", "-pthread", "-I" + dir, "../kernel/kstqr/tests/receive_deadline.c", "-o", binary}
			if name == "ubuntu-6.8" {
				args = append(args, "-DLINUX_VERSION_CODE=0x060800")
			}
			if name == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command(cc, args...).CombinedOutput(); e != nil {
				t.Fatalf("compile actual timer: %v\n%s", e, out)
			}
			out, e := exec.Command(binary).CombinedOutput()
			if name == "early-wake-negative" {
				if e == nil || !strings.Contains(string(out), "progress_ms+20") {
					t.Fatalf("early timer must fail inactivity proof: %v\n%s", e, out)
				}
				return
			}
			if e != nil || !strings.Contains(string(out), "KSTQR_RECEIVE_DEADLINE_PASS") {
				t.Fatalf("actual timer lifetime: %v\n%s", e, out)
			}
		})
	}
}
