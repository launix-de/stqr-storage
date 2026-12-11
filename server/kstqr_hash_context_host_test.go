// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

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

func TestKernelHashContextHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required for actual-source kernel hash fixture")
	}
	// Probe only the external development dependency. Actual fixture compile
	// failures below remain fatal; do not misclassify source errors as a skip.
	probe := exec.Command(cc, "-std=c11", "-x", "c", "-", "-lcrypto", "-o", filepath.Join(t.TempDir(), "openssl-probe"))
	probe.Stdin = strings.NewReader("#include <openssl/evp.h>\nint main(void) { unsigned char out[32]; unsigned n; return EVP_Digest(\"\", 0, out, &n, EVP_sha256(), 0) != 1; }\n")
	if out, err := probe.CombinedOutput(); err != nil {
		message := string(out)
		missingHeader := strings.Contains(message, "openssl/evp.h") && (strings.Contains(message, "No such file or directory") || strings.Contains(message, "file not found"))
		missingLibrary := strings.Contains(message, "cannot find -lcrypto") || strings.Contains(message, "unable to find library -lcrypto") || strings.Contains(message, "library not found for -lcrypto")
		if missingHeader || missingLibrary {
			t.Skipf("OpenSSL development headers and libcrypto required: %s", strings.TrimSpace(message))
		}
		t.Fatalf("OpenSSL dependency probe failed: %v\n%s", err, out)
	}
	read := func(path string) string {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	span := func(source, start, end string) string {
		a := strings.Index(source, start)
		if a < 0 {
			t.Fatal("missing actual source", start)
		}
		b := strings.Index(source[a:], end)
		if b < 0 {
			t.Fatal("missing actual source end", end)
		}
		return source[a : a+b]
	}
	source := read("../kernel/kstqr/port.c")
	// Extract only the hash lifecycle. New bucket-crypto helpers share port.c,
	// but require kernel AEAD types that this focused host shim does not model.
	lifecycle := span(source, "static struct crypto_shash *sq_sha1", "struct sq_crypto_wait") +
		span(source, "static void sq_hash_stop", "void ks_queue_fence_work(")
	hash := span(source, "int sq_hash(unsigned bits,", "int sq_hmac_sha256(")
	fixture := read("../kernel/kstqr/tests/hash_context.c")
	prior := span(fixture, "static int baseline_sq_hash(", "static void reset(")
	prior = strings.Replace(prior, "static int baseline_sq_hash(", "int sq_hash(", 1)
	// The surrounding lifecycle is actual fixed code in both controls: only
	// substituting the old per-call hash function must break the allocation gate.
	for _, mode := range []string{"actual", "sanitized", "old-allocation-negative", "early-free-negative", "benchmark"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			implementation := hash
			if mode == "old-allocation-negative" {
				implementation = prior
			}
			actualLifecycle := lifecycle
			if mode == "early-free-negative" {
				actualLifecycle = strings.Replace(actualLifecycle, "destroy_workqueue(sq_fence_wq);", "sq_hash_stop(); destroy_workqueue(sq_fence_wq);", 1)
			}
			for name, body := range map[string]string{"hash_lifecycle_actual.h": actualLifecycle, "hash_actual.h": implementation} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			binary := filepath.Join(dir, "hash-context")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-O2", "-g", "-pthread", "-I" + dir, "../kernel/kstqr/tests/hash_context.c", "-lcrypto", "-o", binary}
			if mode == "sanitized" {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("compile %s: %v\n%s", mode, err, out)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			var runArgs []string
			if mode == "old-allocation-negative" {
				runArgs = []string{"negative"}
			} else if mode == "benchmark" {
				runArgs = []string{"benchmark"}
			}
			command := exec.CommandContext(ctx, binary, runArgs...)
			command.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=1:halt_on_error=1")
			out, err := command.CombinedOutput()
			if mode == "old-allocation-negative" {
				if err == nil || !strings.Contains(string(out), "steady hash allocations") {
					t.Fatalf("negative control %v:\n%s", err, out)
				}
			} else if mode == "early-free-negative" {
				if err == nil || !strings.Contains(string(out), "transform freed before queued hash drained") {
					t.Fatalf("lifetime negative %v:\n%s", err, out)
				}
			} else if err != nil {
				t.Fatalf("%s %v:\n%s", mode, err, out)
			} else if mode == "benchmark" {
				if strings.Count(string(out), "HASH_BENCH ") != 16 {
					t.Fatalf("missing baseline comparison:\n%s", out)
				}
				t.Logf("Host crypto shim comparison; not a kernel/VM throughput claim:\n%s", out)
			} else if !strings.Contains(string(out), "KSTQR_HASH_CONTEXT_PASS") {
				t.Fatalf("missing actual-source result:\n%s", out)
			}
		})
	}
}
