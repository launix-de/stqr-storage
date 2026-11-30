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

func TestKernelSharedCacheRecoveryHost(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required")
	}
	raw, err := os.ReadFile("../kernel/kstqr/cache.c")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	span := func(start, end string) string {
		a := strings.Index(source, start)
		if a < 0 {
			t.Fatal("missing actual function", start)
		}
		b := strings.Index(source[a:], end)
		if b < 0 {
			t.Fatal("missing actual boundary", end)
		}
		return source[a : a+b]
	}
	prefix := span("static void subscribe_completed(", "static u32 object_hash(")
	update := span("static void update(", "/* Caller holds wire.")
	copyEntry := span("static int copy_entry(", "/* Certify only the bytes")
	get := span("int ks_cache_get(", "/* Caller owns the shared RPC framing lock.")
	oldGate := "if (!c->available)"
	newGate := "if (READ_ONCE(f->stopping) ||\n\t    !(stqr_capabilities(c->client) & STQR_CAP_SUBSCRIPTIONS) ||\n\t    (!c->available && !c->shared))"
	if !strings.Contains(get, newGate) || !strings.Contains(update, "e->early = true;") {
		t.Fatal("missing precise recovery/loss guards for negative controls")
	}

	for _, name := range []string{"plain", "sanitized", "old-unavailable-gate-negative", "old-loss-handler-negative", "invalid-ready-resurrection-negative", "old-root-victim-negative", "old-entry-cap-negative"} {
		sanitize := name == "sanitized"
		actual := prefix + update + copyEntry + get
		if name == "old-unavailable-gate-negative" {
			actual = prefix + update + copyEntry + strings.Replace(get, newGate, oldGate, 1)
		}
		if name == "old-loss-handler-negative" {
			actual = prefix + strings.Replace(update, "e->early = true;", "/* Old NULL handler did not reject an in-flight ACK. */", 1) + copyEntry + get
		}
		if name == "invalid-ready-resurrection-negative" {
			guard := "if (e->valid && u->cursor"
			if !strings.Contains(update, guard) {
				t.Fatal("missing ready-update validity guard")
			}
			// Deliberate single-guard mutation, not a historical source claim.
			actual = prefix + strings.Replace(update, guard, "if (u->cursor", 1) + copyEntry + get
		}
		if name == "old-entry-cap-negative" {
			guard := "e = (sizeof(*e) > c->fs->cache_budget - c->bytes)"
			if !strings.Contains(actual, guard) {
				t.Fatal("missing byte-only admission guard")
			}
			actual = strings.Replace(actual, guard, "e = (c->count >= 2048 || sizeof(*e) > c->fs->cache_budget - c->bytes)", 1)
		}
		if name == "old-root-victim-negative" {
			begin := strings.Index(actual, "\t\t/* Overlay namespace proofs")
			if begin < 0 {
				t.Fatal("missing root pressure selection")
			}
			end := strings.Index(actual[begin:], "\n\t\tmutex_unlock(&c->lock);")
			if end < 0 {
				t.Fatal("missing root selection boundary")
			}
			actual = actual[:begin] + actual[begin+end:]
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "shared_cache_recovery_actual.h"), []byte(actual), 0600); err != nil {
				t.Fatal(err)
			}
			binary := filepath.Join(dir, "cache-recovery")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + dir, "../kernel/kstqr/tests/shared_cache_recovery.c", "-o", binary}
			if sanitize {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, err := exec.Command(cc, args...).CombinedOutput(); err != nil {
				t.Fatalf("actual cache compile: %v\n%s", err, out)
			}
			run := exec.Command(binary)
			if sanitize {
				run.Env = append(os.Environ(), "ASAN_OPTIONS=detect_leaks=0")
			}
			out, err := run.CombinedOutput()
			if strings.HasSuffix(name, "negative") {
				want := "!get(2)"
				if name == "old-entry-cap-negative" {
					want = "c.count==3000"
				}
				if name == "old-loss-handler-negative" {
					want = "get(3)==-ENODATA"
				}
				if name == "invalid-ready-resurrection-negative" {
					want = "!old->valid && old->raw==NULL"
				}
				if name == "old-root-victim-negative" {
					want = "root && root->valid"
				}
				if err == nil || !strings.Contains(string(out), want) {
					t.Fatalf("source guard control did not fail intended assertion %q: %v\n%s", want, err, out)
				}
				t.Logf("Source guard control fails %s", want)
				return
			}
			if err != nil || !strings.Contains(string(out), "KSTQR_SHARED_CACHE_RECOVERY_PASS") {
				t.Fatalf("actual cache recovery: %v\n%s", err, out)
			}
			t.Log(string(out))
		})
	}
}
