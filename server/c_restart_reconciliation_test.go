// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func buildReconciliationC(t *testing.T, source string) string {
	t.Helper()
	cc, e := exec.LookPath("cc")
	if e != nil {
		t.Skip("C compiler required")
	}
	root, e := filepath.Abs("../client/c")
	if e != nil {
		t.Fatal(e)
	}
	binary := filepath.Join(t.TempDir(), "reconcile")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-Wpedantic", "-O1", "-g", "-I" + filepath.Join(root, "include"), "-I" + filepath.Join(root, "src"), filepath.Join(root, "tests", source), filepath.Join(root, "src/posix.c"), "-lcrypto", "-pthread", "-o", binary}
	if os.Getenv("STQR_C_SANITIZE") == "1" {
		args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
	}
	if out, e := exec.Command(cc, args...).CombinedOutput(); e != nil {
		t.Fatalf("build %v: %s", e, out)
	}
	return binary
}
func TestCUncertaintyOwnedTickets(t *testing.T) {
	binary := buildReconciliationC(t, "restart_reconciliation.c")
	out, e := exec.Command(binary).CombinedOutput()
	if e != nil || !strings.Contains(string(out), "C_RESTART_RECONCILIATION_PASS") {
		t.Fatalf("registry %v: %s", e, out)
	}
	t.Log(string(out))
}
func TestCOwnerReconnectDoesNotBlockHealthyOwner(t *testing.T) {
	binary := buildReconciliationC(t, "owner_reconnect.c")
	s, b := cTestHost(t)
	addTestVolume(t, s, "owners", "hdd", 16<<20)
	bucket, _ := createProtocolBucket(t, s, "owners")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var upgrades atomic.Int32
	handler := s.Handler()
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/ws" && upgrades.Add(1) == 2 {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer a.Close()
	b.Start()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	auth := s.cfg.Auth.BootstrapAdmin
	cmd.Env = append(os.Environ(), "STQR_OWNER_A="+a.URL, "STQR_OWNER_B="+b.URL, "STQR_TEST_USER="+auth.Username, "STQR_TEST_PASSWORD="+auth.Password, "STQR_TEST_BUCKET="+bucket.ID().String())
	stdin, e := cmd.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	scanner := bufio.NewScanner(stdout)
	progress := false
	var lines []string
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if line == "A_WAIT_STARTED" {
			select {
			case <-entered:
			case <-ctx.Done():
				unblock()
				t.Error("A never reached gated upgrade")
			}
			stdin.Write([]byte{'g'})
		}
		if line == "B_PROGRESS_WITH_A_BLOCKED" {
			progress = true
			unblock()
		}
	}
	unblock()
	stdin.Close()
	e = cmd.Wait()
	if e != nil || !progress {
		t.Fatalf("owner isolation %v progress=%v output=%q stderr=%s", e, progress, lines, stderr.String())
	}
	t.Log(strings.Join(lines, "\n"))
}

func TestKernelRedoReconciliationHost(t *testing.T) {
	raw, e := os.ReadFile("../kernel/kstqr/redo.c")
	if e != nil {
		t.Fatal(e)
	}
	source := string(raw)
	start := strings.Index(source, "struct ks_edit_completion {")
	end := strings.Index(source, "static int edit_complete(")
	if start < 0 || end < start {
		t.Fatal("source boundaries")
	}
	source = source[start:end]
	for _, negative := range []bool{false, true} {
		t.Run(map[bool]string{false: "actual", true: "blind-put-negative"}[negative], func(t *testing.T) {
			body := source
			if negative {
				body = strings.Replace(body, "if (job->uncertain) {", "if (false && job->uncertain) {", 1)
				if body == source {
					t.Fatal("missing uncertain completion branch")
				}
			}
			dir := t.TempDir()
			if e := os.WriteFile(filepath.Join(dir, "redo_actual.h"), []byte(body), 0600); e != nil {
				t.Fatal(e)
			}
			binary := filepath.Join(dir, "redo")
			args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-I" + dir, "../kernel/kstqr/tests/redo_reconciliation.c", "-o", binary}
			if !negative {
				args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
			}
			if out, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
				t.Fatalf("build %v: %s", e, out)
			}
			out, e := exec.Command(binary).CombinedOutput()
			if negative {
				if e == nil || !strings.Contains(string(out), "put_calls==1") {
					t.Fatalf("negative %v: %s", e, out)
				}
			} else if e != nil || !strings.Contains(string(out), "KSTQR_REDO_RECONCILIATION_PASS") {
				t.Fatalf("actual %v: %s", e, out)
			}
		})
	}
}

func TestCLiveUnknownRequestAcrossTwoDaemonRestarts(t *testing.T) {
	if trustedWritebackOSBoot() == ([16]byte{}) {
		t.Skip("trusted OS boot unavailable")
	}
	binary := buildReconciliationC(t, "restart_reconciliation_live.c")
	s, host := cTestHost(t)
	path := s.configPath
	addTestVolume(t, s, "live-reconcile", "hdd", 16<<20)
	bucket, _ := createProtocolBucket(t, s, "live-reconcile")
	if _, e := bucket.Put(context.Background(), quotaPrincipal(t, s), [32]byte{111}, []byte("before"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); e != nil {
		t.Fatal(e)
	}
	var active atomic.Pointer[Server]
	active.Store(s)
	host.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { active.Load().Handler().ServeHTTP(w, r) })
	host.Start()
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	auth := s.cfg.Auth.BootstrapAdmin
	cmd.Env = append(os.Environ(), "STQR_TEST_URL="+host.URL, "STQR_TEST_USER="+auth.Username, "STQR_TEST_PASSWORD="+auth.Password, "STQR_TEST_BUCKET="+bucket.ID().String())
	stdin, e := cmd.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	scanner := bufio.NewScanner(stdout)
	var lines []string
	rounds := 0
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		switch line {
		case "MUTATION_SENT":
			for {
				raw, _, err := bucket.Get(ctx, quotaPrincipal(t, s), [32]byte{111})
				if err == nil && string(raw) == "after" {
					break
				}
				select {
				case <-ctx.Done():
					t.Error("actual mutation not observed")
				case <-time.After(time.Millisecond):
					continue
				}
				break
			}
			stdin.Write([]byte{'d'})
		case "PROVED_CURRENT_STATE":
			stdin.Write([]byte{'d'})
		case "DISCONNECTED_1", "DISCONNECTED_2":
			oldBoot, oldEpoch := s.boot, s.writeMarkEpoch()
			counts := map[*volume.Volume]uint64{}
			for _, m := range s.volumes {
				counts[m.store] = m.store.IOStats().SyncOps
			}
			if e = s.Close(); e != nil {
				t.Error(e)
				cancel()
				break
			}
			for v, before := range counts {
				if v.IOStats().SyncOps != before {
					t.Error("daemon Close forced Sync")
				}
			}
			next, err := openTestNode(Options{ConfigPath: path})
			if err != nil {
				t.Error(err)
				cancel()
				break
			}
			s = next
			t.Cleanup(func() { next.Close() })
			active.Store(s)
			if s.boot == oldBoot || s.writeMarkEpoch() != oldEpoch || !s.writeEpochRestored {
				t.Error("native cut not restored exactly")
			}
			rounds++
			stdin.Write([]byte{'r'})
		}
	}
	stdin.Close()
	e = cmd.Wait()
	if e != nil || rounds != 2 || !strings.Contains(strings.Join(lines, "\n"), "C_LIVE_RESTART_RECONCILIATION_PASS") {
		t.Fatalf("live reconciliation %v rounds=%d output=%q stderr=%s", e, rounds, lines, stderr.String())
	}
	t.Log(strings.Join(lines, "\n"))
}
