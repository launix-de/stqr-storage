// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestResumableLeaseTemporaryConnect(t *testing.T) {
	for _, ownerIsCoordinator := range []bool{true, false} {
		name := "remote-owner"
		if ownerIsCoordinator {
			name = "coordinator-owner"
		}
		t.Run(name, func(t *testing.T) { testResumableLeaseTemporaryConnect(t, ownerIsCoordinator) })
	}
}

func testResumableLeaseTemporaryConnect(t *testing.T, ownerIsCoordinator bool) {
	t.Helper()
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "wait-connect", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "wait-connect")
	ids, _, err := source.node.leaseMembers(b)
	if err != nil {
		t.Fatal(err)
	}
	if (source.node.control.ledger.node == ids[0]) != ownerIsCoordinator {
		source = target
	}
	admin := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "wait-client")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-I../client/c/include", "-I../client/c/src", "../client/c/src/core.c", "../client/c/src/posix.c", "../client/c/tests/wait_bucket.c", "-lcrypto", "-o", binary}
	if out, err := exec.CommandContext(ctx, "cc", args...).CombinedOutput(); err != nil {
		t.Fatalf("compile: %v\n%s", err, out)
	}
	for _, language := range []string{"go", "c", "js"} {
		for _, mode := range []string{"release", "acquire", "cancel", "auth", "format"} {
			t.Run(language+"/"+mode, func(t *testing.T) {
				owner, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
				if err != nil {
					t.Fatal(err)
				}
				defer owner.Close()
				if mode != "acquire" {
					if err = owner.BeginObjectLease(ctx, false); err != nil {
						t.Fatal(err)
					}
				}
				endpoint, _ := url.Parse(source.node.cfg.Node.Advertise)
				proxy := httputil.NewSingleHostReverseProxy(endpoint)
				rejected := make(chan struct{})
				var once sync.Once
				proxy.ModifyResponse = func(r *http.Response) error {
					if r.StatusCode == 503 {
						once.Do(func() { close(rejected) })
					}
					return nil
				}
				host := httptest.NewServer(proxy)
				defer host.Close()
				address := host.URL
				if mode == "acquire" {
					gateway, observed := lostLeaseReplyProxy(t, source.node.cfg.Node.Advertise, "observe-busy")
					address = gateway.URL
					stopped := make(chan struct{})
					defer close(stopped)
					go func() {
						for {
							if observed.Load() {
								once.Do(func() { close(rejected) })
								return
							}
							select {
							case <-stopped:
								return
							case <-time.After(10 * time.Millisecond):
							}
						}
					}()
				}
				password, format := admin.Password, "fs"
				if mode == "auth" {
					password += "-invalid"
				}
				if mode == "format" {
					format = "wrong-format"
				}
				done := make(chan error, 1)
				started := time.Now()
				if language == "go" {
					go func() {
						timeout := 20 * time.Second
						if mode == "cancel" {
							timeout = 150 * time.Millisecond
						}
						child, stop := context.WithTimeout(ctx, timeout)
						defer stop()
						c, e := client.Dial(child, address, admin.Username, password, client.ID(b.ID()), format)
						if c != nil {
							if mode == "acquire" {
								e = c.BeginObjectLease(child, false)
							}
							c.Close()
						}
						var status *client.StatusError
						switch mode {
						case "release", "acquire":
						case "cancel":
							var timeout net.Error
							if errors.Is(e, context.DeadlineExceeded) || errors.As(e, &timeout) && timeout.Timeout() {
								e = nil
							} else {
								e = fmt.Errorf("cancellation result: %v", e)
							}
						case "auth":
							if errors.As(e, &status) && status.Status == 401 {
								e = nil
							} else {
								e = fmt.Errorf("auth result: %v", e)
							}
						case "format":
							if errors.As(e, &status) && status.Status == 409 {
								e = nil
							} else {
								e = fmt.Errorf("format result: %v", e)
							}
						}
						done <- e
					}()
				} else {
					command := exec.CommandContext(ctx, binary)
					if language == "js" {
						command = exec.CommandContext(ctx, "node", "js_wait_bucket.mjs")
					}
					command.Env = append(os.Environ(), "STQR_TEST_URL="+address, "STQR_TEST_BUCKET="+b.ID().String(), "STQR_TEST_USER="+admin.Username, "STQR_TEST_PASSWORD="+password, "STQR_TEST_FORMAT="+format, "STQR_TEST_MODE="+mode)
					go func() {
						out, e := command.CombinedOutput()
						if e != nil {
							e = fmt.Errorf("%w: %s", e, out)
						}
						done <- e
					}()
				}
				if mode == "release" || mode == "acquire" {
					select {
					case <-rejected:
					case e := <-done:
						t.Fatalf("did not wait: %v", e)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				if mode == "acquire" {
					owner.Close()
				}
				if mode == "release" {
					if err = owner.EndObjectLease(ctx); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case err = <-done:
				case <-time.After(25 * time.Second):
					t.Fatal("dial did not finish")
				}
				if err != nil {
					t.Fatal(err)
				}
				if mode == "cancel" && time.Since(started) < 100*time.Millisecond {
					t.Fatal("temporary exclusion returned before cancellation")
				}
				if mode != "release" && mode != "acquire" {
					if err = owner.EndObjectLease(ctx); err != nil {
						t.Fatal(err)
					}
				}
				t.Log("TEMPORARY_EXCLUSION_VERIFIED", language, mode)
			})
		}
	}
}
