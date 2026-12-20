// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func provisioningRecord(t *testing.T, phase string) (string, client.ID, client.ID, client.ID) {
	t.Helper()
	user, upper, lower := client.ID{1}, client.ID{2}, client.ID{3}
	fields := map[string]string{"user": user.String(), "upper": upper.String(), "lower": lower.String(), "mode": "overlay"}
	if phase != "" {
		fields["upper_creation"] = phase
		fields["user_creation"] = sessionUserNotStarted
	}
	path := filepath.Join(t.TempDir(), "boot.json")
	raw, _ := json.Marshal(fields)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path, user, upper, lower
}

func absentUpperServer(t *testing.T, lateUser ...bool) (config, *atomic.Int32) {
	t.Helper()
	mutations := new(atomic.Int32)
	var userDeletes atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, "admin", "test") {
			return
		}
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		r.Body.Close()
		m, err := client.DecodeMessage(raw)
		if err != nil {
			t.Error(err)
			http.Error(w, "bad message", 400)
			return
		}
		mutations.Add(1)
		status := 200
		if m.Opcode == client.UserDelete || m.Opcode == client.BucketDelete {
			status = 404
		}
		if m.Opcode == client.UserDelete && len(lateUser) > 0 && lateUser[0] && userDeletes.Add(1) > 1 {
			status = 200
		}
		w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(status, nil, "not found")}))
	}))
	t.Cleanup(host.Close)
	return config{URI: host.URL, Username: "admin", Password: "test"}, mutations
}

func TestSessionCleanupDistinguishesUnsubmittedUpperFromUnknownOutcome(t *testing.T) {
	for _, phase := range []string{sessionUpperNotStarted, sessionUpperStarted, "", "invalid"} {
		name := phase
		if name == "" {
			name = "legacy-unknown"
		}
		t.Run(name, func(t *testing.T) {
			path, user, upper, lower := provisioningRecord(t, phase)
			cfg, mutations := absentUpperServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			err := removeImageSession(ctx, cfg, user, upper, lower, false, path)
			if phase != sessionUpperNotStarted {
				if err == nil {
					t.Fatal("unknown or invalid phase was interpreted as empty dependency proof")
				}
				if mutations.Load() != 0 {
					t.Fatal("cleanup changed a user/bucket without a never-submitted proof")
				}
				if _, err := os.Stat(path); err != nil {
					t.Fatal("uncertain session record lost", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mutations.Load() != 3 {
				t.Fatalf("cleanup did not revoke user/lower grant and delete upper idempotently: %d", mutations.Load())
			}
			complete, err := sessionCleanupComplete(path, user, upper, lower)
			if err != nil || !complete {
				t.Fatal(complete, err)
			}
			if err = removeImageSession(ctx, cfg, user, upper, lower, false, path); err != nil {
				t.Fatal("lost-result replay", err)
			}
			if mutations.Load() != 3 {
				t.Fatal("completed retry repeated administrative operations")
			}
		})
	}
}

func TestSessionRecordLockExcludesLiveProvisionerAcrossAtomicReplacement(t *testing.T) {
	path, user, upper, lower := provisioningRecord(t, sessionUpperNotStarted)
	release, err := lockSessionRecord(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cfg, mutations := absentUpperServer(t)
	for _, started := range []bool{false, true} {
		if started {
			if err = markSessionUpperStarted(path, user, upper, lower); err != nil {
				t.Fatal(err)
			}
		}
		if err = removeImageSession(context.Background(), cfg, user, upper, lower, false, path); !errors.Is(err, errSessionActive) {
			t.Fatalf("cleanup bypassed provisioner lock after replacement=%v: %v", started, err)
		}
	}
	if mutations.Load() != 0 {
		t.Fatal("locked creator raced administrative cleanup")
	}
	release()
	never, err := sessionUpperNeverStarted(path, user, upper, lower)
	if err != nil || never {
		t.Fatal("started request became never-submitted", never, err)
	}
}

func TestSessionProvisioningWarmupCancellationKeepsOnlyUncertainResources(t *testing.T) {
	for _, blockedOpcode := range []uint16{client.StatsGet, client.UserCreate} {
		name := "before-provisioning"
		if blockedOpcode == client.UserCreate {
			name = "during-user-create"
		}
		t.Run(name, func(t *testing.T) {
			cfg, creates, _ := imageTestNode(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			lowerID, err := createID(ctx, cfg, "ubuntu", client.NewRequestID())
			if err != nil {
				t.Fatal(err)
			}
			lower, err := client.Dial(ctx, cfg.URI, cfg.Username, cfg.Password, lowerID, "fs")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = client.OpenFilesystem(ctx, lower, client.FSOptions{Create: true}); err == nil {
				err = lower.Sync(ctx)
			}
			lower.Close()
			if err != nil {
				t.Fatal(err)
			}
			target, _ := url.Parse(cfg.URI)
			proxy := httputil.NewSingleHostReverseProxy(target)
			attemptCtx, stop := context.WithCancel(ctx)
			defer stop()
			var warming atomic.Int32
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/api/message" {
					raw, _ := io.ReadAll(r.Body)
					r.Body.Close()
					r.Body = io.NopCloser(bytes.NewReader(raw))
					m, e := client.DecodeMessage(raw)
					if e == nil && m.Opcode == blockedOpcode {
						warming.Add(1)
						status := 503
						var body []byte
						if blockedOpcode == client.StatsGet {
							status = 200
							body = client.EncodeStats(client.StatsSnapshot{Schema: 1, Node: client.ID{1}, BootID: client.ID{2}, Sequence: 1, NodeState: 2})
						}
						w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(status, body, "storage accounting and recovery are warming up; retry later")}))
						if blockedOpcode != client.StatsGet {
							stop()
						}
						return
					}
				}
				proxy.ServeHTTP(w, r)
			}))
			defer host.Close()
			cfg.URI = host.URL
			path := filepath.Join(t.TempDir(), "session.json")
			_, err = newBootSession(attemptCtx, cfg, lowerID.String(), 8<<20, path, "ubuntu")
			if err == nil || warming.Load() != 1 {
				t.Fatal("expected cancellation on warmup rejection", err, warming.Load())
			}
			if blockedOpcode == client.StatsGet {
				if !errors.Is(err, errStorageUnavailable) {
					t.Fatal("expected temporary unavailability before provisioning", err)
				}
				if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("readiness wait created a disposable session record", err)
				}
			} else {
				raw, e := os.ReadFile(path)
				if e != nil {
					t.Fatal("unknown user outcome lost its recovery record", e)
				}
				var fields map[string]json.RawMessage
				if e = json.Unmarshal(raw, &fields); e != nil {
					t.Fatal(e)
				}
				var userPhase, upperPhase string
				json.Unmarshal(fields["user_creation"], &userPhase)
				json.Unmarshal(fields["upper_creation"], &upperPhase)
				if userPhase != sessionUserStarted || upperPhase != sessionUpperNotStarted {
					t.Fatal("ambiguous provisioning phase lost", userPhase, upperPhase)
				}
			}
			for _, name := range *creates {
				if strings.HasPrefix(name, "ubuntu-") {
					t.Fatal("upper created after user provisioning failed", name)
				}
			}
			lower, err = client.Dial(ctx, cfg.URI, cfg.Username, cfg.Password, lowerID, "fs")
			if err != nil {
				t.Fatal("published image removed", err)
			}
			defer lower.Close()
			if _, err = client.OpenFilesystem(ctx, lower, client.FSOptions{ReadOnly: true}); err != nil {
				t.Fatal("published image changed", err)
			}

		})
	}
}

func TestSessionCleanupRetainsUnknownUserUntilLateCreationSettles(t *testing.T) {
	path, user, upper, lower := provisioningRecord(t, sessionUpperNotStarted)
	if err := markSessionUserPhase(path, user, upper, lower, sessionUserStarted); err != nil {
		t.Fatal(err)
	}
	cfg, mutations := absentUpperServer(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := removeImageSession(ctx, cfg, user, upper, lower, false, path); !errors.Is(err, errSessionProvisioningPending) {
		t.Fatal("absent user is still an unknown outcome", err)
	}
	complete, err := sessionCleanupComplete(path, user, upper, lower)
	if err != nil || complete {
		t.Fatal("unknown user record was finalized", complete, err)
	}
	if mutations.Load() != 1 {
		t.Fatal("uncertain cleanup advanced beyond the unresolved user", mutations.Load())
	}
	if err = removeImageSession(ctx, cfg, user, upper, lower, false, path); err != nil {
		t.Fatal(err)
	}
	complete, err = sessionCleanupComplete(path, user, upper, lower)
	if err != nil || !complete {
		t.Fatal(complete, err)
	}
	phase, err := sessionUserCreationPhase(path, user, upper, lower)
	if err != nil || phase != sessionUserCreated {
		t.Fatal("settled user outcome not journaled", phase, err)
	}
}
