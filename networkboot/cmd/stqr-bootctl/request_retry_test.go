// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func closedBootAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}
func bootWaitLog(t *testing.T) (string, func()) {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "wait.log"))
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = f
	return f.Name(), func() { os.Stderr = old; f.Close() }
}
func awaitBootWaitLine(t *testing.T, path string, done <-chan error) {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("request exited before refused-dial wait: %v", err)
		case <-deadline.C:
			t.Fatal("no connection-refused waiting message")
		case <-tick.C:
			b, _ := os.ReadFile(path)
			if strings.Contains(string(b), "waiting for STQR node") {
				return
			}
		}
	}
}
func TestRequestWithIDWaitsForInitialRefusedDialWithoutDuplicating(t *testing.T) {
	addr := closedBootAddress(t)
	path, restore := bootWaitLog(t)
	defer restore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := config{URI: "http://" + addr, Username: "private-user", Password: "private-password"}
	id := client.NewRequestID()
	body := []byte("create exactly one boot resource")
	expected := client.EncodeMessage(client.Message{Kind: client.Request, Opcode: client.BucketCreate, ID: id, Body: body})
	done := make(chan error, 1)
	go func() {
		got, err := requestWithID(ctx, cfg, client.BucketCreate, body, id)
		if err == nil && !bytes.Equal(got, []byte("created")) {
			err = errors.New("wrong reply")
		}
		done <- err
	}()
	awaitBootWaitLine(t, path, done)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, cfg.Username, cfg.Password) {
			return
		}
		calls.Add(1)
		raw, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil || !bytes.Equal(raw, expected) {
			t.Error("message ID/body changed", err)
		}
		w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: client.BucketCreate, ID: id, Body: client.ResponseBody(201, []byte("created"), "")}))
	})}
	defer server.Close()
	go server.Serve(listener)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if calls.Load() != 1 {
		t.Fatal("boot resources provisioned more than once", calls.Load())
	}
	log, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(log), "waiting for STQR node") != 1 || strings.Contains(string(log), cfg.Username) || strings.Contains(string(log), cfg.Password) || strings.Contains(string(log), addr) {
		t.Fatal("waiting output repeated or contained credentials/address", string(log))
	}
}
func TestRequestWithIDRefusedDialHonorsCallerCancellation(t *testing.T) {
	path, restore := bootWaitLog(t)
	defer restore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	cfg := config{URI: "http://" + closedBootAddress(t), Username: "private-user", Password: "private-password"}
	go func() { _, err := requestWithID(ctx, cfg, client.UserCreate, nil, client.NewRequestID()); done <- err }()
	awaitBootWaitLine(t, path, done)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not stop wait")
	}
}
func TestRequestWithIDNeverReplaysConsumedRequestAfterDisconnect(t *testing.T) {
	var calls atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, "admin", "test") {
			return
		}
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		calls.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := requestWithID(ctx, config{URI: host.URL, Username: "admin", Password: "test"}, client.BucketCreate, []byte("already applied"), client.NewRequestID()); err == nil {
		t.Fatal("missing response accepted")
	}
	if calls.Load() != 1 {
		t.Fatal("ambiguous admin request replayed", calls.Load())
	}
}
func TestRequestWithIDDoesNotRetryHTTPAuthOrProtocolFailure(t *testing.T) {
	for _, kind := range []string{"http-auth", "api-auth", "protocol"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if testChallenge(t, w, r, "admin", "test") {
					return
				}
				calls.Add(1)
				raw, _ := io.ReadAll(r.Body)
				r.Body.Close()
				m, _ := client.DecodeMessage(raw)
				switch kind {
				case "http-auth":
					w.WriteHeader(401)
					w.Write([]byte("denied"))
				case "api-auth":
					w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(403, nil, "denied")}))
				default:
					w.Write([]byte("not a binary protocol response"))
				}
			}))
			defer host.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := requestWithID(ctx, config{URI: host.URL, Username: "admin", Password: "test"}, client.UserCreate, nil, client.NewRequestID()); err == nil {
				t.Fatal("failure accepted")
			}
			if calls.Load() != 1 {
				t.Fatal("failure retried", calls.Load())
			}
		})
	}
}
