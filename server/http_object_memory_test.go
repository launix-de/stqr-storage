// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type blockedHTTPObjectWriter struct {
	header           http.Header
	status           int
	entered, release chan struct{}
	once             sync.Once
}

func (w *blockedHTTPObjectWriter) Header() http.Header { return w.header }
func (w *blockedHTTPObjectWriter) WriteHeader(n int)   { w.status = n }
func (w *blockedHTTPObjectWriter) Write(p []byte) (int, error) {
	if len(p) > 20 {
		w.once.Do(func() { close(w.entered) })
		<-w.release
	}
	return len(p), nil
}
func minimumHTTPMemory(t *testing.T, s *Server) {
	t.Helper()
	s.memory.mu.Lock()
	s.memory.physical = 256 << 20
	s.memory.configured = 1
	s.memory.pool.SetLimit(16 << 20)
	s.memory.mu.Unlock()
}
func httpObjectRequest(t *testing.T, s *Server, body []byte) *http.Request {
	r := httptest.NewRequest("POST", "http://example.test/api/message", bytes.NewReader(body))
	auth := s.cfg.Auth.BootstrapAdmin
	r.Header = testAuthHeaders(t, s, auth.Username, auth.Password)
	r.RemoteAddr = "127.0.0.1:12345"
	r.Header.Set(client.FormatHeader, "objects")
	return r
}
func TestHTTPObjectMemoryBlockedConsumerAndCancellation(t *testing.T) {
	s := testServer(t)
	minimumHTTPMemory(t, s)
	addTestVolume(t, s, "http-reply", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "http-reply")
	if err := s.openBucketFormat(context.Background(), b.ID().String(), "objects", quotaPrincipal(t, s)); err != nil {
		t.Fatal(err)
	}
	id := volume.ObjectID{31: 81}
	payload := bytes.Repeat([]byte("g"), 512<<10)
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), id, payload, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	e := connectionTestRef(b, client.ObjectID(id))
	e.Bool(false)
	m := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID(), Body: e.B}
	r := httpObjectRequest(t, s, client.EncodeMessage(m))
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	r = r.WithContext(ctx)
	w := &blockedHTTPObjectWriter{header: make(http.Header), entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(w.release) }) }
	t.Cleanup(release)
	baseline, _ := s.memoryBudgetPool().Usage()
	done := make(chan struct{})
	go func() { s.Handler().ServeHTTP(w, r); close(done) }()
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("GET did not reach actual HTTP consumer")
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used < baseline+3*uint64(len(payload)) {
		t.Fatal("live response copies uncharged", used, baseline)
	}
	cancel()
	if current, _ := s.memoryBudgetPool().Usage(); current != used {
		t.Fatal("cancel released bytes still held by writer", current, used)
	}
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP writer did not finish")
	}
	if w.status != 200 {
		t.Fatal("GET status", w.status)
	}
	if current, _ := s.memoryBudgetPool().Usage(); current != baseline {
		t.Fatal("HTTP response leaked", current, baseline)
	}
}
func TestHTTPObjectMemorySub8MiBDurableWrite(t *testing.T) {
	s := testServer(t)
	minimumHTTPMemory(t, s)
	addTestVolume(t, s, "http-write", "hdd", 32<<20)
	b, _ := createProtocolBucket(t, s, "http-write")
	if err := s.openBucketFormat(context.Background(), b.ID().String(), "objects", quotaPrincipal(t, s)); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("p"), (8<<20)-4096)
	id := client.ObjectID{31: 82}
	e := connectionTestRef(b, id)
	e.Bool(false)
	e.Bool(false)
	e.Bool(false)
	e.U8(0)
	e.U64(uint64(len(payload)))
	digest := sha256.Sum256(payload)
	e.B = append(e.B, digest[:]...)
	e.Blob(payload)
	m := client.Message{Kind: client.Request, Opcode: 0x102, ID: client.NewRequestID(), Body: e.B}
	before := b.allVolumes()[0].IOStats().SyncOps
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httpObjectRequest(t, s, client.EncodeMessage(m)))
	if w.Code != 200 {
		t.Fatalf("legal write status%d: %q", w.Code, w.Body.Bytes())
	}
	if b.allVolumes()[0].IOStats().SyncOps <= before {
		t.Fatal("durable HTTP PUT did not fence its acknowledged write")
	}
	info, err := b.Stat(context.Background(), quotaPrincipal(t, s), volume.ObjectID(id))
	if err != nil || info.Length != uint64(len(payload)) {
		t.Fatal(info, err)
	}
}

func TestHTTPObjectMemoryCancellationReachesObjectAdmission(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "http-cancel", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "http-cancel")
	if err := s.openBucketFormat(context.Background(), b.ID().String(), "objects", quotaPrincipal(t, s)); err != nil {
		t.Fatal(err)
	}
	id := volume.ObjectID{31: 83}
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), id, []byte("untouched"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	barrier := stripelock.Lock(stripelock.Object(b.ID(), id))
	defer barrier.Close()
	e := connectionTestRef(b, client.ObjectID(id))
	e.Bool(false)
	m := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID(), Body: e.B}
	r := httpObjectRequest(t, s, client.EncodeMessage(m))
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	r = r.WithContext(ctx)
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { s.Handler().ServeHTTP(w, r); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	stack := make([]byte, 1<<20)
	waiting := false
	for !waiting {
		n := runtime.Stack(stack, true)
		for _, trace := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(trace, "executeObjects") && strings.Contains(trace, "acquireObjectAdmission") && strings.Contains(trace, "stripelock.Acquire") {
				waiting = true
				break
			}
		}
		if !waiting && time.Now().After(deadline) {
			t.Fatal("HTTP request did not reach actual object admission")
		}
		runtime.Gosched()
	}
	before := b.allVolumes()[0].IOStats()
	cancel()
	barrier.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP object ignored request cancellation")
	}
	if w.Code != 499 {
		t.Fatalf("canceled GET status%d: %q", w.Code, w.Body.Bytes())
	}
	after := b.allVolumes()[0].IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("canceled object reached storage", before, after)
	}
}
