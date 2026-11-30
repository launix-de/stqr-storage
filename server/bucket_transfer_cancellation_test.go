// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// The coordinator calls local OPEN directly. Cancellation must interrupt the
// SDK upgrade too, before it can enter deferred worker/lease cleanup.
func TestBucketTransferLocalOpenHonorsCancellation(t *testing.T) {
	s := testServer(t)
	source, _ := createProtocolBucket(t, s, "cancel-local-transfer-open")
	entered, release := make(chan struct{}), make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		http.Error(w, "fixture released stalled upgrade", http.StatusServiceUnavailable)
	}))
	defer target.Close()
	job := client.NewRequestID()
	e := client.Encoder{}
	e.U16(1)
	e.ID(job)
	e.ID(client.ID(source.ID()))
	e.ID(client.ID{1})
	e.Text(target.URL)
	e.Text("user")
	e.Text("secret")
	e.ID(client.ID{2})
	e.Text("transfer-test")
	e.ID(client.ID{3})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.transferPeer(ctx, client.Message{Opcode: peerTransferOpen, Body: e.B})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("worker did not reach SDK upgrade")
	}
	cancel()
	select {
	case err := <-done:
		close(release)
		if err == nil {
			t.Fatal("cancelled OPEN succeeded")
		}
	case <-time.After(time.Second):
		close(release)
		<-done
		t.Fatal("cancelled local OPEN retained stalled destination handshake")
	}
	s.transfers.mu.Lock()
	worker := s.transfers.workers[job]
	s.transfers.mu.Unlock()
	if worker != nil {
		t.Fatal("cancelled OPEN retained worker credentials/state")
	}
	if closed, err := s.transferWorkerClosed(job); err != nil || !closed {
		t.Fatal("cancelled OPEN missing late-retry fence", closed, err)
	}
}

// Reverse requests on an authenticated outgoing peer use this real dispatch
// queue. CLOSE must be able to cancel OPEN even while OPEN is dialing a target.
func TestBucketTransferPeerCloseOvertakesOpeningHandshake(t *testing.T) {
	local, remote := startAutomaticDaemonPair(t, false)
	s := local.node
	source, _ := createProtocolBucket(t, s, "cancel-reverse-transfer-open")
	entered, release := make(chan struct{}), make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		http.Error(w, "released", 503)
	}))
	defer target.Close()
	job := client.NewRequestID()
	e := client.Encoder{}
	e.U16(1)
	e.ID(job)
	e.ID(client.ID(source.ID()))
	e.ID(client.ID{1})
	e.Text(target.URL)
	e.Text("user")
	e.Text("secret")
	e.ID(client.ID{2})
	e.Text("transfer-test")
	e.ID(client.ID{3})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	close(ready)
	peer := &peerConnection{server: s, ctx: ctx, cancel: cancel, ready: ready, Node: remote.node.control.ledger.node, Profile: s.protocolVersion(), outgoing: make(chan client.Message, 4)}
	// This queue fixture owns no WebSocket. Drain the actual request loop while
	// keeping its transport-close defer from dereferencing an unowned connection.
	peer.once.Do(func() {})
	queue := make(chan client.Message, 2)
	exited := make(chan struct{})
	go func() { peer.dispatchRequestQueue(queue); close(exited) }()
	queue <- client.Message{Kind: client.Request, Opcode: peerTransferOpen, ID: client.NewRequestID(), Body: e.B}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		cancel()
		<-exited
		t.Fatal("peer OPEN did not reach target")
	}
	closeBody := client.Encoder{}
	closeBody.ID(job)
	closeID := client.NewRequestID()
	queue <- client.Message{Kind: client.Request, Opcode: peerTransferClose, ID: closeID, Body: closeBody.B}
	closed := false
	timer := time.NewTimer(time.Second)
wait:
	for {
		select {
		case reply := <-peer.outgoing:
			if reply.ID == closeID {
				if _, err := decodeTransferTestPeerReply(reply); err != nil {
					t.Error(err)
				}
				closed = true
				break wait
			}
		case <-timer.C:
			break wait
		}
	}
	timer.Stop()
	close(release)
	cancel()
	<-exited
	if !closed {
		t.Fatal("peer CLOSE stranded behind blocked OPEN handshake")
	}
}
func decodeTransferTestPeerReply(m client.Message) ([]byte, error) {
	r := decodePeerReply(m, m.Opcode)
	return r.body, r.err
}

// OPEN can complete as its request lifetime is cancelled. Once registered, an
// already-cancelled worker must retire rather than skip its periodic probes and
// retain the joined SDK connection indefinitely.
func TestBucketTransferCancelledWorkerRetires(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "cancelled-worker", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, s, "cancelled-worker")
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	auth := s.cfg.Auth.BootstrapAdmin
	target, err := client.Dial(context.Background(), host.URL, auth.Username, auth.Password, client.ID(bucket.ID()), "transfer-test")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	ctx, cancel := context.WithCancel(s.ctx)
	job := client.NewRequestID()
	worker := &transferWorker{target: target, job: job, ctx: ctx, cancel: cancel}
	s.transfers.mu.Lock()
	s.transfers.workers = map[client.ID]*transferWorker{job: worker}
	s.transfers.mu.Unlock()
	cancel()
	s.workers.Add(1)
	done := make(chan struct{})
	go func() { s.watchTransferWorker(worker); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled worker did not stop")
	}
	s.transfers.mu.Lock()
	retained := s.transfers.workers[job]
	s.transfers.mu.Unlock()
	if retained != nil {
		t.Fatal("cancelled worker retained destination connection without authorization probes")
	}
	worker.mu.RLock()
	closed, connection := worker.closed, worker.target
	worker.mu.RUnlock()
	if !closed || connection != nil {
		t.Fatal("cancelled worker did not release destination connection")
	}
	if closed, err := s.transferWorkerClosed(job); err != nil || !closed {
		t.Fatal("cancelled worker missing late-OPEN fence", closed, err)
	}
}
