// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func transferTestMessage(source volume.ID, endpoint, user, password, bucket string, create bool) client.Message {
	e := client.Encoder{}
	e.U16(1)
	e.ID(client.ID(source))
	e.Text(endpoint)
	e.Text(user)
	e.Text(password)
	e.Text(bucket)
	e.Bool(create)
	return client.Message{Kind: client.Request, Opcode: client.BucketTransferStart, ID: client.NewRequestID(), Body: e.B}
}
func transferTestStatus(t *testing.T, body []byte) transferStatus {
	t.Helper()
	d := client.Decoder{B: body}
	raw := d.Text()
	if d.Done() != nil {
		t.Fatal("invalid transfer status envelope")
	}
	var status transferStatus
	if err := json.Unmarshal([]byte(raw), &status); err != nil {
		t.Fatal(err)
	}
	return status
}
func transferTestWait(t *testing.T, s *Server, id client.ID, timeout time.Duration) transferStatus {
	t.Helper()
	until := time.Now().Add(timeout)
	for time.Now().Before(until) {
		s.transfers.mu.Lock()
		j := s.transfers.jobs[id]
		s.transfers.mu.Unlock()
		if j == nil {
			t.Fatal("job missing")
		}
		st := j.snapshot()
		if st.State != "running" {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("transfer timed out")
	return transferStatus{}
}
func transferTestPrincipal(t *testing.T, s *Server) principal {
	t.Helper()
	u, err := s.findAccount(s.cfg.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	return principal{User: u}
}
func transferTestDial(t *testing.T, ctx context.Context, n *daemonTestNode, b *Bucket) *client.Client {
	t.Helper()
	a := n.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, n.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "transfer-test")
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func TestBucketTransferOpaqueObjectsAndFinalFence(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), nil, false)
	addTestVolume(t, source.node, "data", "hdd", 32<<20)
	addTestVolume(t, target.node, "data", "hdd", 32<<20)
	src, _ := createProtocolBucket(t, source.node, "source")
	dst, _ := createProtocolBucket(t, target.node, "destination")
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	input := map[client.ObjectID][]byte{{}: nil, {1}: []byte("small"), {2}: bytes.Repeat([]byte{0x82}, 1<<20), {3}: bytes.Repeat([]byte{0x43}, (1<<20)+37)}
	c := transferTestDial(t, ctx, source, src)
	for id, data := range input {
		if _, err := c.Put(ctx, id, data, client.PutOptions{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	lock := client.Encoder{}
	lock.ID(client.ID(src.ID()))
	lock.Bool(true)
	_, lockStatus, lockReply := adminBucketMessage(t, source.node, client.BucketLock, lock.B)
	if lockStatus != 200 {
		t.Fatal("lock source", lockStatus, lockReply)
	}
	a := target.node.cfg.Auth.BootstrapAdmin
	m := transferTestMessage(src.ID(), target.node.cfg.Node.Advertise, a.Username, a.Password, dst.Describe().Name, false)
	// Use public HTTP dispatch, not runTransfer directly.
	auth := source.node.cfg.Auth.BootstrapAdmin
	status, reply := bucketHTTPReply(t, source.node, m, auth.Username, auth.Password)
	if status != 202 {
		t.Fatal(status, reply)
	}
	st := transferTestStatus(t, bucketReplyResult(t, reply, 202))
	if st.ID != m.ID.String() {
		t.Fatal(st)
	}
	st = transferTestWait(t, source.node, m.ID, 30*time.Second)
	if st.State != "fulfilled" || st.Objects != uint64(len(input)) {
		t.Fatal("transfer", st)
	}
	d := transferTestDial(t, ctx, target, dst)
	defer d.Close()
	for id, want := range input {
		got, _, err := d.Get(ctx, id)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal("object mismatch", id, len(got), err)
		}
	}
	// A replay returns the original fulfilled job and never reruns PUTs.
	body, code, err := source.node.executeTransfer(m, transferTestPrincipal(t, source.node))
	if err != nil || code != 202 || transferTestStatus(t, body).State != "fulfilled" {
		t.Fatal(code, err)
	}
	m.Body = append(m.Body, 1)
	if _, _, err = source.node.executeTransfer(m, transferTestPrincipal(t, source.node)); err == nil {
		t.Fatal("malformed replay accepted")
	}
	m.Body = m.Body[:len(m.Body)-1]
	// Final Sync must survive raw reopen, independently of live RAM data/counters.
	for _, managed := range target.node.volumes {
		if managed.config.System {
			continue
		}
		raw, err := os.ReadFile(managed.config.Path)
		if err != nil {
			t.Fatal(err)
		}
		copyPath := filepath.Join(t.TempDir(), "transfer-copy.stqr")
		if err = os.WriteFile(copyPath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		v, err := volume.New(copyPath, 0, volume.HDD)
		if err != nil {
			t.Fatal(err)
		}
		h, err := v.Open(false)
		if err != nil {
			v.Close()
			t.Fatal(err)
		}
		for id, want := range input {
			got, _, e := h.Get(volume.Key{Bucket: dst.ID(), Object: volume.ObjectID(id)})
			if e != nil || !bytes.Equal(got, want) {
				t.Fatal("durability mismatch", id)
			}
		}
		h.Close()
		v.Close()
	}

	// The durable, credential-free receipt survives RAM eviction and a real node
	// restart. A replay never starts a second upload into the nonempty target.
	source = restartDaemonTestNode(t, source)
	body, code, err = source.node.executeTransfer(m, transferTestPrincipal(t, source.node))
	if err != nil || code != 202 || transferTestStatus(t, body).State != "fulfilled" {
		t.Fatal("restart replay", code, err)
	}
}
func TestBucketTransferRejectsNonemptyDestinationAndPreservesIt(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), nil, false)
	addTestVolume(t, source.node, "data", "hdd", 8<<20)
	addTestVolume(t, target.node, "data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, source.node, "source")
	dst, _ := createProtocolBucket(t, target.node, "destination")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := transferTestDial(t, ctx, target, dst)
	_, err := c.Put(ctx, client.ObjectID{4}, []byte("keep"), client.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	a := target.node.cfg.Auth.BootstrapAdmin
	m := transferTestMessage(src.ID(), target.node.cfg.Node.Advertise, a.Username, a.Password, dst.Describe().Name, false)
	_, _, err = source.node.executeTransfer(m, transferTestPrincipal(t, source.node))
	if err != nil {
		t.Fatal(err)
	}
	st := transferTestWait(t, source.node, m.ID, 20*time.Second)
	if st.State != "failed" {
		t.Fatal(st)
	}
	c = transferTestDial(t, ctx, target, dst)
	defer c.Close()
	got, _, err := c.Get(ctx, client.ObjectID{4})
	if err != nil || string(got) != "keep" {
		t.Fatal(string(got), err)
	}
}
func TestBucketTransferRequestValidationAndPeerCloseOrdering(t *testing.T) {
	s := testServer(t)
	if _, _, err := s.executeTransfer(client.Message{Kind: client.Request, Opcode: client.BucketTransferStart, ID: client.NewRequestID()}, principal{}); err == nil {
		t.Fatal("unauthorized transfer accepted")
	}
	m := transferTestMessage(volume.ID{1}, "http://example.invalid", "user", "secret", "target", false)
	for _, endpoint := range []string{"https://example.invalid", "http://user:password@example.invalid", "http://example.invalid/path", "http://example.invalid?secret"} {
		bad := transferTestMessage(volume.ID{1}, endpoint, "user", "secret", "target", false)
		if _, err := decodeTransferRequest(bad.Body); err == nil {
			t.Fatal("unsafe URI accepted", endpoint)
		}
	}
	if _, err := decodeTransferRequest(m.Body); err != nil {
		t.Fatal(err)
	}
	id := client.NewRequestID()
	e := client.Encoder{}
	e.ID(id)
	for range 2 {
		if _, err := s.transferPeer(context.Background(), client.Message{Opcode: peerTransferClose, Body: e.B}); err != nil {
			t.Fatal(err)
		}
	}
	s.transfers.mu.Lock()
	w := s.transfers.workers[id]
	s.transfers.mu.Unlock()
	if w != nil {
		t.Fatal("closed worker retained in RAM")
	}
	if closed, err := s.transferWorkerClosed(id); err != nil || !closed {
		t.Fatal("close did not persist its late-OPEN fence", err)
	}
	bucket, _ := createProtocolBucket(t, s, "late-worker-open")
	open := client.Encoder{}
	open.U16(1)
	open.ID(id)
	open.ID(client.ID(bucket.ID()))
	open.ID(client.ID{1})
	open.Text("http://127.0.0.1:1")
	open.Text("user")
	open.Text("password")
	open.ID(client.ID{2})
	open.Text("transfer-test")
	open.ID(client.ID{3})
	if _, err := s.transferPeer(context.Background(), client.Message{Opcode: peerTransferOpen, Body: open.B}); statusOf(err) != 409 {
		t.Fatal("late OPEN resurrected closed job", err)
	}
	reflected := safeTransferError(fail(500, "peer status 500: Basic dXNlcjpzZWNyZXQ= lease-sensitive"), transferRequest{})
	if bytes.Contains([]byte(reflected), []byte("dXNlcj")) || bytes.Contains([]byte(reflected), []byte("lease-sensitive")) {
		t.Fatal("reflected peer credentials escaped redaction")
	}
	r := transferRequest{username: "user", password: "secret"}
	if got := safeTransferError(fmt.Errorf("secret user:secret"), r); bytes.Contains([]byte(got), []byte("secret")) {
		t.Fatal("password leaked", got)
	}
}

func TestBucketTransferWorkerDefersPhysicalSync(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), nil, false)
	addTestVolume(t, source.node, "data", "hdd", 8<<20)
	addTestVolume(t, target.node, "data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, source.node, "source")
	dst, _ := createProtocolBucket(t, target.node, "destination")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := transferTestDial(t, ctx, source, src)
	_, err := c.Put(ctx, client.ObjectID{7}, []byte("accepted until final sync"), client.PutOptions{Accepted: true})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	owner := transferTestDial(t, ctx, target, dst)
	defer owner.Close()
	if err = owner.BeginObjectLease(ctx, false); err != nil {
		t.Fatal(err)
	}
	token, err := owner.ObjectLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	a := target.node.cfg.Auth.BootstrapAdmin
	joined, err := client.DialObjectLease(ctx, target.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(dst.ID()), "transfer-test", token)
	if err != nil {
		t.Fatal(err)
	}
	job := client.NewRequestID()
	source.node.transfers.mu.Lock()
	source.node.transfers.workers = map[client.ID]*transferWorker{job: {target: joined, source: src.ID()}}
	source.node.transfers.mu.Unlock()
	var store *volume.Volume
	for _, m := range target.node.volumes {
		if !m.config.System {
			store = m.store
		}
	}
	if store == nil {
		t.Fatal("no target data volume")
	}
	before := store.IOStats().SyncOps
	e := client.Encoder{}
	e.ID(job)
	oid := client.ObjectID{7}
	e.B = append(e.B, oid[:]...)
	if _, err = source.node.transferPeer(ctx, client.Message{Opcode: peerTransferCopy, Body: e.B}); err != nil {
		t.Fatal(err)
	}
	if _, err = source.node.transferPeer(ctx, client.Message{Opcode: peerTransferCopy, Body: e.B}); err != nil {
		t.Fatal("uncertain COPY replay", err)
	}
	if delta := store.IOStats().SyncOps - before; delta != 0 {
		t.Fatal("ordinary copy forced physical sync", delta)
	}
	e = client.Encoder{}
	e.ID(job)
	if _, err = source.node.transferPeer(ctx, client.Message{Opcode: peerTransferSync, Body: e.B}); err != nil {
		t.Fatal(err)
	}
	if store.IOStats().SyncOps <= before {
		t.Fatal("final sync did not reach backing store")
	}
	if _, err = source.node.transferPeer(ctx, client.Message{Opcode: peerTransferClose, Body: e.B}); err != nil {
		t.Fatal(err)
	}
	source.node.transfers.mu.Lock()
	w := source.node.transfers.workers[job]
	source.node.transfers.mu.Unlock()
	if w != nil {
		t.Fatal("closed worker retained destination credentials")
	}
	if _, err = source.node.transferPeer(ctx, client.Message{Opcode: peerTransferSync, Body: e.B}); err == nil {
		t.Fatal("closed worker confirmed sync")
	}
}

func TestPrefixQuotaOwnershipCannotDisappearThroughLegacyEdit(t *testing.T) {
	before := BucketDescription{PrefixOwnerID: client.ID{1}.String()}
	if err := validateReferenceLineageEdit(before, BucketDescription{}); err == nil {
		t.Fatal("legacy rewrite erased quota ownership")
	}
	if err := validateReferenceLineageEdit(before, BucketDescription{PrefixOwnerID: client.ID{2}.String()}); err == nil {
		t.Fatal("quota ownership changed without authority")
	}
	if err := validateReferenceLineageEdit(before, before); err != nil {
		t.Fatal(err)
	}
}

func TestBucketTransferInterruptedReceiptIsNotReplayed(t *testing.T) {
	s := testServer(t)
	p := transferTestPrincipal(t, s)
	id := client.NewRequestID()
	j := &transferJob{status: transferStatus{ID: id.String(), Source: client.ID{1}.String(), State: "running"}, actor: p.User.ID, digest: [32]byte{1}}
	if err := s.saveTransferReceipt(j); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.loadTransferReceipt(id)
	if err != nil || loaded == nil || loaded.snapshot().State != "failed" {
		t.Fatal("interrupted job not failed", err)
	}
	raw, err := json.Marshal(transferReceipt{Status: loaded.snapshot(), Actor: loaded.actor, Digest: loaded.digest})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("password")) || bytes.Contains(raw, []byte("lease")) {
		t.Fatal("receipt contains credential fields")
	}
}

func TestBucketTransferCreatesOrdinaryUsersPrefixDestination(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), nil, false)
	addTestVolume(t, source.node, "data", "hdd", 8<<20)
	addTestVolume(t, target.node, "data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, source.node, "source")
	receiver := prefixTestUser(t, target.node, "receiver", 4<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	c := transferTestDial(t, ctx, source, src)
	data := bytes.Repeat([]byte{0x92}, 1<<20)
	if _, err := c.Put(ctx, client.ObjectID{17}, data, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	request := transferTestMessage(src.ID(), target.node.cfg.Node.Advertise, receiver.User.Name, "prefix-password", "receiver-copy", true)
	if _, _, err := source.node.executeTransfer(request, transferTestPrincipal(t, source.node)); err != nil {
		t.Fatal(err)
	}
	status := transferTestWait(t, source.node, request.ID, 30*time.Second)
	if status.State != "fulfilled" || status.Objects != 1 {
		t.Fatal(status)
	}
	dst, err := target.node.BucketByName("receiver-copy")
	if err != nil {
		t.Fatal(err)
	}
	if dst.Describe().PrefixOwnerID != receiver.User.ID || dst.Describe().Format != "transfer-test" || status.DestinationID != dst.ID().String() {
		t.Fatal("incorrect prefix ownership, format or canonical destination")
	}
	copy, err := client.DialBucket(ctx, target.node.cfg.Node.Advertise, receiver.User.Name, "prefix-password", "receiver-copy", "transfer-test")
	if err != nil {
		t.Fatal(err)
	}
	defer copy.Close()
	got, _, err := copy.Get(ctx, client.ObjectID{17})
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("ordinary user's transferred data", len(got), err)
	}
}
