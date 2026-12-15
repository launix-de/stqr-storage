// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// This pauses an actual canonical object descriptor read, not Open or HTTP itself. Further
// reads use independent handles and must proceed while the census owns RLock.
type blockedCensusIO struct {
	volume.VolumeIO
	entered, release chan struct{}
	blocked          atomic.Bool
}

func (b *blockedCensusIO) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.VolumeIO.ReadAt(p, off)
	if n >= 8 && (bytes.Contains(p[:n], []byte("OBJ2")) || bytes.Contains(p[:n], []byte("OBJ3")) || bytes.Contains(p[:n], []byte("OBJ4"))) && b.blocked.CompareAndSwap(false, true) {
		close(b.entered)
		<-b.release
	}
	return n, err
}

// waitWarmupAuthority finishes asynchronous topology-header work before a
// fixture captures a canonical device image. Data readiness does not imply that
// the latest range fence's authority header has reached its durable cut.
func waitWarmupAuthority(t *testing.T, s *Server) {
	t.Helper()
	if s.controller == nil {
		return // Isolated transport fixtures have no topology worker.
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.opMu.Lock()
		ready := s.authority == nil || s.authority.batch == nil && !s.authority.dirty.Load() && len(s.authority.staged) == 0
		s.opMu.Unlock()
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture authority header did not reach its canonical cut")
		}
		time.Sleep(time.Millisecond)
	}
}

// canonicalWarmupFixture selects the legacy canonical+sidecar recovery path
// deliberately. Ordinary graceful Close now also writes an optional native cut
// carrying aggregate facts, so removing just the sidecar is not a cold fixture.
// This barrier and disabling the optional node token are test setup only; the
// ordinary writeback/epoch lifecycle is covered by its own restart tests.
func canonicalWarmupFixture(t *testing.T, s *Server) {
	t.Helper()
	waitWarmupAuthority(t, s)
	for _, v := range s.quotaVolumes() {
		if err := v.Sync(); err != nil {
			t.Fatal(err)
		}
		if !v.IsDurableThrough(v.Stats().Generation) {
			t.Fatal("fixture is not canonical/durable")
		}
	}
	s.writeEpochReady = false
}

func warmupFixture(t *testing.T) (string, client.ID, client.ObjectID, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	d := startDaemonTestNode(t, path, nil)
	addTestVolume(t, d.node, "data", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, d.node, "warmup")
	auth := d.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, d.node.cfg.Node.Advertise, auth.Username, auth.Password, client.BucketID(bucket.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	id := client.ObjectID{42}
	if _, err = c.Put(ctx, id, []byte("persistent warmup payload"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	c.Close()
	accountingDir := d.node.accountingDir
	canonicalWarmupFixture(t, d.node)
	d.close()
	// A legacy/unclean deployment may lack this derived sidecar. Its absence
	// must not prevent the real daemon listener from becoming available.
	if err = os.RemoveAll(accountingDir); err != nil {
		t.Fatal(err)
	}
	return path, client.ID(bucket.ID()), id, auth.Username, auth.Password
}
func warmHTTP(t *testing.T, hc *http.Client, url, user, password string, opcode uint16, body []byte) ([]byte, int) {
	t.Helper()
	wire := client.EncodeMessage(client.Message{Kind: client.Request, Opcode: opcode, ID: client.NewRequestID(), Body: body})
	req, _ := http.NewRequest("POST", url+"/api/message", bytes.NewReader(wire))
	auth, err := client.AuthenticationHeaders(context.Background(), url, user, password)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = auth
	r, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}

	m, err := client.DecodeMessage(raw)
	if err != nil {
		t.Fatal(err)
	}
	decoder := client.Decoder{B: m.Body}
	status := decoder.V()
	if decoder.Err != nil {
		t.Fatal(decoder.Err)
	}
	return m.Body, int(status)
}
func TestStorageWarmupProductionListenerReadsAndMutationGate(t *testing.T) {
	path, bucket, id, user, password := warmupFixture(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := ln.Addr().String()
	ln.Close()
	cfg, err := loadConfig(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Node.Listen = address
	cfg.Node.Advertise = "http://" + address
	if err = saveConfig(path, cfg); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var backend *blockedCensusIO
	opts := Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO {
		backend = &blockedCensusIO{VolumeIO: v, entered: entered, release: release}
		return backend
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, opts, io.Discard) }()
	defer func() {
		unblock()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("daemon did not stop")
		}
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("Open failed", err)
	case <-time.After(5 * time.Second):
		t.Fatal("census did not reach canonical record")
	}
	hc := &http.Client{Timeout: time.Second}
	url := "http://" + address
	deadline := time.Now().Add(3 * time.Second)
	for {
		req, _ := http.NewRequest("GET", url+"/api/session", nil)
		auth, e := client.AuthenticationHeaders(context.Background(), url, user, password)
		if e == nil {
			req.Header = auth
		}
		var r *http.Response
		if e == nil {
			r, e = hc.Do(req)
		}
		if e == nil {
			r.Body.Close()
			if r.StatusCode != 200 {
				t.Fatal("bootstrap signed auth", r.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("real daemon listener blocked behind census", e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, status := warmHTTP(t, hc, url, user, password, client.NodeConfigGet, nil); status != 200 {
		t.Fatal("config unavailable", status)
	}
	if _, status := warmHTTP(t, hc, url, user, password, client.StatsGet, []byte{0, 0, 0, 0, 0}); status != 200 {
		t.Fatal("stats unavailable", status)
	}
	c, err := client.Dial(context.Background(), url, user, password, client.BucketID(bucket), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Give each GET the same one-second bound. The signed HTTP request
	// between them has its own budget and must not consume the second GET's.
	checkRead := func(phase string) {
		t.Helper()
		readctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		got, _, err := c.Get(readctx, id)
		if err != nil || string(got) != "persistent warmup payload" {
			t.Fatal("GET", phase, string(got), err)
		}
	}
	checkRead("during census")
	if _, status := warmHTTP(t, hc, url, user, password, client.ObjectAccepted, nil); status != 503 {
		t.Fatal("cold mutation", status)
	}
	// A rejected writer must not queue ahead of the next reader on RWMutex.
	checkRead("after rejected writer")
	unblock()
	for {
		wctx, wcancel := context.WithTimeout(context.Background(), time.Second)
		_, err = c.Put(wctx, client.ObjectID{44}, []byte("ready"), client.PutOptions{})
		wcancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline.Add(3 * time.Second)) {
			t.Fatal("never became write-ready", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if backend == nil || !backend.blocked.Load() {
		t.Fatal("test did not block physical record read")
	}
}

func TestStorageWarmupCacheHitAndExactCounters(t *testing.T) {
	path, bucket, _, _, _ := warmupFixture(t)
	s, err := Open(Options{ConfigPath: path, manualRanges: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = s.WaitStorageReady(ctx); err != nil {
		s.Close()
		t.Fatal(err)
	}
	image := s.quotaUsage.Load()
	var wantLogical, wantPhysical, wantObjects uint64
	for _, usage := range image.volumes {
		for _, u := range usage {
			if u.Bucket == volume.ID(bucket) {
				wantLogical += u.Logical
				wantPhysical += u.Physical
				wantObjects += u.Objects
			}
		}
	}
	if wantLogical != uint64(len("persistent warmup payload")) || wantPhysical == 0 || wantObjects != 1 {
		s.Close()
		t.Fatal("inexact restored counters", wantLogical, wantPhysical, wantObjects)
	}
	dir := s.accountingDir
	canonicalWarmupFixture(t, s)
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) == 0 {
		t.Fatal("no derived checkpoint sidecar", err)
	}
	for _, file := range files {
		raw, e := os.ReadFile(filepath.Join(dir, file.Name()))
		if e != nil {
			t.Fatal(e)
		}
		if len(raw) < 136 || string(raw[:8]) != "STQRAC02" {
			t.Fatal("fixture lacks current exact range cache", file.Name())
		}
		digest := sha256.Sum256(raw[:len(raw)-32])
		if !bytes.Equal(digest[:], raw[len(raw)-32:]) {
			t.Fatal("invalid fixture cache checksum")
		}
	}
	var recordReads atomic.Uint64
	s, err = Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO { return &countCensusIO{VolumeIO: v, records: &recordReads} }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, v := range s.quotaVolumes() {
		if _, restored := v.RestoredWritebackFact(); restored {
			t.Fatal("cache-hit fixture used optional native cut instead of canonical sidecar")
		}
	}
	if err = s.WaitStorageReady(ctx); err != nil {
		t.Fatal(err)
	}
	if recordReads.Load() != 0 {
		t.Fatal("cache-hit startup reread object records", recordReads.Load())
	}
	image = s.quotaUsage.Load()
	var logical, physical, objects uint64
	for _, usage := range image.volumes {
		for _, u := range usage {
			if u.Bucket == volume.ID(bucket) {
				logical += u.Logical
				physical += u.Physical
				objects += u.Objects
			}
		}
	}
	if logical != wantLogical || physical != wantPhysical || objects != wantObjects {
		t.Fatal("cache changed quota counters", logical, physical, objects)
	}
}

type countCensusIO struct {
	volume.VolumeIO
	records *atomic.Uint64
}

func (c *countCensusIO) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.VolumeIO.ReadAt(p, off)
	if n >= 8 && (bytes.Contains(p[:n], []byte("OBJ2")) || bytes.Contains(p[:n], []byte("OBJ3")) || bytes.Contains(p[:n], []byte("OBJ4"))) {
		c.records.Add(1)
	}
	return n, err
}

func TestStorageWarmupCancelAndUnknownUsage(t *testing.T) {
	path, bucket, _, _, _ := warmupFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	s, err := Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO {
		return &blockedCensusIO{VolumeIO: v, entered: entered, release: release}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { unblock(); s.Close() }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("missing background census")
	}
	b, err := s.Bucket(volume.ID(bucket))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.accountedUsage(); statusOf(err) != 503 {
		t.Fatal("cold usage must be unknown", err)
	}
	snapshot := s.CollectStats(client.StatsFilter{})
	if snapshot.NodeState != 2 || snapshot.ReasonBits&(1<<10) == 0 || len(snapshot.Buckets) != 0 {
		t.Fatal("cold counters advertised as ready/zero", snapshot)
	}
	var physical, provisionalAdmission uint64
	for _, v := range snapshot.Volumes {
		physical += v.CapacityPhysical
		provisionalAdmission += v.AdmissionFreePhysical
	}
	if physical == 0 || provisionalAdmission == 0 {
		t.Fatal("fixture must expose physical totals before admission readiness")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = s.WaitStorageReady(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A cancelled startup must not wait for an accounting census to finish.
	s.cancel()
	unblock()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not cancel warmup")
	}
}
func TestStorageWarmupNewEmptyNodeReady(t *testing.T) {
	s, err := Open(Options{ConfigPath: filepath.Join(t.TempDir(), "node.yaml"), manualRanges: true, values: map[string]string{"bootstrap-public-key": testBootstrapPublicKey()}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.storageWarming.Load() {
		t.Fatal("new empty cluster requires a census")
	}
}

func TestStorageWarmupReplaysSourceFenceBeforeReads(t *testing.T) {
	path, bucket, id, _, _ := warmupFixture(t)
	s, err := Open(Options{ConfigPath: path, manualRanges: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = s.WaitStorageReady(ctx); err != nil {
		s.Close()
		t.Fatal(err)
	}
	before, ok := s.routingPatch(volume.ID(bucket), volume.ObjectID(id))
	if !ok {
		s.Close()
		t.Fatal("missing map")
	}
	left, _, err := client.SplitRange(before.Entries[0])
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	before.Addresses = append(before.Addresses, client.NodeAddress{Node: client.ID{0xee}, Addresses: []string{"http://127.0.0.1:1"}})
	plan, err := planRangeMove(before, left, client.ID{0xee}, volume.ID{0xdd}, uint8(volume.HDD), 1<<20)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	wire, err := plan.marshal()
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	r := s.scopes
	r.mu.Lock()
	_, err = r.persist(rangeReserved, rangeEvent{ID: plan.id(), Plan: wire})
	if err == nil {
		_, err = r.persist(rangeFenced, rangeEvent{ID: plan.id()})
	}
	r.mu.Unlock()
	// This fixture injects journal transitions directly rather than running
	// the normal source-fence driver, which dirties the authority image before
	// publishing its fence. Capture that same header alongside the journal.
	if err == nil {
		s.dirtyVolumeAuthority()
	}
	dir := s.accountingDir
	canonicalWarmupFixture(t, s)
	if e := s.Close(); err == nil {
		err = e
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	s, err = Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO {
		return &blockedCensusIO{VolumeIO: v, entered: entered, release: release}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { unblock(); s.Close() }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no cold census")
	}
	if s.scopes == nil {
		t.Fatal("HTTP could start without replayed fences")
	}
	b, err := s.Bucket(volume.ID(bucket))
	if err != nil {
		t.Fatal(err)
	}
	if data, _, err := b.Get(ctx, userPrincipal(t, s), volume.ObjectID(id)); statusOf(err) != 503 {
		t.Fatal("served fenced old-source copy", string(data), err)
	}
	if err = s.checkObjectOwner(volume.ID(bucket), volume.ObjectID{0x90}, true); err != nil {
		t.Fatal("unaffected range blocked", err)
	}
}

func TestStorageWarmupReadonlyCOWDoesNotWriteStorage(t *testing.T) {
	path, bucket, id, _, _ := warmupFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	s, err := Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO {
		return &blockedCensusIO{VolumeIO: v, entered: entered, release: release}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { unblock(); s.Close() }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no blocked census")
	}
	var beforeWrites, beforeSyncs uint64
	for _, v := range s.quotaVolumes() {
		stats := v.IOStats()
		beforeWrites += stats.WriteOps
		beforeSyncs += stats.SyncOps
	}
	capture := client.Encoder{}
	capture.ID(bucket)
	capture.B = append(capture.B, id[:]...)
	capture.Bool(false)
	capture.Bool(false)
	raw, err := s.cowPeerMessage(context.Background(), client.Message{Kind: client.Request, Opcode: peerCowCapture, Body: capture.B})
	if err != nil {
		t.Fatal(err)
	}
	d := client.Decoder{B: raw}
	if !d.Bool() {
		t.Fatal("missing read capture")
	}
	snapshot := d.ID()
	read := client.Encoder{}
	read.ID(snapshot)
	read.U64(0)
	read.U64(uint64(len("persistent warmup payload")))
	raw, err = s.cowPeerMessage(context.Background(), client.Message{Kind: client.Request, Opcode: peerCowRead, Body: read.B})
	if err != nil {
		t.Fatal(err)
	}
	d = client.Decoder{B: raw}
	if string(d.Blob()) != "persistent warmup payload" || d.Done() != nil {
		t.Fatal("incorrect inherited read")
	}
	closeBody := client.Encoder{}
	closeBody.ID(snapshot)
	if _, err = s.cowPeerMessage(context.Background(), client.Message{Kind: client.Request, Opcode: peerCowClose, Body: closeBody.B}); err != nil {
		t.Fatal(err)
	}
	var writes, syncs uint64
	for _, v := range s.quotaVolumes() {
		stats := v.IOStats()
		writes += stats.WriteOps
		syncs += stats.SyncOps
	}
	if writes != beforeWrites || syncs != beforeSyncs {
		t.Fatal("read-only COW wrote/synced storage", beforeWrites, writes, beforeSyncs, syncs)
	}
	for _, op := range []uint16{peerVerifyFrontend, peerCowCapture, peerCowRead, peerCowClose, peerCowInventory} {
		if !storageWarmReadMessage(client.Message{Opcode: op}) {
			t.Fatalf("read operation %04x blocked", op)
		}
	}
	for _, op := range []uint16{peerCowMaterialize, peerCowSync, 0x0121, client.ObjectAccepted, client.VolumeGrow, client.BucketCreate, client.ConnectionSync, peerPGRebuildRequest} {
		if storageWarmReadMessage(client.Message{Opcode: op}) {
			t.Fatalf("mutation %04x admitted", op)
		}
	}
}
