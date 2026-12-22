// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type serverFlushGate struct {
	volume.VolumeIO
	mu               sync.Mutex
	entered, release chan struct{}
}

func (d *serverFlushGate) Sync() error {
	d.mu.Lock()
	entered, release := d.entered, d.release
	if entered != nil {
		d.entered = nil
		close(entered)
	}
	d.mu.Unlock()
	if release != nil {
		<-release
	}
	return d.VolumeIO.Sync()
}
func TestAcceptedVolumeSwitchWaitsOnlyForExplicitSync(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "a", "hdd", 32<<20)
	b := addReplicaDataVolume(t, s, "b", "hdd", 32<<20)
	other := addReplicaDataVolume(t, s, "other", "hdd", 32<<20)
	var gate *serverFlushGate
	a := replaceTestVolumeIO(t, s, "a", func(v volume.VolumeIO) volume.VolumeIO { gate = &serverFlushGate{VolumeIO: v}; return gate })
	bucket := placedTestBucket(t, s, "switching", b)
	independent := placedTestBucket(t, s, "independent", other)
	key := volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{1}}
	h, err := b.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(key, []byte("old"), volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	h, err = a.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{2}}, []byte("dependency"), volume.Options{Accepted: true})
	generation, _ := h.Generation()
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	s.recordAccepted(bucket.ID(), a, generation)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	gate.mu.Lock()
	gate.entered, gate.release = entered, release
	gate.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := quotaPrincipal(t, s)
	finished := make(chan error, 1)
	go func() {
		_, err := bucket.Put(ctx, p, key.Object, []byte("next"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true})
		finished <- err
	}()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-entered:
		t.Fatal("changing destination started an unrequested flush")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	mark, pending := s.acceptedMark(bucket.ID())
	if !pending {
		t.Fatal("missing accepted mark")
	}
	fence := client.Encoder{}
	fence.ID(client.BucketID(bucket.ID()))
	fence.ID(mark.Boot)
	fence.U64(mark.Sequence)
	go func() {
		_, _, err := s.executeSync(ctx, client.Message{Opcode: client.BucketSync, Body: fence.B}, nil, p)
		finished <- err
	}()
	select {
	case <-entered:
	case err := <-finished:
		t.Fatalf("explicit fence did not reach storage: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	separate := make(chan error, 1)
	go func() {
		_, err := independent.Put(ctx, p, volume.ObjectID{3}, []byte("independent"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true})
		separate <- err
	}()
	select {
	case err := <-separate:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("one volume's flush held the global node gate")
	}
	select {
	case err := <-finished:
		t.Fatalf("explicit Sync passed an unfinished checkpoint: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	h, err = b.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	_, err = h.CopyTo(key, 0, 4, &got)
	h.Close()
	if err != nil || got.String() != "next" {
		t.Fatalf("retry consumed or changed the payload: %q %v", got.String(), err)
	}
	if !a.IsDurableThrough(generation) {
		t.Fatal("dependency was not durable")
	}
}

func placedTestBucket(t *testing.T, s *Server, name string, v *volume.Volume) *Bucket {
	t.Helper()
	g := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, g, 0, PlacementMask{Storage: &storage, Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesWhitelist, Volumes: []string{v.Identity().VolumeID.String()}}}})
	return replicaTestBucket(t, s, g, name)
}

func TestDefaultPutWaitsOnlyAtSync(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "default-write", "hdd", 32<<20)
	var gate *serverFlushGate
	var disk *referenceFailureIO
	replaceTestVolumeIO(t, s, "default-write", func(v volume.VolumeIO) volume.VolumeIO {
		disk = &referenceFailureIO{VolumeIO: v}
		gate = &serverFlushGate{VolumeIO: disk}
		return gate
	})
	b, _ := createProtocolBucket(t, s, "default-write")
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := s.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, host.URL, a.Username, a.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	baseline := client.ObjectID{16}
	if _, err = c.Put(ctx, baseline, []byte("confirmed"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	peers := []*client.Client{}
	for n := byte(1); n <= 2; n++ {
		peer, e := client.Dial(ctx, host.URL, a.Username, a.Password, client.ID(b.ID()), "fs")
		if e != nil {
			t.Fatal(e)
		}
		defer peer.Close()
		if _, e = peer.Put(ctx, client.ObjectID{n}, []byte("pending"), client.PutOptions{}); e != nil {
			t.Fatal(e)
		}
		peers = append(peers, peer)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	gate.mu.Lock()
	gate.entered, gate.release = entered, release
	gate.mu.Unlock()
	id := client.ObjectID{17}
	done := make(chan error, 1)
	go func() { _, err := c.Put(ctx, id, []byte("visible"), client.PutOptions{}); done <- err }()
	select {
	case <-entered:
		t.Fatal("default PUT requested a flush")
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	data, _, err := c.Get(ctx, id)
	if err != nil || string(data) != "visible" {
		t.Fatal(string(data), err)
	}
	go func() { done <- c.Sync(ctx) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("Sync bypassed flush", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, peer := range peers {
		go func() { done <- peer.Sync(ctx) }()
	}
	later, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if data, _, err = c.Get(later, id); err != nil || string(data) != "visible" {
		t.Fatal("GET blocked by Sync", err)
	}
	if _, err = c.Put(later, client.ObjectID{18}, []byte("later"), client.PutOptions{}); err != nil {
		t.Fatal("PUT blocked by Sync", err)
	}
	select {
	case err := <-done:
		t.Fatal("premature barrier", err)
	default:
	}
	disk.fail.Store(true)
	unblock()
	for range len(peers) + 1 {
		select {
		case err := <-done:
			if err == nil || ctx.Err() != nil {
				t.Fatal("failed barrier", err)
			}
		case <-ctx.Done():
			t.Fatal("stuck barrier")
		}
	}
	disk.fail.Store(false)
	// A failed checkpoint fences the old volume. Reopen an independent
	// image before performing the next healthy write and explicit barrier.
	reopen := func(dev volume.VolumeIO) (*volume.Volume, volume.VolumeIO) {
		t.Helper()
		n, e := dev.Size()
		if e != nil {
			t.Fatal(e)
		}
		buf := make([]byte, n)
		if _, e = dev.ReadAt(buf, 0); e != nil {
			t.Fatal(e)
		}
		mem, e := volume.NewMemory(n)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = mem.WriteAt(buf, 0); e != nil {
			t.Fatal(e)
		}
		recovered, e := volume.Open(mem, volume.OpenOptions{})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { recovered.Close() })
		return recovered, mem
	}
	verify := func(v *volume.Volume, oid client.ObjectID, want string) {
		t.Helper()
		h, e := v.Open(false)
		if e != nil {
			t.Fatal(e)
		}
		defer h.Close()
		got, _, e := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID(oid)})
		if e != nil || string(got) != want {
			t.Fatalf("after recovery got %q want %q: %v", got, want, e)
		}
	}
	recovered, image := reopen(disk)
	verify(recovered, baseline, "confirmed")
	g := connectionTestPut(t, recovered, volume.Key{Bucket: b.ID(), Object: volume.ObjectID(id)}, "recovered")
	if err = recovered.CheckpointThrough(g); err != nil {
		t.Fatal(err)
	}
	again, _ := reopen(image)
	verify(again, baseline, "confirmed")
	verify(again, id, "recovered")
}

func TestReplicaVisibilityBeforeSync(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	left := addReplicaDataVolume(t, a.node, "first", "hdd", 32<<20)
	right := addReplicaDataVolume(t, b.node, "second", "hdd", 32<<20)
	awaitReplicaDestinations(t, a.node, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, a.node, group, "deferred")
	_, primary, _ := replicaPlacementNodes(t, a.node, b.node, bucket)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	admin := a.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, primary.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	oid := client.ObjectID{17}
	v := []*volume.Volume{left, right}
	for _, store := range v {
		if err := store.CheckpointThrough(store.Header().Generation); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = c.Put(ctx, oid, []byte("vis"), client.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	for i, store := range v {
		if store.IsDurableThrough(store.Header().Generation) {
			t.Errorf("PUT forced copy %d", i)
		}
	}
	if _, err = c.Append(ctx, oid, []byte("ible"), client.AppendOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	generations := []uint64{left.Header().Generation, right.Header().Generation}
	for i, store := range v {
		if store.IsDurableThrough(generations[i]) {
			t.Errorf("copy %d already durable before Sync at generation %d", i, generations[i])
		}
	}
	for _, n := range []*Server{a.node, b.node} {
		live, e := n.Bucket(bucket.ID())
		if e != nil {
			t.Fatal(e)
		}
		data, _, e := live.Get(ctx, userPrincipal(t, a.node), volume.ObjectID(oid))
		if e != nil || string(data) != "visible" {
			t.Fatal("missing visible copy", e)
		}
	}
	call := primary.replicas.call
	primary.replicas.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		if op == peerReplicaSync {
			return nil, fail(503, "required peer unavailable")
		}
		return call(ctx, node, op, body)
	}
	_, _, err = primary.executeSync(ctx, checkpointServerMessage(t, primary, bucket), nil, userPrincipal(t, a.node))
	primary.replicas.call = call
	if err == nil {
		t.Fatal("Sync acknowledged without required peer")
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i, store := range v {
		if !store.IsDurableThrough(generations[i]) {
			t.Errorf("Sync missed copy %d", i)
		}
		// Reopen a byte-for-byte image before closing either daemon. A graceful
		// shutdown checkpoint would conceal an incomplete client barrier.
		node := []*Server{a.node, b.node}[i]
		node.mu.RLock()
		path := node.volumes[store.Identity().VolumeID.String()].config.Path
		node.mu.RUnlock()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		image := filepath.Join(t.TempDir(), "post-sync")
		if err = os.WriteFile(image, raw, 0600); err != nil {
			t.Fatal(err)
		}
		dev, err := volume.OpenFile(image)
		if err != nil {
			t.Fatal(err)
		}
		recovered, err := volume.Open(dev, volume.OpenOptions{})
		if err != nil {
			dev.Close()
			t.Fatal(err)
		}
		defer recovered.Close()
		h, err := recovered.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		data, _, err := h.Get(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID(oid)})
		h.Close()
		if err != nil || string(data) != "visible" {
			t.Fatalf("copy %d lost synced data: %q, %v", i, data, err)
		}

	}
}
func TestConnectionFenceExcludesLaterPeer(t *testing.T) {
	s := testServer(t)
	ws := connectionTestSession(s)
	b := volume.ID{1}
	ws.authorization = &connectionAuthorization{bucketID: b}
	v, err := volume.NewRAM(16 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	var calls []byte
	s.replicas = &replicaManager{call: func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		calls = append(calls, node[0])
		if node[0] == 3 {
			return nil, fail(503, "only later peer offline")
		}
		return nil, nil
	}}
	write := func(n byte) func() {
		m := connectionTestMessage(client.ObjectAccepted, client.FireAndForget)
		if !ws.admitConnectionMessage(m) {
			t.Fatal("admission")
		}
		return func() {
			g := connectionTestPut(t, v, volume.Key{Bucket: b, Object: volume.ObjectID{n}}, "v")
			touchConnectionVolume(ws.connectionContext(ws.ctx, m.ID), v, g)
			if err := s.noteReplica(ws.connectionContext(ws.ctx, m.ID), b, client.Location{Node: client.ID{n}, Volume: client.ID{n}}, (client.CommitMark{Boot: client.ID{n}, Sequence: g}).MarshalBinary()); err != nil {
				t.Fatal(err)
			}
			ws.completeConnectionMessage(m, 201, nil)
		}
	}
	finish := write(2)
	fence := connectionTestMessage(client.ConnectionSync, client.Request)
	if !ws.admitConnectionMessage(fence) {
		t.Fatal("fence admission")
	}
	write(3)()
	finish()
	_, status := ws.executeConnectionSync(ws.ctx, fence)
	t.Logf("peer calls %v, original fence returned %d (expected 200)", calls, status)
	if status != 200 || !bytes.Equal(calls, []byte{2}) {
		t.FailNow()
	}
	next := connectionTestMessage(client.ConnectionSync, client.Request)
	if !ws.admitConnectionMessage(next) {
		t.Fatal("second admission")
	}
	if _, pending := s.acceptedMark(b); !pending {
		t.Fatal("later peer was retired by the first fence")
	}
	if _, status = ws.executeConnectionSync(ws.ctx, next); status != 503 {
		t.Fatalf("missing proof returned %d", status)
	}
	s.replicas.call = func(context.Context, client.ID, uint16, []byte) ([]byte, error) { return nil, nil }
	if _, status = ws.executeConnectionSync(ws.ctx, next); status != 200 {
		t.Fatal("retry failed", status)
	}
	if _, pending := s.acceptedMark(b); pending {
		t.Fatal("confirmed prefix still pending")
	}
}

func TestBucketSyncUsesRequestedDependencies(t *testing.T) {
	s := storageTestServer(t)
	a := addReplicaDataVolume(t, s, "prefix", "hdd", 16<<20)
	later := addReplicaDataVolume(t, s, "later", "hdd", 16<<20)
	b := placedTestBucket(t, s, "prefix", a)
	p := quotaPrincipal(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peer := func(n byte, g uint64) {
		if err := s.noteReplica(ctx, b.ID(), client.Location{Node: client.ID{n}, Volume: client.ID{n}}, (client.CommitMark{Boot: client.ID{1}, Sequence: g}).MarshalBinary()); err != nil {
			t.Fatal(err)
		}
	}
	record := func(v *volume.Volume, n byte) uint64 {
		g := connectionTestPut(t, v, volume.Key{Bucket: b.ID(), Object: volume.ObjectID{n}}, "value")
		s.recordAccepted(b.ID(), v, g)
		return g
	}
	first := record(a, 1)
	peer(2, 7)
	mark, _ := s.acceptedMark(b.ID())
	late := record(later, 2)
	peer(2, 8)
	peer(3, 9)
	last, _ := s.acceptedMark(b.ID())
	syncMark := func(m client.CommitMark) error {
		e := client.Encoder{}
		e.ID(client.ID(b.ID()))
		e.ID(m.Boot)
		e.U64(m.Sequence)
		_, _, err := s.executeSync(ctx, client.Message{Opcode: client.BucketSync, Body: e.B}, nil, p)
		return err
	}
	allow := false
	s.replicas = &replicaManager{call: func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		d := client.Decoder{B: body}
		d.ID()
		d.ID()
		if node[0] != 2 || d.U64() != 7 || !allow {
			return nil, fail(503, "unproven replica")
		}
		return nil, nil
	}}
	if syncMark(mark) == nil {
		t.Fatal("old prefix succeeded without peer")
	}
	if !a.IsDurableThrough(first) || later.IsDurableThrough(late) {
		t.Fatal("incorrect local prefix")
	}
	allow = true
	if err := syncMark(mark); err != nil {
		t.Fatal("earlier proof", err)
	}
	if syncMark(last) == nil {
		t.Fatal("new prefix missing proof")
	}
}
