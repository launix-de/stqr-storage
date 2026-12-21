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
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	a := s.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, host.URL, a.Username, a.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
	disk.fail.Store(true)
	unblock()
	if err := <-done; err == nil {
		t.Fatal("failed barrier", err)
	}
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
	err = primary.syncReplicas(ctx, bucket.ID())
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
