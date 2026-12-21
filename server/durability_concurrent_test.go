// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"net/http/httptest"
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
