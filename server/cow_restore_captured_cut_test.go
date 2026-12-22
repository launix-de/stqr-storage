// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func restoreCutContext(t *testing.T, s *Server, b *Bucket, info volume.Info) context.Context {
	t.Helper()
	topology, err := s.cowTopology()
	if err != nil {
		t.Fatal(err)
	}
	proof, err := topology.proof(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	source := volume.ID{}
	if !info.Deleted {
		source = b.ID()
	}
	ctx := context.WithValue(context.Background(), objectBindingKey{}, struct{}{})
	return context.WithValue(ctx, cowRestoreKey{}, cowRestore{info: info, source: source, proof: proof})
}

// Observe the checkpoint returned by the native attempt before the normal
// mutation loop consumes it. Preserve its pre-publication stripe retries.
func restoreCutAttempt(ctx context.Context, b *Bucket, id volume.ObjectID, length uint64, src io.ReadSeeker) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var required objectAdmissionRetry
	ctx = context.WithValue(ctx, objectAdmissionRetryKey{}, &required)
	opt := volume.Options{RequestID: volume.ID(client.NewRequestID())}
	for {
		_, err := b.mutateAttempt(ctx, principal{cowInternal: true}, id, cowRestoreOpcode, 0, length, src, nil, opt)
		if !required.include(err) || ctx.Err() != nil {
			return err
		}
		if _, err := src.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}
}

// A real accepted write is deliberately placed after every preflush. The old
// restore path can never reach publication in this valid interleaving, even
// though each individual physical fence finishes immediately.
func TestSmallCowRestoreDoesNotChaseNewAcceptedTail(t *testing.T) {
	s, v, _, b, other := authorityFenceFixture(t)
	actor := quotaPrincipal(t, s)
	accepted := func(n byte) {
		t.Helper()
		if _, err := other.Put(context.Background(), actor, volume.ObjectID{70}, []byte{n}, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	accepted(1)
	ctx := restoreCutContext(t, s, b, volume.Info{Deleted: true})
	id := volume.ObjectID{71}
	source := bytes.NewReader(nil)
	var published *publishedCheckpoint
	for turn := 0; turn < 4; turn++ {
		err := restoreCutAttempt(ctx, b, id, 0, source)
		if errors.As(err, &published) {
			break
		}
		var preflush *acceptedCheckpoint
		if !errors.As(err, &preflush) {
			t.Fatalf("small durable restore did not capture its publication: %T %v", err, err)
		}
		if err := preflush.volume.CheckpointThrough(preflush.generation); err != nil {
			t.Fatal(err)
		}
		accepted(byte(turn + 2))
	}
	if published == nil {
		t.Fatal("restore chased four newer accepted tails without publishing its preimage")
	}
	if published.volume != v || published.generation == 0 || v.IsDurableThrough(published.generation) {
		t.Fatal("restore lost captured unconfirmed cut", published)
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.RecordInfo(volume.Key{Bucket: b.ID(), Object: id})
	h.Close()
	if err != nil || !info.Deleted {
		t.Fatal("tombstone not atomically published", info, err)
	}
	if err := v.CheckpointThrough(published.generation); err != nil {
		t.Fatal(err)
	}
	if !v.IsDurableThrough(published.generation) {
		t.Fatal("explicit durable restore cut not confirmed")
	}
}

func TestDurableCowRestoreConfirmsOwnCutWhileAcceptedWritersContinue(t *testing.T) {
	s, v, probe, b, other := authorityFenceFixture(t)
	actor := quotaPrincipal(t, s)
	if _, err := other.Put(context.Background(), actor, volume.ObjectID{80}, []byte("unrelated-tail"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	probe.mu.Lock()
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	ctx := restoreCutContext(t, s, b, volume.Info{Deleted: true})
	id := volume.ObjectID{81}
	done := make(chan error, 1)
	go func() {
		_, err := b.mutateUnmetered(ctx, principal{cowInternal: true}, id, cowRestoreOpcode, 0, 0, bytes.NewReader(nil), nil, volume.Options{RequestID: volume.ID(client.NewRequestID())})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("durable COW restore did not reach physical fence")
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.RecordInfo(volume.Key{Bucket: b.ID(), Object: id})
	h.Close()
	if err != nil || !info.Deleted {
		unblock()
		<-done
		t.Fatalf("first physical fence preceded COW publication: %+v %v", info, err)
	}
	ownCut := v.Header().Generation
	select {
	case err := <-done:
		t.Fatal("durable preimage ACK escaped blocked physical fence", err)
	default:
	}
	writes := make(chan error, 1)
	go func() {
		for n := byte(1); n <= 8; n++ {
			if _, err := other.Put(context.Background(), actor, volume.ObjectID{82}, []byte{n}, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
				writes <- err
				return
			}
		}
		writes <- nil
	}()
	select {
	case err := <-writes:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		unblock()
		<-done
		t.Fatal("COW durability wait serialized independent accepted writers")
	}
	later := v.Header().Generation
	if later <= ownCut {
		t.Fatal("fixture did not produce a newer accepted tail")
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("COW restore chased later accepted generations")
	}
	if !v.IsDurableThrough(ownCut) || v.IsDurableThrough(later) {
		t.Fatal("durable COW ACK did not preserve exact captured cut", ownCut, later)
	}
}

func TestCowRestoreBufferedCutUsesEncodedLengthAndPreservesSparseBytes(t *testing.T) {
	s, v, _, b, other := authorityFenceFixture(t)
	actor := quotaPrincipal(t, s)
	if _, err := other.Put(context.Background(), actor, volume.ObjectID{90}, []byte("tail"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	info := volume.Info{Length: 8 << 20}
	data := append(make([]byte, 100), []byte("data")...)
	snapshot := &cowSnapshot{Info: info, Extents: []volume.Extent{{Offset: 100, Length: 4}}, Data: bytes.NewReader(data)}
	stream, err := newCowStream(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if stream.length != 20 {
		t.Fatal("fixture encoded length", stream.length)
	}
	ctx := restoreCutContext(t, s, b, info)
	id := volume.ObjectID{91}
	err = restoreCutAttempt(ctx, b, id, uint64(stream.length), stream)
	var published *publishedCheckpoint
	if !errors.As(err, &published) {
		t.Fatalf("small encoded sparse stream did not use captured cut: %T %v", err, err)
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	raw, got, err := h.GetRange(volume.Key{Bucket: b.ID(), Object: id}, 96, 12)
	usage, usageErr := h.StorageUsage()
	h.Close()
	if err != nil || got.Length != info.Length || !bytes.Equal(raw, []byte{0, 0, 0, 0, 'd', 'a', 't', 'a', 0, 0, 0, 0}) {
		t.Fatal("sparse bytes or logical length changed", raw, got, err)
	}
	if usageErr != nil {
		t.Fatal(usageErr)
	}
	found := false
	for _, row := range usage {
		if row.Bucket == b.ID() {
			found = true
			if row.Logical < info.Length || row.Physical >= 1<<20 {
				t.Fatal("restore allocation/accounting lost sparse bound", row)
			}
		}
	}
	if !found {
		t.Fatal("restore accounting missing bucket")
	}
	if err := v.CheckpointThrough(published.generation); err != nil {
		t.Fatal(err)
	}
	// A genuinely oversized encoded stream must retain legacy durable admission.
	if _, err := other.Put(context.Background(), actor, volume.ObjectID{92}, []byte("new-tail"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	largeInfo := volume.Info{Length: 1<<20 + 1}
	large := bytes.NewReader(make([]byte, 1<<20+17))
	ctx = restoreCutContext(t, s, b, largeInfo)
	err = restoreCutAttempt(ctx, b, volume.ObjectID{93}, uint64(large.Len()), large)
	var preflush *acceptedCheckpoint
	if !errors.As(err, &preflush) || large.Len() != 1<<20+17 {
		t.Fatalf("large encoded restore eligibility expanded or source consumed: %T %v", err, err)
	}
}
