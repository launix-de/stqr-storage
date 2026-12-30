// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestReplicaDeliveryFence(t *testing.T) {
	for _, restart := range []string{"connected", "follower", "owner"} {
		t.Run(restart, func(t *testing.T) { checkDeliveryFence(t, restart) })
	}
}

func checkDeliveryFence(t *testing.T, restart string) {
	id := volume.ObjectID{5}
	owner, peer, b, actor, row := twoCopyOwners(t, "delivery", 32<<20, id)
	follower, err := peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	s := owner.node
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	started, release := make(chan struct{}, 1), make(chan struct{})
	call := s.replicas.call
	s.replicas.call = func(ctx context.Context, node client.ID, op uint16, data []byte) ([]byte, error) {
		if op == peerReplicaChunk {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return call(ctx, node, op, data)
	}
	opts := func(buffered bool) volume.Options {
		return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: buffered}
	}
	if _, err = b.Put(ctx, actor, id, []byte("old"), opts(false)); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{77}, 128<<10)
	if _, err = b.Put(ctx, actor, id, want, opts(true)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("transfer did not start")
	}
	if got, _, e := b.Get(ctx, actor, id); e != nil || !bytes.Equal(got, want) {
		t.Fatalf("owner read %v, %d bytes", e, len(got))
	}
	var redirect *objectRedirect
	if _, _, e := follower.Get(ctx, actor, id); !errors.As(e, &redirect) || !redirect.temporary {
		t.Fatalf("stale follower allowed: %v", e)
	}
	s.mu.RLock()
	store := s.volumes[row.Locations[0].Volume.String()].store
	s.mu.RUnlock()
	cut := map[*volume.Volume]uint64{store: store.Header().Generation}
	wait, cancelWait := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancelWait()
	if err = s.checkpointCut(wait, b.ID(), cut, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("early sync %v", err)
	}
	if restart == "owner" {
		if err = store.CheckpointThrough(cut[store]); err != nil {
			t.Fatal(err)
		}
		owner = restartDaemonTestNode(t, owner)
		s = owner.node
		s.mu.RLock()
		store = s.volumes[row.Locations[0].Volume.String()].store
		s.mu.RUnlock()
		cut = map[*volume.Volume]uint64{store: store.Header().Generation}
	}
	if restart == "follower" {
		peer = restartDaemonTestNode(t, peer)
		follower, err = peer.node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		if got, _, e := follower.Get(ctx, actor, id); e == nil {
			t.Fatalf("unguarded after restart %q", got)
		}
	}
	close(release)
	if err = s.checkpointCut(ctx, b.ID(), cut, nil); err != nil {
		t.Fatal(err)
	}
	// While the peer connection is warming a temporary redirect is valid.
	// Never retry a stale successful read.
	checkFollower := func() {
		t.Helper()
		for {
			got, _, e := follower.Get(ctx, actor, id)
			var redirect *objectRedirect
			if errors.As(e, &redirect) && redirect.temporary {
				select {
				case <-ctx.Done():
					t.Fatal("replica did not resume reads")
				case <-time.After(5 * time.Millisecond):
					continue
				}
			}
			if e != nil || !bytes.Equal(got, want) {
				t.Fatalf("follower read %v, %d bytes", e, len(got))
			}
			return
		}
	}
	checkFollower()
	peer = restartDaemonTestNode(t, peer)
	follower, err = peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	checkFollower()
}

func TestReplicaDeliveryRanges(t *testing.T) {
	id := volume.ObjectID{31}
	owner, peer, b, actor, row := twoCopyOwners(t, "delta-delivery", 32<<20, id)
	follower, err := peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	s := owner.node
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	s.mu.RLock()
	store := s.volumes[row.Locations[0].Volume.String()].store
	s.mu.RUnlock()
	opts := func() volume.Options {
		return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}
	}
	check := func(want string) {
		t.Helper()
		if err := s.checkpointCut(ctx, b.ID(), map[*volume.Volume]uint64{store: store.Header().Generation}, nil); err != nil {
			t.Fatal(err)
		}
		for _, copy := range []*Bucket{b, follower} {
			got, _, e := copy.Get(ctx, actor, id)
			if e != nil || string(got) != want {
				t.Fatalf("expected %q, got %q: %v", want, got, e)
			}
		}
	}
	if _, err = b.Put(ctx, actor, id, []byte("base"), opts()); err != nil {
		t.Fatal(err)
	}
	check("base")
	if _, err = b.PutRange(ctx, actor, id, 1, []byte("aZ"), opts()); err != nil {
		t.Fatal(err)
	}
	check("baZe")
	if _, err = b.CAS(ctx, actor, id, 2, []byte("Z"), []byte("s"), opts()); err != nil {
		t.Fatal(err)
	}
	check("base")
	request := opts()
	if _, err = b.Append(ctx, actor, id, []byte("!"), request); err != nil {
		t.Fatal(err)
	}
	check("base!")
	if _, err = b.Append(ctx, actor, id, []byte("!"), request); err != nil {
		t.Fatal(err)
	}
	check("base!")
	o := opts()
	o.WholeObject = true
	if _, err = b.CAS(ctx, actor, id, 0, []byte("base!"), []byte("new"), o); err != nil {
		t.Fatal(err)
	}
	check("new")
	data := bytes.Repeat([]byte("X"), 96<<10)
	if _, err = b.Append(ctx, actor, id, data, opts()); err != nil {
		t.Fatal(err)
	}
	check("new" + string(data))
	if _, err = b.CAS(ctx, actor, id, 3, data, bytes.Repeat([]byte("Y"), len(data)), opts()); err != nil {
		t.Fatal(err)
	}
	check("new" + string(bytes.Repeat([]byte("Y"), len(data))))
	if _, err = b.PutRange(ctx, actor, id, 3, data, opts()); err != nil {
		t.Fatal(err)
	}
	check("new" + string(data))
}
