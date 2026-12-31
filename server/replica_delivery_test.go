// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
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

func TestReplicaDeliveryColdBase(t *testing.T) {
	for _, op := range []string{"CAS", "PutRange", "Append", "Trunc"} {
		t.Run(op, func(t *testing.T) { checkColdBase(t, op) })
	}
}

// Reproduce loss of an unsynced overwrite on one side with the same length
// and namespace generation. A later write must repair untouched bytes too.
func checkColdBase(t *testing.T, op string) {
	id := volume.ObjectID{5}
	owner, peer, b, actor, row := twoCopyOwners(t, "review-cold", 32<<20, id)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req := func(acc bool) volume.Options {
		return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: acc}
	}
	old := bytes.Repeat([]byte{7}, 128<<10)
	want := bytes.Repeat([]byte{8}, 128<<10)
	prior, err := b.Put(ctx, actor, id, old, req(false))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(peer.node.volumesDir, "data")
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := b.Put(ctx, actor, id, want, req(true))
	if err != nil {
		t.Fatal(err)
	}
	if prior != info {
		t.Fatal("expected indistinguishable metadata")
	}
	s := owner.node
	for {
		s.durability.mu.Lock()
		n := len(s.durability.buckets[b.ID()].deliveries)
		s.durability.mu.Unlock()
		if n == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	s.mu.RLock()
	store := s.volumes[row.Locations[0].Volume.String()].store
	s.mu.RUnlock()
	if err := store.CheckpointThrough(store.Header().Generation); err != nil {
		t.Fatal(err)
	}
	peer.close()
	owner.close()
	for _, d := range []*daemonTestNode{peer, owner} {
		path := d.node.writeEpochProofPath
		if e := os.Rename(path, path+".simulated-shutdown"); e != nil && !os.IsNotExist(e) {
			t.Fatal(e)
		}
	}
	if err := os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	peer = restartDaemonTestNode(t, peer)
	owner = restartDaemonTestNode(t, owner)
	b, err = owner.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	f, err := peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if !peer.node.recheckReplicas || peer.node.writeEpochRestored || owner.node.writeEpochRestored {
		t.Fatal("not a cold restart")
	}

	awaitPeerObservation(t, owner.node, row.Locations[1].Node, func(p *peerObservation) bool { return p.online })
	awaitPeerObservation(t, peer.node, row.Locations[0].Node, func(p *peerObservation) bool { return p.online })
	primary, _, err := b.Get(ctx, actor, id)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(primary, want) {
		t.Fatal("owner lost the checkpointed value")
	}
	copyData, _, e := f.Get(ctx, actor, id)
	var redirect *objectRedirect
	if !errors.As(e, &redirect) || !redirect.temporary {
		t.Fatalf("unproven replica read after boot: %v (%d bytes)", e, len(copyData))
	}
	switch op {
	case "CAS":
		_, err = b.CAS(ctx, actor, id, 0, []byte{8}, []byte{9}, req(false))
		want[0] = 9
	case "PutRange":
		_, err = b.PutRange(ctx, actor, id, 0, []byte{9}, req(false))
		want[0] = 9
	case "Append":
		_, err = b.Append(ctx, actor, id, []byte{9}, req(false))
		want = append(want, 9)
	case "Trunc":
		want = want[:len(want)-1]
		_, err = b.Trunc(ctx, actor, id, uint64(len(want)), req(false))
	}
	if err != nil {
		t.Fatal(err)
	}
	primary, _, err = b.Get(ctx, actor, id)
	if err != nil {
		t.Fatal(err)
	}
	copyData, _, e = f.Get(ctx, actor, id)
	if e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(primary, want) || !bytes.Equal(copyData, want) {
		t.Fatal("durable mutation failed to restore identical complete values")
	}
}

// A running follower can also have the newer unsynced bytes. Once the
// owner reconnects, reads and subsequent deltas must use its surviving version.
func TestReplicaDeliveryOwnerRollback(t *testing.T) {
	t.Run("live", func(t *testing.T) { checkOwnerRollback(t, false) })
	t.Run("restored", func(t *testing.T) { checkOwnerRollback(t, true) })
}
func checkOwnerRollback(t *testing.T, restart bool) {
	id := volume.ObjectID{17}
	owner, peer, b, actor, row := twoCopyOwners(t, "owner-rollback", 32<<20, id)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	opts := func(buffered bool) volume.Options {
		return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: buffered}
	}
	old := bytes.Repeat([]byte{7}, 128<<10)
	if _, err := b.Put(ctx, actor, id, old, opts(false)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(owner.node.volumesDir, "data")
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Put(ctx, actor, id, bytes.Repeat([]byte{8}, len(old)), opts(true)); err != nil {
		t.Fatal(err)
	}
	for {
		data, _, e := f.Get(ctx, actor, id)
		if e == nil && len(data) == len(old) && data[0] == 8 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err(), e)
		}
		time.Sleep(time.Millisecond)
	}
	if restart {
		peer.close()
	}
	owner.close()
	if err = os.Rename(owner.node.writeEpochProofPath, owner.node.writeEpochProofPath+".old"); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	owner = restartDaemonTestNode(t, owner)
	if restart {
		peer = restartDaemonTestNode(t, peer)
		if !peer.node.writeEpochRestored {
			t.Fatal("missing clean follower proof")
		}
		f, err = peer.node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
	}
	awaitPeerObservation(t, peer.node, row.Locations[0].Node, func(p *peerObservation) bool { return p.online && p.connection.Boot == owner.node.boot })
	awaitPeerObservation(t, owner.node, row.Locations[1].Node, func(p *peerObservation) bool { return p.online })
	var redirect *objectRedirect
	if _, _, err = f.Get(ctx, actor, id); !errors.As(err, &redirect) || !redirect.temporary {
		t.Errorf("unverified follower read after owner rollback: %v", err)
	}
	b, err = owner.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.CAS(ctx, actor, id, 0, []byte{7}, []byte{9}, opts(false)); err != nil {
		t.Fatal(err)
	}
	old[0] = 9
	data, _, err := f.Get(ctx, actor, id)
	if err != nil || !bytes.Equal(data, old) {
		t.Fatal("owner repair", err)
	}
}

func TestReplicaDeliveryMappedDuplex(t *testing.T) {
	id := volume.ObjectID{17}
	owner, peer, b, actor, row := twoCopyOwners(t, "mapped", 32<<20, id)
	s, node := owner.node, row.Locations[1].Node
	follower, err := peer.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	awaitPeerObservation(t, s, node, func(o *peerObservation) bool {
		return o.online && s.acceptedPeer(node) != nil
	})
	var mapped, copied atomic.Bool
	call := s.replicas.call
	s.replicas.call = func(ctx context.Context, node client.ID, op uint16, data []byte) ([]byte, error) {
		if op == peerReplicaChunk {
			if _, ok := ctx.(*mappedChunk); ok {
				mapped.Store(true)
			} else {
				copied.Store(true)
			}
		}
		return call(ctx, node, op, data)
	}
	s.mu.RLock()
	store := s.volumes[row.Locations[0].Volume.String()].store
	s.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, direct := range []bool{true, false} {
		if !direct {
			s.inboundPeers.Delete(node)
		}
		mapped.Store(false)
		copied.Store(false)
		want := make([]byte, 1<<20)
		for i := range want {
			want[i] = byte(i ^ (i >> 11))
			if direct {
				want[i] ^= 0xff
			}
		}
		if _, err := b.Put(ctx, actor, id, want, volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
			t.Fatal(err)
		}
		if err := s.checkpointCut(ctx, b.ID(), map[*volume.Volume]uint64{store: store.Header().Generation}, nil); err != nil {
			t.Fatal(err)
		}
		if got, _, err := follower.Get(ctx, actor, id); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("direct=%v read %d bytes: %v", direct, len(got), err)
		}
		if mapped.Load() != direct || copied.Load() == direct {
			t.Fatalf("direct=%v mapped=%v copied=%v", direct, mapped.Load(), copied.Load())
		}
	}
}
