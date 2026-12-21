// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"

	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestOwnerResultPutRepairsReplicaAndPreservesRetry(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "owner-result", "hdd", 16<<20)
	addTestVolume(t, target.node, "owner-result", "hdd", 16<<20)
	deadline := time.Now().Add(10 * time.Second)
	for {
		dest, _ := source.node.scopes.destinations(BucketDescription{Policy: DefaultBucketPolicy()})
		if len(dest) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replica inventory unavailable")
		}
		time.Sleep(20 * time.Millisecond)
	}
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := replicaTestBucket(t, source.node, group, "owner-result")
	actor := userPrincipal(t, source.node)
	_, primary, b := replicaPlacementNodes(t, source.node, target.node, b)
	if primary != source.node {
		source, target = target, source
	}
	casOpts := volume.Options{RequestID: volume.ID(client.NewRequestID())}
	var drop atomic.Bool
	drop.Store(true)
	dropped := make(chan struct{}, 1)
	call := primary.replicas.call
	primary.replicas.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		reply, err := call(ctx, node, op, body)
		if err == nil && op == peerReplicaForget && drop.Load() {
			d := client.Decoder{B: body}
			var header replicaHeader
			if json.Unmarshal(d.Blob(), &header) != nil || header.Request.ID != casOpts.RequestID {
				return reply, err
			}
			select {
			case dropped <- struct{}{}:
			default:
			}
			return nil, context.DeadlineExceeded
		}
		return reply, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	id := volume.ObjectID{17}
	opts := func() volume.Options { return volume.Options{RequestID: volume.ID(client.NewRequestID())} }
	if _, err := b.Put(ctx, actor, id, []byte("base"), opts()); err != nil {
		t.Fatal(err)
	}
	follower, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	check := func(want string) {
		t.Helper()
		for _, bucket := range []*Bucket{b, follower} {
			got, _, e := bucket.Get(ctx, actor, id)
			if e != nil || string(got) != want {
				t.Fatalf("bucket %s got %q want %q: %v", bucket.ID(), got, want, e)
			}
		}
	}
	corruptCopy := func(data string) {
		t.Helper()
		store, _, found, e := follower.selectVolume(follower.Describe(), volume.Key{Bucket: b.ID(), Object: id}, volume.ID{}, false)
		if e != nil || !found {
			t.Fatal(found, e)
		}
		ticket, e := target.node.reservePhysicalQuotaTicket(store.Identity().VolumeID)
		if e != nil {
			t.Fatal(e)
		}
		h, e := store.Open(true)
		if e != nil {
			t.Fatal(e)
		}
		_, e = h.Put(volume.Key{Bucket: b.ID(), Object: id}, []byte(data), volume.Options{AdmissionTag: ticket.tag})
		h.Close()
		target.node.finishPhysicalQuotaTicket(ticket, e)
		if e != nil {
			t.Fatal(e)
		}
	}
	// An equal-length bad prefix would evade the old APPEND result-length check.
	corruptCopy("xxxx")
	appendOpts := opts()
	appended, err := b.Append(ctx, actor, id, []byte("!"), appendOpts)
	if err != nil || appended.Offset != 4 || appended.Info.Length != 5 {
		t.Fatal(appended, err)
	}
	check("base!")
	// The follower's bytes deliberately fail the predicate; only the owner may
	// evaluate CAS. Its complete result must replace that divergent copy.
	corruptCopy("zzzzz")

	changed, err := b.CAS(ctx, actor, id, 0, []byte("base"), []byte("BASE"), casOpts)
	if err != nil || changed.Length != 5 {
		t.Fatal(changed, err)
	}
	check("BASE!")
	if _, err = b.CAS(ctx, actor, id, 0, []byte("wrong"), []byte("XXXXX"), opts()); !errors.Is(err, volume.ErrPrecondition) {
		t.Fatal("failed CAS accepted", err)
	}
	check("BASE!")
	if _, err = b.Append(ctx, actor, id, []byte("?"), opts()); err != nil {
		t.Fatal(err)
	}
	check("BASE!?")
	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("no FORGET")
	}
	// A lost CAS reply must replay the original comparison while cleanup is outstanding.
	if replay, e := b.Append(ctx, actor, id, []byte("!"), appendOpts); e != nil || replay != appended {
		t.Fatal(replay, e)
	}
	if replay, e := b.CAS(ctx, actor, id, 0, []byte("base"), []byte("BASE"), casOpts); e != nil || replay != changed {
		t.Fatal("lost CAS reply", replay, e)
	}
	check("BASE!?")
	drop.Store(false)
	deadline = time.Now().Add(5 * time.Second)
	for {
		primary.replicas.mu.Lock()
		pending := false
		for job := range primary.replicas.resolving {
			pending = pending || job.id == casOpts.RequestID
		}
		primary.replicas.mu.Unlock()
		if !pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cleanup did not resume")
		}
		time.Sleep(10 * time.Millisecond)
	}
	target = restartDaemonTestNode(t, target)
	follower, err = target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	check("BASE!?")
	if replay, e := b.Append(ctx, actor, id, []byte("!"), appendOpts); e != nil || replay != appended {
		t.Fatal(replay, e)
	}
	check("BASE!?")
	// A complete result is sparse: large holes must not be sent or allocated.
	sparse := volume.ObjectID{18}
	length := uint64(2 << 40)
	// Local restart readiness does not guarantee that the owner has
	// reconnected to its required replica. Resume the same pending request.
	truncOpts := opts()
	retryReplicaMutation(t, ctx, func() (volume.Result, error) {
		info, err := b.Trunc(ctx, actor, sparse, length, truncOpts)
		return volume.Result{Info: info}, err
	})
	if _, err = b.PutRange(ctx, actor, sparse, length-4, []byte("tail"), opts()); err != nil {
		t.Fatal(err)
	}
	if result, e := b.Append(ctx, actor, sparse, []byte("!"), opts()); e != nil || result.Offset != length {
		t.Fatal(result, e)
	}
	for _, bucket := range []*Bucket{b, follower} {
		data, info, e := bucket.GetRange(ctx, actor, sparse, length-6, 7)
		if e != nil || info.Length != length+1 || !bytes.Equal(data, []byte{0, 0, 't', 'a', 'i', 'l', '!'}) {
			t.Fatal(data, info, e)
		}
	}
}

func TestOwnerResultPutCompatibilityGate(t *testing.T) {
	s := testServer(t)
	current := s.protocolVersion()
	old := current
	old.ProtocolVersion = 6
	old.Operations = currentOperationSemantics()
	for _, op := range []uint16{peerReplicaPrepare, peerReplicaReady, peerReplicaChunk, peerReplicaCommit, peerReplicaCommitted, peerReplicaAbort, peerReplicaForget} {
		old.Operations[fmt.Sprintf("%04x", op)] = operationSemantics{Emit: 2, Min: 2, Max: 2}
		if err := checkPeerOperation(current, old, op); statusOf(err) != 426 {
			t.Fatal(op, err)
		}
	}
}

func TestOwnerResultPutSplitFrames(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "result-stream", "hdd", 8<<20)
	store := s.volumes[op.VolumeID].store
	record := volume.RequestRecord{ID: volume.ID(client.NewRequestID()), Key: volume.Key{Bucket: volume.ID{1}, Object: volume.ObjectID{2}}, Result: volume.Result{Info: volume.Info{Length: 3}}}
	header := replicaHeader{Request: record, Options: volume.Options{RequestID: record.ID}, Opcode: 1, OwnerOperation: 3, Snapshot: &record.Result.Info}
	var wire [19]byte
	binary.LittleEndian.PutUint64(wire[8:16], 3)
	copy(wire[16:], "end")
	spool, err := s.newReplicaPayload(store, header)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	for _, value := range wire {
		if _, err = spool.Write([]byte{value}); err != nil {
			t.Fatal(err)
		}
	}
	if err = spool.snapshot.Seal(); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerPhasesJoinBeforePublication(t *testing.T) {
	r := newReplicaManager(testServer(t))
	e := client.RangeEntry{Locations: []client.Location{{Node: client.ID{1}}, {Node: client.ID{2}, Role: 1}, {Node: client.ID{3}, Role: 1}}}
	payload := bytes.Repeat([]byte{7}, 600<<10)
	h := replicaHeader{Opcode: 1, Length: uint64(len(payload))}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var started [4]atomic.Int32
	both := [4]chan struct{}{}
	for i := range both {
		both[i] = make(chan struct{})
	}
	var copies [4][]byte
	r.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		phase := 0
		switch op {
		case peerReplicaPrepare:
		case peerReplicaChunk:
			d := client.Decoder{B: body}
			d.Blob()
			if d.U64() != uint64(len(copies[node[0]])) {
				return nil, client.ErrProtocol
			}
			copies[node[0]] = append(copies[node[0]], d.Blob()...)
			return nil, d.Done()
		case peerReplicaReady:
			phase = 1
		case peerReplicaCommit:
			phase = 2
		default:
			return nil, client.ErrProtocol
		}
		if started[phase].Add(1) == 2 {
			close(both[phase])
		}
		select {
		case <-both[phase]:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if phase == 2 && node[0] == 3 {
			return nil, volume.ErrPrecondition
		}
		return []byte{0}, nil
	}
	if err := r.preparePeers(ctx, e, h, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(copies[2], payload) || !bytes.Equal(copies[3], payload) {
		t.Fatal("followers did not receive identical chunks")
	}
	if err := r.commitPeers(ctx, e, h); !errors.Is(err, volume.ErrPrecondition) {
		t.Fatal("missing follower failure", err)
	}
}
