// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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
	casOpts := opts()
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
	// APPEND retains its result; CAS compares its original expected bytes.
	if replay, e := b.Append(ctx, actor, id, []byte("!"), appendOpts); e != nil || replay != appended {
		t.Fatal(replay, e)
	}
	if _, e := b.CAS(ctx, actor, id, 0, []byte("base"), []byte("BASE"), casOpts); !errors.Is(e, volume.ErrPrecondition) {
		t.Fatal("CAS retry did not compare changed bytes", e)
	}
	check("BASE!?")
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

func TestOwnerResultPutDigestAndSplitFrames(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "result-digest", "hdd", 8<<20)
	store := s.volumes[op.VolumeID].store
	record := volume.RequestRecord{ID: volume.ID(client.NewRequestID()), Key: volume.Key{Bucket: volume.ID{1}, Object: volume.ObjectID{2}}, Result: volume.Result{Info: volume.Info{Length: 3}}}
	header := replicaHeader{Request: record, Options: volume.Options{RequestID: record.ID}, Opcode: 1, OwnerOperation: 3, Snapshot: &record.Result.Info}
	var wire [19]byte
	binary.LittleEndian.PutUint64(wire[8:16], 3)
	copy(wire[16:], "end")
	digest := sha256.Sum256(wire[:])
	for _, corrupt := range []bool{false, true} {
		spool, e := s.newReplicaPayload(store, header)
		if e != nil {
			t.Fatal(e)
		}
		data := wire
		if corrupt {
			data[18] ^= 1
		}
		for _, value := range data {
			if _, e = spool.Write([]byte{value}); e != nil {
				t.Fatal(e)
			}
		}
		e = spool.sealSnapshot(digest)
		if corrupt && !errors.Is(e, client.ErrProtocol) || !corrupt && e != nil {
			t.Fatal("snapshot digest", corrupt, e)
		}
		spool.Close()
	}
}
