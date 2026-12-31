// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestOwnerResultRangeTraffic(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "delta", "hdd", 64<<20)
	addTestVolume(t, target.node, "delta", "hdd", 64<<20)
	awaitReplicaDestinations(t, source.node, 2)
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	follower, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	var calls, total atomic.Int64
	call := primary.replicas.call
	primary.replicas.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		switch op {
		case peerReplicaPrepare, peerReplicaChunk, peerReplicaReady, peerReplicaCommit:
			calls.Add(1)
			total.Add(int64(len(body)))
		}
		return call(ctx, node, op, body)
	}
	traffic := func(name string, maxCalls, maxBytes int64) {
		t.Helper()
		n, size := calls.Swap(0), total.Swap(0)
		t.Logf("%s: %d calls, %d bytes", name, n, size)
		if n > maxCalls || size > maxBytes || n == 0 && maxCalls > 0 {
			t.Errorf("unexpected traffic for %s", name)
		}
	}
	id := volume.ObjectID{17}
	opts := func() volume.Options { return volume.Options{RequestID: volume.ID(client.NewRequestID())} }
	want := bytes.Repeat([]byte("a"), 1<<20)
	if _, err := b.Put(ctx, actor, id, want, opts()); err != nil {
		t.Fatal(err)
	}
	traffic("put", 2, 1100000)
	change := []byte("12345678")
	if _, err := b.CAS(ctx, actor, id, 500000, change, change, opts()); err == nil {
		t.Fatal("failed predicate accepted")
	}
	traffic("failed CAS", 0, 0)
	if _, err := b.CAS(ctx, actor, id, 500000, want[500000:500008], change, opts()); err != nil {
		t.Fatal(err)
	}
	traffic("CAS", 2, 8192)
	copy(want[500000:], change)
	for _, suffix := range [][]byte{change, bytes.Repeat([]byte("z"), 1<<20+1)} {
		o := opts()
		result, err := b.Append(ctx, actor, id, suffix, o)
		if err != nil || result.Offset != uint64(len(want)) {
			t.Fatal(result, err)
		}
		if len(suffix) == 8 {
			traffic("append", 2, 8192)
		} else {
			traffic("streamed append", 5, 1100000)
		}
		again, err := b.Append(ctx, actor, id, suffix, o)
		if err != nil || again != result {
			t.Fatal(again, err)
		}
		want = append(want, suffix...)
		for _, bucket := range []*Bucket{b, follower} {
			got, _, err := bucket.Get(ctx, actor, id)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("got %d bytes, want %d: %v", len(got), len(want), err)
			}
		}
	}
}
