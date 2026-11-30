// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestReviewUnlimitedUserPhysicalBucketAfterRestart(t *testing.T) {
	n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "physical-prefix.yaml"), nil, false)
	addReplicaDataVolume(t, n.node, "physical-prefix-data", "hdd", 16<<20)
	owner := prefixTestUser(t, n.node, "physical-prefix", -1)
	id := client.NewRequestID()
	e := client.Encoder{}
	e.U16(1)
	e.ID(id)
	e.Text("physical-prefix-data")
	e.ID(client.ID(defaultPlacementGroup))
	e.U8(1)
	e.U64(0)
	e.Bool(false)
	e.U64(1 << 20)
	e.U32(0)
	message := client.Message{Kind: client.Request, Opcode: client.BucketCreateInGroup, ID: client.NewRequestID(), Body: e.B}
	if _, status := n.node.dispatchAs(message, nil, owner); status != 201 {
		t.Fatal("permitted physical prefix creation", status)
	}
	bucket, err := n.node.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err = bucket.Put(ctx, owner, volume.ObjectID{1}, []byte("before restart"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	n.close()
	n = restartDaemonTestNode(t, n)
	bucket, err = n.node.Bucket(volume.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	before := usageTestIO(n.node)
	if _, err = bucket.Put(ctx, owner, volume.ObjectID{2}, []byte("after restart"), parallelOpts()); err != nil {
		t.Fatal("unlimited owner physical quota write unavailable", err)
	}
	if _, err = bucket.Put(ctx, owner, volume.ObjectID{3}, bytes.Repeat([]byte("x"), 2<<20), parallelOpts()); !errors.Is(err, volume.ErrFull) {
		t.Fatal("unlimited creator bypassed finite physical bucket quota", err)
	}
	if got, _, err := bucket.Get(ctx, owner, volume.ObjectID{1}); err != nil || string(got) != "before restart" {
		t.Fatal("prior bytes changed", string(got), err)
	}
	if after := usageTestIO(n.node); after.SyncOps != before.SyncOps {
		t.Fatal("ordinary physical-quota write synced", before.SyncOps, after.SyncOps)
	}
}
