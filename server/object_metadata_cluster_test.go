// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectMetadataAppendAccessAcrossOwners(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "data", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, source.node, "append-inventory")
	addTestVolume(t, target.node, "data", "hdd", 8<<20)
	user := bucketProtocolUser(t, source.node)
	uid, _ := parseID(user.ID)
	e := client.Encoder{}
	e.ID(client.ID(bucket.ID()))
	e.ID(client.ID(uid))
	e.U32(uint32(BucketAppend))
	if _, status, _ := adminBucketMessage(t, source.node, client.BucketGrant, e.B); status != 200 {
		t.Fatal(status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin := source.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.BucketID(bucket.ID()), "objects-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ids := []client.ObjectID{{'a'}, {0x81, 'x'}}
	for _, id := range ids {
		if _, err := c.Put(ctx, id, []byte("secret"), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := source.node.routingPatch(bucket.ID(), volume.ObjectID(ids[1]))
	_, moving, err := client.SplitRange(before.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	var destination volume.ID
	for _, v := range target.node.volumes {
		if !v.config.System {
			destination = v.store.Identity().VolumeID
		}
	}
	plan, err := planRangeMove(before, moving, target.node.control.ledger.node, destination, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	plan = publishDaemonMove(t, ctx, source.node, plan)
	if err = source.node.scopes.move(ctx, plan); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Server{source.node, target.node} {
		writer, err := client.Dial(ctx, node.cfg.Node.Advertise, user.Name, "bucket-test-password", client.BucketID(bucket.ID()), "objects-test")
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer writer.Close()
			seen := map[client.ObjectID]bool{}
			var after *client.ObjectID
			for pages := 0; ; pages++ {
				if pages > 5 {
					t.Fatal("cursor failed to advance")
				}
				rows, next, err := writer.ScanObjects(ctx, after, 1)
				if err != nil {
					t.Fatal("append metadata delegated to owner", err)
				}
				for _, row := range rows {
					if seen[row.ID] || row.Length != 6 {
						t.Fatalf("invalid metadata %+v", row)
					}
					seen[row.ID] = true
				}
				if next == nil {
					break
				}
				after = next
			}
			if len(seen) != 2 || !seen[ids[0]] || !seen[ids[1]] {
				t.Fatal(seen)
			}
			for _, id := range ids {
				if info, err := writer.Stat(ctx, id); err != nil || info.Length != 6 {
					t.Fatalf("stat %+v %v", info, err)
				}
				if _, _, err := writer.Get(ctx, id); !errors.Is(err, client.ErrUnauthorized) {
					t.Fatal("payload exposed", err)
				}
			}
		}()
	}
}
