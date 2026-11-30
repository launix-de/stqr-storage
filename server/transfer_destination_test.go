// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Empty pages with continuation are normal COW inventory: the first candidate
// can be hidden by a child tombstone while a later ancestor remains visible.
func TestBucketTransferDestinationEmptyPagination(t *testing.T) {
	for _, liveHigh := range []bool{true, false} {
		name := "all-tombstones"
		if liveHigh {
			name = "masked-low-live-high"
		}
		t.Run(name, func(t *testing.T) {
			source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
			target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), nil, false)
			addTestVolume(t, source.node, "data", "hdd", 8<<20)
			addTestVolume(t, target.node, "data", "hdd", 8<<20)
			src, _ := createProtocolBucket(t, source.node, "source")
			parent, _ := createProtocolBucket(t, target.node, "destination-parent")
			dst, _ := createProtocolBucket(t, target.node, "destination-child")
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			masked := make([]client.ObjectID, 129)
			for i := range masked {
				masked[i][1] = byte(i + 1)
			}
			high, disjoint := client.ObjectID{0xff}, client.ObjectID{0x40}
			c := transferTestDial(t, ctx, source, src)
			if _, err := c.Put(ctx, disjoint, []byte("source-new"), client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			c.Close()
			c = transferTestDial(t, ctx, target, parent)
			for _, id := range append(append([]client.ObjectID(nil), masked...), high) {
				if _, err := c.Put(ctx, id, []byte("original-target"), client.PutOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			c.Close()
			e := client.Encoder{}
			e.ID(client.ID(parent.ID()))
			e.ID(client.ID(dst.ID()))
			if _, err := target.node.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, target.node)); err != nil {
				t.Fatal(err)
			}
			c = transferTestDial(t, ctx, target, dst)
			for _, id := range masked {
				if err := c.Delete(ctx, id, client.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if !liveHigh {
				if err := c.Delete(ctx, high, client.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			rows, next, err := c.ScanObjects(ctx, nil, 128)
			if err != nil || len(rows) != 0 || next == nil {
				t.Fatalf("fixture must expose empty first page and continuation: %v %v %v", rows, next, err)
			}
			c.Close()
			a := target.node.cfg.Auth.BootstrapAdmin
			m := transferTestMessage(src.ID(), target.node.cfg.Node.Advertise, a.Username, a.Password, dst.Describe().Name, false)
			if _, _, err := source.node.executeTransfer(m, transferTestPrincipal(t, source.node)); err != nil {
				t.Fatal(err)
			}
			result := transferTestWait(t, source.node, m.ID, 40*time.Second)
			want := "fulfilled"
			if liveHigh {
				want = "failed"
			}
			if result.State != want {
				t.Fatalf("destination emptiness decision: %+v", result)
			}
			c = transferTestDial(t, ctx, target, dst)
			defer c.Close()
			for _, id := range masked {
				if _, _, err := c.Get(ctx, id); !errors.Is(err, client.ErrNotFound) {
					t.Fatal("masked object resurrected", id, err)
				}
			}
			data, _, err := c.Get(ctx, high)
			if liveHigh {
				if err != nil || string(data) != "original-target" {
					t.Fatal("existing target modified", string(data), err)
				}
			} else if !errors.Is(err, client.ErrNotFound) {
				t.Fatal("high tombstone resurrected", err)
			}
			data, _, err = c.Get(ctx, disjoint)
			if liveHigh {
				if !errors.Is(err, client.ErrNotFound) {
					t.Fatal("rejected transfer published source", string(data), err)
				}
			} else if err != nil || string(data) != "source-new" {
				t.Fatal("empty destination did not receive source", string(data), err)
			}
			// The inherited backing namespace is preserved in both outcomes.
			backing := transferTestDial(t, ctx, target, parent)
			defer backing.Close()
			for _, id := range append(append([]client.ObjectID(nil), masked...), high) {
				data, _, err := backing.Get(ctx, id)
				if err != nil || string(data) != "original-target" {
					t.Fatal("COW parent changed", id, string(data), err)
				}
			}
		})
	}
}
