// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"path/filepath"
	"testing"
	"time"
)

func TestDaemonBucketCopyReceiptSurvivesRestart(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "single.yaml"), nil, false)
	addTestVolume(t, node.node, "copy-data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, node.node, "source")
	dst, _ := createProtocolBucket(t, node.node, "destination")
	a := node.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	put := func(bucket volume.ID, data string) {
		t.Helper()
		c, e := client.Dial(ctx, node.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(bucket), "fs")
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if _, e = c.Put(ctx, client.ObjectID{1}, []byte(data), client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
			t.Fatal(e)
		}
	}
	put(src.ID(), "before")
	enc := client.Encoder{}
	enc.ID(client.ID(src.ID()))
	enc.ID(client.ID(dst.ID()))
	clone := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: enc.B}
	if _, e := node.node.executeBucketCopy(ctx, clone, userPrincipal(t, node.node)); e != nil {
		t.Fatal("clone", e)
	}
	enc = client.Encoder{}
	enc.ID(client.ID(dst.ID()))
	clear := client.Message{Kind: client.Request, Opcode: client.BucketClear, ID: client.NewRequestID(), Body: enc.B}
	if _, e := node.node.executeBucketCopy(ctx, clear, userPrincipal(t, node.node)); e != nil {
		t.Fatal("clear", e)
	}
	put(dst.ID(), "after")
	node = restartDaemonTestNode(t, node)
	if _, e := node.node.executeBucketCopy(ctx, clear, userPrincipal(t, node.node)); e != nil {
		t.Fatal("replay", e)
	}
	c, e := client.Dial(ctx, node.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(dst.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if data, _, e := c.Get(ctx, client.ObjectID{1}); e != nil || string(data) != "after" {
		t.Fatal("clear replay after restart removed new bytes", e)
	}
}
