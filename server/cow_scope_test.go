// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCOWListingAndPromotionWithoutOutsider(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s := a.node
	addReplicaDataVolume(t, s, "source", "hdd", 16<<20)
	group := auditSplitPG(t, s, "local", []*daemonTestNode{a})
	parent := replicaTestBucket(t, s, group, "parent")
	child := replicaTestBucket(t, s, group, "child")
	actor := userPrincipal(t, s)
	ctx := context.Background()
	for i := 0; i < 260; i++ {
		if _, err := parent.Put(ctx, actor, volume.ObjectID{byte(i / 256), byte(i)}, []byte("original"), parallelOpts()); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := referenceAdminClone(t, s, parent, child); err != nil {
		t.Fatal(err)
	}
	if err := child.Delete(ctx, actor, volume.ObjectID{0, 6}, parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if _, err := child.Put(ctx, actor, volume.ObjectID{0x80}, []byte("own"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	b.close()
	var after *volume.ObjectID
	i := 0
	for {
		page, cursor, more, err := s.cowLogicalPage(ctx, child.ID(), after, 7, false)
		if err != nil {
			t.Fatal(i, err)
		}
		for _, row := range page {
			if i == 6 {
				i++
			}
			want := volume.ObjectID{byte(i / 256), byte(i)}
			if i == 260 {
				want = volume.ObjectID{0x80}
			}
			if row.Key.Object != want {
				t.Fatal("listing", i, row.Key.Object, want)
			}
			i++
		}
		if !more {
			break
		}
		after = &cursor
	}
	if i != 261 {
		t.Fatal("lost rows", i)
	}
	p := rangePlan{ReplicaPromote: true, Moving: client.RangeEntry{PrefixBits: 1}}
	// Deliberately omit a server and any transport from the caller. Even a
	// prefix larger than two old inventory pages needs only the captured cut.
	if n, err := new(rangeManager).inheritedPrefixUsage(ctx, p, child); err != nil || n != 259*8 {
		t.Fatal("inherited debit", n, err)
	}
}

func TestCOWListingCannotInferAbsenceFromOwnerLoss(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, a.node, "first", "hdd", 16<<20)
	group := auditSplitPG(t, a.node, "owner", []*daemonTestNode{a})
	parent := replicaTestBucket(t, a.node, group, "parent")
	child := replicaTestBucket(t, a.node, group, "child")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := parent.Put(ctx, userPrincipal(t, a.node), volume.ObjectID{1}, []byte("visible"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if err := referenceAdminClone(t, a.node, parent, child); err != nil {
		t.Fatal(err)
	}
	if rows, _, _, err := b.node.cowLogicalPage(ctx, child.ID(), nil, 7, false); err != nil || len(rows) != 1 {
		t.Fatal("remote listing", rows, err)
	}
	a.close()
	if rows, _, _, err := b.node.cowLogicalPage(ctx, child.ID(), nil, 7, false); err == nil {
		t.Fatal("owner loss returned a valid page", rows)
	}
}
