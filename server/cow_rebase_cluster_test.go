// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Use production daemon admission, replicated storage, finite quota grants and
// the ALL catalog path: logical equality alone would also pass a full flatten.
func TestDaemonCOWMiddleDeletionRetainsSharingWithFiniteQuotas(t *testing.T) {
	testDaemonCOWMiddleDeletion(t, false)
}
func TestDaemonCOWRebaseFencesReplicasBeforeBackingCleanup(t *testing.T) {
	testDaemonCOWMiddleDeletion(t, true)
}
func testDaemonCOWMiddleDeletion(t *testing.T, manualBoundary bool) {
	first, second := startAutomaticDaemonPair(t)
	nodes := []*daemonTestNode{first, second}
	for _, n := range nodes {
		addTestVolume(t, n.node, "cow-rebase-data", "hdd", 32<<20)
	}
	reviewWaitDest(t, first.node, 2)
	for _, n := range nodes {
		if n.node.protocolVersion().semantics(peerCowMaterialize).Max < 4 {
			t.Fatal("fixture lacks deleting-restore fence semantics")
		}
	}
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, first.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	buckets := []*Bucket{centralBucket(t, first.node, group, "finite-rebase-parent", 1<<20), centralBucket(t, first.node, group, "finite-rebase-middle", 1<<20), centralBucket(t, first.node, group, "finite-rebase-child", 1<<20)}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin := first.node.cfg.Auth.BootstrapAdmin
	dial := func(n *daemonTestNode, b *Bucket) *client.Client {
		t.Helper()
		c, err := client.Dial(ctx, n.node.cfg.Node.Advertise, admin.Username, admin.Password, client.BucketID(b.ID()), "fs")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	p, m, c := dial(first, buckets[0]), dial(first, buckets[1]), dial(first, buckets[2])
	untouched, parentChanged, middleDelta, childChanged, removed := client.ObjectID{1}, client.ObjectID{2}, client.ObjectID{3}, client.ObjectID{4}, client.ObjectID{5}
	put := func(c *client.Client, id client.ObjectID, v string) {
		t.Helper()
		if _, err := c.Put(ctx, id, []byte(v), client.PutOptions{Accepted: true}); err != nil {
			t.Fatal(id, err)
		}
	}
	for id, v := range map[client.ObjectID]string{untouched: "shared-original", parentChanged: "parent-original", middleDelta: "base-before-middle", childChanged: "base-before-child", removed: "parent-keeps-this"} {
		put(p, id, v)
	}
	clone := func(from, to int) {
		t.Helper()
		if err := referenceAdminClone(t, first.node, buckets[from], buckets[to]); err != nil {
			t.Fatal("cluster clone", from, to, err)
		}
	}
	clone(0, 1)
	put(m, middleDelta, "middle-snapshot")
	if err := m.Delete(ctx, removed, client.DeleteOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	clone(1, 2)
	put(p, parentChanged, "parent-new")
	put(c, childChanged, "child-new")
	// Pre-existing accepted child boundaries must themselves survive a crash;
	// their presence must not be mistaken for confirmation on every replica.
	// Populate all middle deltas so this test does not rely on a new unrelated
	// COW restoration to incidentally checkpoint the shared follower volume.
	put(c, parentChanged, "parent-original")
	if err := c.Delete(ctx, removed, client.DeleteOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	put(c, middleDelta, "child-overwrites-middle-delta")
	if data, _, err := m.Get(ctx, middleDelta); err != nil || string(data) != "middle-snapshot" {
		t.Fatal("child changed middle namespace", string(data), err)
	}
	// A public request entering the other daemon must still resolve the same
	// physical sharing graph and use the real object owner/replica path.
	clients := [][]*client.Client{{p, c}, {dial(second, buckets[0]), dial(second, buckets[2])}}
	checkValues := func() {
		t.Helper()
		for peer, row := range clients {
			for role, cl := range row {
				want := map[client.ObjectID]string{untouched: "shared-original", parentChanged: "parent-new", middleDelta: "base-before-middle", childChanged: "base-before-child", removed: "parent-keeps-this"}
				if role == 1 {
					want[parentChanged] = "parent-original"
					want[middleDelta] = "child-overwrites-middle-delta"
					want[childChanged] = "child-new"
					delete(want, removed)
				}
				for id, v := range want {
					b, _, err := cl.Get(ctx, id)
					if err != nil || string(b) != v {
						t.Fatalf("peer%d role%d object%x got%q want%q: %v", peer, role, id, b, v, err)
					}
				}
				if role == 1 {
					if _, _, err := cl.Get(ctx, removed); !errors.Is(err, client.ErrNotFound) {
						t.Fatal("child lost middle tombstone", peer, err)
					}
				}
			}
		}
	}
	checkValues()
	absentPhysical := func() {
		t.Helper()
		for peer, n := range nodes {
			n.node.mu.RLock()
			var stores []*volume.Volume
			for _, managed := range n.node.volumes {
				stores = append(stores, managed.store)
			}
			n.node.mu.RUnlock()
			for _, v := range stores {
				h, err := v.Open(false)
				if err != nil {
					t.Fatal(err)
				}
				_, err = h.RecordInfo(volume.Key{Bucket: buckets[2].ID(), Object: volume.ObjectID(untouched)})
				h.Close()
				if !errors.Is(err, volume.ErrNotFound) {
					t.Fatalf("peer%d unchanged payload physically materialized in child: %v", peer, err)
				}
			}
		}
	}
	absentPhysical()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	checkReplicaDisk := func() {
		t.Helper()
		// Read real backing bytes without calling Sync or closing either daemon.
		// Reopening copies drops all accepted in-RAM state and independently tests
		// the durability barrier of the completed administrative deletion itself.
		entry, ok := first.node.placement.Load().lookup(client.ID(buckets[2].ID()), middleDelta)
		if !ok || len(entry.Locations) != 2 {
			t.Fatalf("required child replicas: %+v", entry)
		}
		for replica, location := range entry.Locations {
			var owner *Server
			for _, n := range nodes {
				if n.node.control.ledger.node == location.Node {
					owner = n.node
				}
			}
			if owner == nil {
				t.Fatal("required replica owner missing", location.Node)
			}
			owner.mu.RLock()
			managed := owner.volumes[location.Volume.String()]
			var filename string
			if managed != nil {
				filename = managed.config.Path
			}
			owner.mu.RUnlock()
			if filename == "" {
				t.Fatal("required replica volume missing", location.Volume)
			}
			raw, err := os.ReadFile(filename)
			if err != nil {
				t.Fatal(err)
			}
			copyPath := filepath.Join(t.TempDir(), "child-replica.stqr")
			if err = os.WriteFile(copyPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			reopened, err := volume.New(copyPath, 0, volume.HDD)
			if err != nil {
				t.Fatal("reopen required child replica", replica, err)
			}
			h, err := reopened.Open(false)
			if err != nil {
				reopened.Close()
				t.Fatal(err)
			}
			data, _, readErr := h.Get(volume.Key{Bucket: buckets[2].ID(), Object: volume.ObjectID(middleDelta)})
			_, tombstoneErr := h.RecordInfo(volume.Key{Bucket: buckets[2].ID(), Object: volume.ObjectID(removed)})
			_, _, removedErr := h.Get(volume.Key{Bucket: buckets[2].ID(), Object: volume.ObjectID(removed)})
			h.Close()
			reopened.Close()
			if readErr != nil || string(data) != "child-overwrites-middle-delta" {
				t.Fatalf("required child replica%d lost accepted boundary after completed middle delete: %q %v", replica, data, readErr)
			}
			if tombstoneErr != nil || !errors.Is(removedErr, volume.ErrNotFound) {
				t.Fatal("required child tombstone was not persisted", replica, tombstoneErr, removedErr)
			}
		}
	}
	enc := client.Encoder{}
	enc.ID(client.ID(buckets[1].ID()))
	var request client.Message
	if manualBoundary {
		first.node.controller.mu.Lock()
		second.node.controller.mu.Lock()
		held := true
		defer func() {
			if held {
				second.node.controller.mu.Unlock()
				first.node.controller.mu.Unlock()
			}
		}()
		request = client.Message{Kind: client.Request, Opcode: client.BucketDelete, ID: client.NewRequestID(), Body: enc.B}
		if err := first.node.requireDirectedCOWCompatibility(ctx); err != nil {
			t.Fatal(err)
		}
		_, status, err := first.node.controller.change(ctx, nil, func() (*adminDraft, error) {
			return first.node.prepareAdminDraft(request, userPrincipal(t, first.node))
		})
		if err != nil || status != 202 {
			t.Fatal("manual ALL delete intent", status, err)
		}
		for {
			d := buckets[1].Describe()
			for _, s := range []*Server{first.node, second.node} {
				c, release := s.scopes.pinPGCatalog()
				if c == nil {
					release()
					t.Fatal("missing rebuild catalog")
				}
				err := s.scopes.preserveChildren(ctx, c, s.currentSystem.Load(), d)
				done := c.cloneProgress(buckets[1].ID()).done
				release()
				if err != nil {
					t.Fatal(err)
				}
				if !done {
					continue
				}
			}
			if err := first.node.scopes.advanceDeletion(ctx, first.node.currentSystem.Load(), d); err == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
		}
		// Controller workers cannot run native M deletion yet: the assertion here
		// isolates the COW topology/lifetime barrier from incidental cleanup Syncs.
		checkReplicaDisk()
		second.node.controller.mu.Unlock()
		first.node.controller.mu.Unlock()
		held = false
	} else {
		publicRequest, status, reply := adminBucketMessage(t, first.node, client.BucketDelete, enc.B)
		request = publicRequest
		if status != 202 {
			t.Fatal("middle delete admission", status, reply)
		}
	}

	deadline := time.Now().Add(40 * time.Second)
	for {
		op, err := first.node.operation(request.ID.String())
		if err != nil {
			t.Fatal(err)
		}
		if op.State == "fulfilled" {
			break
		}
		if op.State == "failed" || time.Now().After(deadline) {
			t.Fatalf("middle deletion did not fulfill: %+v", op)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	checkReplicaDisk()
	checkValues()
	absentPhysical()
	for peer, n := range nodes {
		if _, err := n.node.Bucket(buckets[1].ID()); !errors.Is(err, ErrBucketNotFound) {
			t.Fatal("middle remains available", peer, err)
		}
		pb, err := n.node.Bucket(buckets[0].ID())
		if err != nil {
			t.Fatal(err)
		}
		cb, err := n.node.Bucket(buckets[2].ID())
		if err != nil {
			t.Fatal(err)
		}
		pd, cd := pb.Describe(), cb.Describe()
		for _, d := range []BucketDescription{pd, cd} {
			if d.Policy.Limits.Unlimited || d.Policy.Limits.Absolute != 1<<20 {
				t.Fatal("finite quota changed", peer, d.Policy.Limits)
			}
			for _, edge := range d.ClonePeers {
				if edge.Bucket == buckets[1].ID().String() {
					t.Fatal("survivor retains deleted dependency", peer)
				}
			}
		}
		var link string
		parents, children := 0, 0
		for _, edge := range cd.ClonePeers {
			if edge.Direction == "parent" && edge.Bucket == pd.ID {
				parents++
				link = edge.Link
			}
		}
		for _, edge := range pd.ClonePeers {
			if edge.Direction == "child" && edge.Bucket == cd.ID && edge.Link == link {
				children++
			}
		}
		if parents != 1 || children != 1 || link == "" {
			t.Fatal("missing reciprocal shared parent edge", peer, pd.ClonePeers, cd.ClonePeers)
		}
	}
}
