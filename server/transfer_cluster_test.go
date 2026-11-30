// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Independently exercise a real split primary map and replicated inventory.
// Each case has two source daemons and a separate two-daemon target cluster.
// Untouched objects are inherited, one is shadowed, and a tombstone masks a
// physical ancestor record. Replicas/ancestor shadows must not duplicate PUTs.
func TestBucketTransferDistributedCOWAndReplicaInventory(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		name := "split-primary"
		if replicated {
			name = "replicated-two-source-owners"
		}
		t.Run(name, func(t *testing.T) {
			first, second := startAutomaticDaemonPair(t, false)
			destFirst, destSecond := startAutomaticDaemonPair(t, false)
			sourceNodes := []*daemonTestNode{first, second}
			targetNodes := []*daemonTestNode{destFirst, destSecond}
			sourceVolumes := map[client.ID]*volume.Volume{}
			targetVolumes := map[client.ID]*volume.Volume{}
			for _, n := range sourceNodes {
				sourceVolumes[n.node.control.ledger.node] = addReplicaDataVolume(t, n.node, "transfer-source", "hdd", 32<<20)
			}
			for _, n := range targetNodes {
				targetVolumes[n.node.control.ledger.node] = addReplicaDataVolume(t, n.node, "transfer-target", "hdd", 32<<20)
			}
			reviewWaitDest(t, first.node, 2)
			reviewWaitDest(t, destFirst.node, 2)
			var parent, child *Bucket
			if replicated {
				group := volume.ID(client.NewRequestID())
				policy := storagePolicy(DefaultBucketPolicy())
				policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
				centralPGRequest(t, first.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
				parent = replicaTestBucket(t, first.node, group, "replicated-transfer-parent")
				child = replicaTestBucket(t, first.node, group, "replicated-transfer-child")
			} else {
				parent, _ = createProtocolBucket(t, first.node, "split-transfer-parent")
				child, _ = createProtocolBucket(t, first.node, "split-transfer-child")
			}
			dst, _ := createProtocolBucket(t, destFirst.node, "distributed-destination")
			ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
			defer cancel()
			low, shadow, empty, high, removed := client.ObjectID{1}, client.ObjectID{2}, client.ObjectID{3}, client.ObjectID{0x81}, client.ObjectID{0x82}
			expected := map[client.ObjectID][]byte{low: bytes.Repeat([]byte{0x39}, 256<<10), shadow: []byte("child-shadow"), empty: nil, high: bytes.Repeat([]byte{0x97}, 384<<10)}
			base := transferTestDial(t, ctx, first, parent)
			for id, data := range expected {
				if id == shadow {
					data = []byte("ancestor-shadowed")
				}
				if _, err := base.Put(ctx, id, data, client.PutOptions{Accepted: true}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := base.Put(ctx, removed, []byte("ancestor-masked-by-child"), client.PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			base.Close()
			// A single-copy range move really splits the inherited source bucket;
			// the other case retains actual duplicate replica records on both nodes.
			if !replicated {
				before, ok := first.node.routingPatch(parent.ID(), volume.ObjectID(high))
				if !ok {
					t.Fatal("missing routing patch")
				}
				_, right, err := client.SplitRange(before.Entries[0])
				if err != nil {
					t.Fatal(err)
				}
				owner := before.Entries[0].Locations[0].Node
				from, to := first, second
				if owner != first.node.control.ledger.node {
					from, to = second, first
				}
				plan, err := planRangeMove(before, right, to.node.control.ledger.node, sourceVolumes[to.node.control.ledger.node].Identity().VolumeID, uint8(volume.HDD), volume.Raw, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				if err := from.node.scopes.move(ctx, plan); err != nil {
					t.Fatal("source split", err)
				}
			}
			if err := referenceAdminClone(t, first.node, parent, child); err != nil {
				t.Fatal(err)
			}
			overlay := transferTestDial(t, ctx, first, child)
			if _, err := overlay.Put(ctx, shadow, expected[shadow], client.PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			if err := overlay.Delete(ctx, removed, client.DeleteOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			overlay.Close()
			if replicated {
				before, ok := first.node.routingPatch(child.ID(), volume.ObjectID(shadow))
				if !ok {
					t.Fatal("missing routing patch")
				}
				entry := before.Entries[0]
				if len(entry.Locations) != 2 {
					t.Fatal("missing replicas", entry)
				}
				next := entry
				next.OwnerEpoch++
				next.Locations = append([]client.Location(nil), entry.Locations...)
				next.Locations[0], next.Locations[1] = next.Locations[1], next.Locations[0]
				next.Locations[0].Role, next.Locations[1].Role = 0, 1
				after := before
				after.Entries = []client.RangeEntry{next}
				var from *daemonTestNode
				for _, n := range sourceNodes {
					if n.node.control.ledger.node == entry.Locations[0].Node {
						from = n
					}
				}
				plan := rangePlan{Attempt: client.NewRequestID(), Before: before, After: after, Moving: entry, Source: entry.Locations[0].Node, Target: entry.Locations[1].Node, Volume: volume.ID(entry.Locations[1].Volume), ReplicaPromote: true}
				if err := from.node.scopes.move(ctx, plan); err != nil {
					t.Fatal("child primary promotion", err)
				}
				for _, n := range sourceNodes {
					h, err := sourceVolumes[n.node.control.ledger.node].Open(false)
					if err != nil {
						t.Fatal(err)
					}
					_, err = h.RecordInfo(volume.Key{Bucket: parent.ID(), Object: volume.ObjectID(low)})
					h.Close()
					if err != nil {
						t.Fatal("fixture lacks real duplicate replica", err)
					}
				}
			}
			// Split the empty destination too: successful worker Syncs must cover both
			// destination owners, rather than just the coordinator's local volume.
			before, ok := destFirst.node.routingPatch(dst.ID(), volume.ObjectID(high))
			if !ok {
				t.Fatal("missing routing patch")
			}
			_, right, err := client.SplitRange(before.Entries[0])
			if err != nil {
				t.Fatal(err)
			}
			from, to := destFirst, destSecond
			if before.Entries[0].Locations[0].Node != destFirst.node.control.ledger.node {
				from, to = destSecond, destFirst
			}
			plan, err := planRangeMove(before, right, to.node.control.ledger.node, targetVolumes[to.node.control.ledger.node].Identity().VolumeID, uint8(volume.HDD), volume.Raw, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := from.node.scopes.move(ctx, plan); err != nil {
				t.Fatal("target split", err)
			}
			targetOwners := map[client.ID]bool{}
			for id := range expected {
				entry, known := destFirst.node.placement.Load().lookup(client.ID(dst.ID()), id)
				if !known || len(entry.Locations) != 1 {
					t.Fatal("invalid split target", entry)
				}
				targetOwners[entry.Locations[0].Node] = true
			}
			if len(targetOwners) != 2 {
				t.Fatal("fixture does not require both target owners", targetOwners)
			}
			owners := map[client.ID]uint64{}
			var byteCount uint64
			for id, data := range expected {
				snap, e := first.node.cowLogicalSnapshot(ctx, child.ID(), volume.ObjectID(id), true)
				if e != nil || snap == nil {
					t.Fatal("source logical snapshot", e)
				}
				owners[snap.node]++
				snap.close()
				byteCount += uint64(len(data))
			}
			if len(owners) != 2 {
				t.Fatal("fixture does not require both source workers", owners)
			}
			a := destFirst.node.cfg.Auth.BootstrapAdmin
			request := transferTestMessage(child.ID(), destFirst.node.cfg.Node.Advertise, a.Username, a.Password, dst.Describe().Name, false)
			_, status, err := first.node.executeTransfer(request, transferTestPrincipal(t, first.node))
			if err != nil || status != 202 {
				t.Fatal(status, err)
			}
			result := transferTestWait(t, first.node, request.ID, 45*time.Second)
			if result.State != "fulfilled" || result.Objects != uint64(len(expected)) || result.Bytes != byteCount {
				t.Fatal("distributed COW/replica transfer", result)
			}
			// transferPeerCopy refuses nonlocal source snapshots. The independently
			// observed owner set plus a fulfilled exact-ID transfer therefore requires
			// actual payload work on both registered source worker SDKs.
			for _, n := range sourceNodes {
				n.node.transfers.mu.Lock()
				_, retained := n.node.transfers.workers[request.ID]
				n.node.transfers.mu.Unlock()
				closed, e := n.node.transferWorkerClosed(request.ID)
				if retained || e != nil || !closed {
					t.Fatal("source worker retained in RAM or missing closed marker", retained, closed, e)
				}
			}
			for _, n := range targetNodes {
				output, dialErr := client.Dial(ctx, n.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(dst.ID()), "transfer-test")
				if dialErr != nil {
					t.Fatal(dialErr)
				}
				for id, want := range expected {
					got, _, e := output.Get(ctx, id)
					if e != nil || !bytes.Equal(got, want) {
						t.Fatal("target content", id, len(got), e)
					}
				}
				if _, _, e := output.Get(ctx, removed); !errors.Is(e, client.ErrNotFound) {
					t.Fatal("ancestor tombstone was lost", e)
				}
				output.Close()
			}
			// Raw reopen of both target owner files drops all live overlays. Require
			// every expected stable ID exactly once; zero-length objects count too.
			found := map[client.ObjectID]int{}
			for _, n := range targetNodes {
				n.node.mu.RLock()
				var filename string
				for _, managed := range n.node.volumes {
					if managed.store == targetVolumes[n.node.control.ledger.node] {
						filename = managed.config.Path
					}
				}
				n.node.mu.RUnlock()
				raw, e := os.ReadFile(filename)
				if e != nil {
					t.Fatal(e)
				}
				copyPath := filepath.Join(t.TempDir(), "transferred.stqr")
				if e = os.WriteFile(copyPath, raw, 0600); e != nil {
					t.Fatal(e)
				}
				reopened, e := volume.New(copyPath, 0, volume.HDD)
				if e != nil {
					t.Fatal(e)
				}
				h, e := reopened.Open(false)
				if e != nil {
					reopened.Close()
					t.Fatal(e)
				}
				rows, e := h.ScanBucketObjects(dst.ID(), nil, 128)
				if e != nil {
					h.Close()
					reopened.Close()
					t.Fatal(e)
				}
				if len(rows) == 0 {
					h.Close()
					reopened.Close()
					t.Fatal("target owner has no persisted payload", n.node.control.ledger.node)
				}
				for _, row := range rows {
					id := client.ObjectID(row.Key.Object)
					want, ok := expected[id]
					if !ok {
						h.Close()
						reopened.Close()
						t.Fatal("unexpected replicated/shadow/reference record", id)
					}
					got, _, e := h.Get(row.Key)
					if e != nil || !bytes.Equal(got, want) {
						h.Close()
						reopened.Close()
						t.Fatal("final owner Sync did not persist payload", id, e)
					}
					found[id]++
				}
				h.Close()
				reopened.Close()
			}
			for id := range expected {
				if found[id] != 1 {
					t.Fatal("lost or duplicate physical destination ID", id, found[id])
				}
			}
		})
	}
}
