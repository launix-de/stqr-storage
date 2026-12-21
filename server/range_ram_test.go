// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDaemonRAMHandoffCrashRecovery(t *testing.T) {
	for _, phase := range []string{"live", "unsealed-source", "sealed-source", "sealed-target", "source-commit-target", "source-commit-both", "target-commit-target"} {
		t.Run(phase, func(t *testing.T) {
			source, target := startAutomaticDaemonPair(t, false)
			for _, n := range []*daemonTestNode{source, target} {
				if _, err := n.node.AddVolume(newID(), AddVolumeRequest{Name: "ram", Source: 2, Class: "ram", SizeBytes: 4 << 20}); err != nil {
					t.Fatal(err)
				}
			}
			group := volume.ID(client.NewRequestID())
			storage := storagePolicy(DefaultBucketPolicy())
			storage.StorageStrategy = "ram"
			set := func(rev uint64, n *daemonTestNode) {
				centralPGRequest(t, source.node, group, rev, PlacementMask{Nodes: []PlacementNode{{NodeID: n.node.scopes.node.String(), Mode: VolumesAll}}, Storage: &storage})
			}
			set(0, source)
			draft := replicaTestBucket(t, source.node, group, "ram-crash")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			admin := source.node.cfg.Auth.BootstrapAdmin
			c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.BucketID(draft.ID()), "fs")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			oid := client.ObjectID{0x90}
			payload := bytes.Repeat([]byte{0x67}, 1<<20)
			initial, err := c.Put(ctx, oid, payload, client.PutOptions{})
			if err != nil {
				t.Fatal(err)
			}
			before, known := source.node.routingPatch(draft.ID(), volume.ObjectID(oid))
			if !known || before.Entries[0].Locations[0].Node != source.node.control.ledger.node {
				t.Fatal("unexpected initial owner")
			}
			set(1, target)
			p := publishedMove(t, source.node, draft)
			if p.destinationEntry().Runtime != initial.RuntimeID || initial.RuntimeID == source.node.boot {
				t.Fatal("RAM identity changed or bound directly to boot")
			}
			r := source.node.scopes
			if err := r.reserve(p); err != nil {
				t.Fatal(err)
			}
			if _, err := r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
				t.Fatal(err)
			}
			if phase == "live" {
				if err = r.stageTestPage(ctx, p); err != nil {
					t.Fatal(err)
				}
				req := client.AppendOptions{RequestID: client.NewRequestID(), Accepted: true}
				for range 2 {
					if _, err = c.Append(ctx, oid, []byte("!"), req); err != nil {
						t.Fatal(err)
					}
				}
				// Verify the staged copy before move can retry the transfer.
				r.mu.Lock()
				tx := r.txns[p.id()]
				r.mu.Unlock()
				if err = r.flushRAMChanges(ctx, tx); err != nil {
					t.Fatal(err)
				}
				tx.ramChanges.reopen()
				dst, err := target.node.scopes.destination(p)
				if err != nil {
					t.Fatal(err)
				}
				h, err := dst.Open(false)
				if err != nil {
					t.Fatal(err)
				}
				staged, _, err := h.Get(volume.Key{Bucket: draft.ID(), Object: volume.ObjectID(oid)})
				receipt, evidence := h.RequestRecord(volume.ID(req.RequestID))
				h.Close()
				if err != nil || !bytes.Equal(staged, append(payload, '!')) || evidence != nil || receipt.Key.Object != volume.ObjectID(oid) {
					t.Fatal("stale staged data or missing receipt", len(staged), err, evidence)
				}
				if err = r.move(ctx, p); err != nil {
					t.Fatal(err)
				}
				if _, err = c.Append(ctx, oid, []byte("!"), req); err != nil {
					t.Fatal(err)
				}
				got, _, e := c.Get(ctx, oid)
				if e != nil || !bytes.Equal(got, append(payload, '!')) {
					t.Fatal("RAM APPEND replay", len(got), e)
				}
				return
			}
			if phase == "unsealed-source" {
				if err := r.stageTestPage(ctx, p); err != nil {
					t.Fatal(err)
				}
			} else {
				decision, err := r.preparePlacementDiff(ctx, p)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "source-commit-target" || phase == "source-commit-both" || phase == "target-commit-target" {

					if _, err := r.commit(decision); err != nil {
						t.Fatal(err)
					}
				}
				if phase == "target-commit-target" {
					wire, err := decision.marshal()
					if err != nil {
						t.Fatal(err)
					}
					if _, err := r.call(ctx, p.Target, peerRangeCommit, wire); err != nil {
						t.Fatal(err)
					}
				}
			}
			if phase == "unsealed-source" || phase == "sealed-source" || phase == "source-commit-both" {
				source = restartDaemonTestNode(t, source)
				r = source.node.scopes
			}
			if phase == "sealed-target" || phase == "source-commit-target" || phase == "source-commit-both" || phase == "target-commit-target" {
				target = restartDaemonTestNode(t, target)
			}
			deadline := time.Now().Add(10 * time.Second)
			for {
				_, err = source.node.controller.info(ctx, p.Target)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("peer reconnect", err)
				}
				time.Sleep(25 * time.Millisecond)
			}
			// PG activation also needs the reverse participant path after
			// reconnect. Retry availability errors, retaining the exact plan.
			err = retryQuotaCall(func() error { return r.move(ctx, p) })
			if phase == "unsealed-source" {
				if err == nil {
					t.Fatal("unsealed RAM shadow promoted after source loss")
				}
				for _, n := range []*daemonTestNode{source, target} {
					n.node.scopes.mu.Lock()
					txn := n.node.scopes.txns[p.id()]
					closed := txn != nil && txn.aborted && !n.node.scopes.active(txn)
					n.node.scopes.mu.Unlock()
					if !closed {
						t.Fatalf("lost unsealed offer was not closed: resume=%v node=%s", err, n.node.control.ledger.node)
					}
				}
				return
			}
			if err != nil {
				t.Fatal("resume handoff", err)
			}
			if phase == "source-commit-both" || phase == "target-commit-target" {
				entry, known := target.node.routingPatch(draft.ID(), volume.ObjectID(oid))
				if !known || target.node.scopes.ramAvailable(draft.ID(), volume.ObjectID(oid), entry.Entries[0]) {
					t.Fatal("lost committed RAM era falsely available")
				}
				return
			}
			got, info, err := c.Get(ctx, oid)
			if err != nil || !bytes.Equal(got, payload) || info.Length != initial.Length || info.RuntimeID != initial.RuntimeID {
				t.Fatal("RAM recovery changed data/version/runtime", initial, info, err)
			}
		})
	}
}
