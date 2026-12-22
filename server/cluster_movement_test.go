// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep the production solver, range journal and transport. Only the worker
// scheduling is manual so the crash boundary is independent of CPU speed.
func TestInterruptedMovement(t *testing.T) {
	for _, step := range []string{"replica-chunk", "replica-staged", "source-reserved", "target-reserved", "source-staged", "target-staged", "source-released", "target-released", "source-decided", "target-decided", "source-cleanup", "target-cleanup"} {
		t.Run(step, func(t *testing.T) {
			a, b := startAutomaticDaemonPair(t, false)
			addReplicaDataVolume(t, a.node, "first", "hdd", 32<<20)
			addReplicaDataVolume(t, b.node, "second", "hdd", 32<<20)
			awaitReplicaDestinations(t, a.node, 2)
			awaitReplicaDestinations(t, b.node, 2)
			group := volume.ID(client.NewRequestID())
			storage := storagePolicy(DefaultBucketPolicy())
			centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
			bucket := replicaTestBucket(t, a.node, group, "movement")
			actor := userPrincipal(t, a.node)
			_, primary, bucket := replicaPlacementNodes(t, a.node, b.node, bucket)
			src, dst := a, b
			if primary != a.node {
				src, dst = b, a
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			key := volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{1}}
			payload := bytes.Repeat([]byte("ownership"), 32<<10)
			opts := volume.Options{RequestID: volume.ID(client.NewRequestID())}
			original, err := bucket.Append(ctx, actor, key.Object, payload, opts)
			if err != nil {
				t.Fatal(err)
			}
			// Read through the surviving endpoint throughout the restart. The
			// client can retry temporary owner loss, but cannot turn it into absence.
			var reader *client.Client
			if step != "replica-staged" && step != "replica-chunk" {
				dial := src
				if strings.HasPrefix(step, "source-") {
					dial = dst
				}
				admin := a.node.cfg.Auth.BootstrapAdmin
				reader, err = client.Dial(ctx, dial.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(key.Bucket), "fs")
				if err != nil {
					t.Fatal("reader", err)
				}
				defer reader.Close()
			}
			before, _ := primary.routingPatch(key.Bucket, key.Object)
			vid := before.Entries[0].Locations[0].Volume.String()
			add := step == "replica-chunk" || step == "replica-staged"
			if add {
				storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
				centralPGRequest(t, a.node, group, 1, PlacementMask{NodeSelection: "all", Storage: &storage})
			} else {
				if _, err = primary.RemoveVolume(newID(), vid); err != nil {
					t.Fatal("request drain", err)
				}
				publishGroup(t, primary, group)
			}
			p := publishedMove(t, primary, bucket)
			if p.ReplicaAdd != add || p.Target != dst.node.scopes.node {
				t.Fatal("wrong transfer", p)
			}
			r := primary.scopes
			if err = r.reserve(p); err != nil {
				t.Fatal("source reserve", err)
			}
			if _, err = r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
				t.Fatal("target reserve", err)
			}
			after := strings.HasSuffix(step, "-decided") || strings.HasSuffix(step, "-cleanup")
			dest, err := dst.node.scopes.destination(p)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("reserved at start %d", dest.Stats().InFlightReservedPhysical)
			switch {
			case step == "replica-chunk":
				transfer := client.NewRequestID()
				e := rangeMessage(peerRangeObject, p.id())
				e.ID(transfer)
				encodeRangeInfo(&e, key, original.Info)
				if _, err = r.call(ctx, p.Target, peerRangeObject, e.B); err != nil {
					t.Fatal("begin", err)
				}
				e = rangeMessage(peerRangeChunk, p.id())
				e.ID(transfer)
				e.U64(0)
				e.Blob(payload[:4096])
				if _, err = r.call(ctx, p.Target, peerRangeChunk, e.B); err != nil {
					t.Fatal("chunk", err)
				}
			case after || strings.HasSuffix(step, "-released"):
				decision, e := r.preparePlacementDiff(ctx, p)
				if e != nil {
					t.Fatal("copy", e)
				}
				if !after {
					break
				}
				if _, e = r.commit(decision); e != nil {
					t.Fatal("decision", e)
				}
				if strings.HasSuffix(step, "-cleanup") {
					if _, e = dst.node.scopes.commit(decision); e != nil {
						t.Fatal("target commit", e)
					}
					if e = r.cleanup(ctx, p); e != nil {
						t.Fatal("cleanup", e)
					}
				}
			case strings.HasSuffix(step, "-reserved"):
			default:
				if err = r.stageTestPage(ctx, p); err != nil {
					t.Fatal("stage", err)
				}
			}
			if add {
				got, _, e := bucket.Get(ctx, actor, key.Object)
				if e != nil || !bytes.Equal(got, payload) {
					t.Fatal("source unreadable during copy", len(got), e)
				}
			}
			t.Logf("reserved before interruption %d", dest.Stats().InFlightReservedPhysical)
			if !after {
				if err = r.finishEmptyDrains(); err != nil {
					t.Log("drain deferred", err)
				}
				primary.mu.RLock()
				attached := primary.volumes[vid] != nil
				primary.mu.RUnlock()
				if !attached {
					t.Fatal("last authoritative disk detached")
				}
				for _, d := range []*daemonTestNode{src, dst} {
					row, ok := d.node.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
					if !ok || len(row.Locations) != 1 || row.Locations[0].Node != p.Source {
						t.Fatal("partial copy published", row)
					}
				}
			}
			writeDone := make(chan error, 1)
			sequence := client.ObjectID{2}
			var readDone chan error
			var finish chan struct{}
			if reader != nil {
				readDone = make(chan error, 1)
				finish = make(chan struct{})
				go func() {
					for i := byte(1); i <= 4; i++ {
						opt := client.AppendOptions{RequestID: client.NewRequestID()}
						for range 2 {
							if _, e := reader.Append(ctx, sequence, []byte{i}, opt); e != nil {
								writeDone <- e
								return
							}
						}
					}
					writeDone <- nil
				}()
				started := make(chan struct{})
				go func() {
					close(started)
					for {
						got, _, e := reader.Get(ctx, client.ObjectID(key.Object))
						if e != nil {
							readDone <- e
							return
						}
						if !bytes.Equal(got, payload) {
							readDone <- errors.New("torn read during movement")
							return
						}
						select {
						case <-finish:
							readDone <- nil
							return
						case <-time.After(5 * time.Millisecond):
						}
					}
				}()
				<-started
			}
			if strings.HasPrefix(step, "source-") {
				src = restartDaemonTestNode(t, src)
			} else {
				dst = restartDaemonTestNode(t, dst)
			}
			r = src.node.scopes
			auditSplitWait(t, func() bool { _, err := src.node.controller.info(ctx, p.Target); return err == nil })
			if err = r.move(ctx, p); err != nil {
				t.Fatal("resume", err)
			}
			for _, d := range []*daemonTestNode{src, dst} {
				row, ok := d.node.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
				if !ok || len(row.Locations) != len(p.destinationEntry().Locations) || row.Locations[0].Node != p.destinationEntry().Locations[0].Node {
					t.Fatal("inconsistent CUR", row)
				}
			}
			if reader != nil {
				close(finish)
				if e := <-writeDone; e != nil {
					t.Fatal("numbered writes", e)
				}
				got, _, e := reader.Get(ctx, sequence)
				if e != nil || !bytes.Equal(got, []byte{1, 2, 3, 4}) {
					t.Fatalf("mutation history %x: %v", got, e)
				}
				if e := <-readDone; e != nil {
					t.Fatal("foreground GET", e)
				}
			}
			store, err := dst.node.scopes.destination(p)
			if err != nil {
				t.Fatal(err)
			}
			if n := store.Stats().InFlightReservedPhysical; n != 0 {
				t.Fatal("leaked reservation", n)
			}
			owner := dst
			if add {
				owner = src
			}
			current, _ := owner.node.Bucket(key.Bucket)
			replay := retryReplicaMutation(t, ctx, func() (volume.Result, error) { return current.Append(ctx, actor, key.Object, payload, opts) })
			if replay != original {
				t.Fatal("receipt changed", replay, original)
			}
			incoming, _ := dst.node.Bucket(key.Bucket)
			got, _, err := incoming.Get(ctx, actor, key.Object)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("destination got %d bytes want %d: %v", len(got), len(payload), err)
			}
		})
	}
}
