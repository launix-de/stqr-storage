// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDaemonReplicaLossRebuildsRequiredCopies(t *testing.T) {
	for _, lostRole := range []int{0, 1} {
		t.Run([]string{"primary", "follower"}[lostRole], func(t *testing.T) {
			source, target := startAutomaticDaemonPair(t, false)
			third := addReplicaThirdNode(t, source)
			fourth := addReplicaThirdNode(t, source)
			nodes := []*daemonTestNode{source, target, third, fourth}
			byID := map[client.ID]*daemonTestNode{}
			for _, node := range nodes {
				if node != fourth {
					addTestVolume(t, node.node, "data", "hdd", 8<<20)
				}
				byID[node.node.control.ledger.node] = node
			}
			awaitReplicaDestinations(t, source.node, 3)
			group := volume.ID(client.NewRequestID())
			storage := storagePolicy(DefaultBucketPolicy())
			storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
			centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
			bucket := replicaTestBucket(t, source.node, group, "recover-three-copies")
			actor := userPrincipal(t, source.node)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			object := volume.ObjectID{4}
			options := volume.Options{RequestID: volume.ID(client.NewRequestID())}
			row, _ := source.node.placement.Load().lookup(client.ID(bucket.ID()), client.ObjectID{})
			bucket, _ = byID[row.Locations[0].Node].node.Bucket(bucket.ID())
			original := retryReplicaMutation(t, ctx, func() (volume.Result, error) { return bucket.Append(ctx, actor, object, []byte("once"), options) })
			entry, _ := source.node.placement.Load().lookup(client.ID(bucket.ID()), client.ObjectID(object))
			if len(entry.Locations) != 3 {
				t.Fatal("initial copies", entry)
			}
			victim := byID[entry.Locations[lostRole].Node]
			epoch := source.node.currentSystem.Load().manifest.Membership.Epoch
			victimID := victim.node.control.ledger.node
			victim.close()
			var coordinator *Server
			for id, node := range byID {
				if id != victimID && (coordinator == nil || id.String() < coordinator.control.ledger.node.String()) {
					coordinator = node.node
				}
			}
			e := client.Encoder{}
			e.V(1)
			e.ID(victimID)
			e.Bool(true)
			e.Bool(true)
			e.U64(epoch)
			message := client.Message{Kind: client.Request, Opcode: client.ForceDisconnect, ID: client.NewRequestID(), Body: e.B}
			body, status, err := coordinator.forceDisconnect(message, actor)
			if status == 202 {
				coordinator.controller.mu.Lock()
				_, resumeErr := coordinator.controller.resume(ctx)
				coordinator.controller.mu.Unlock()
				t.Fatalf("force pending: %v", resumeErr)
			}
			if err != nil || status != 200 {
				t.Fatalf("force exclusion: status=%d body=%x error=%v", status, body, err)
			}
			entry, _ = coordinator.placement.Load().lookup(client.ID(bucket.ID()), client.ObjectID(object))
			if entry.State != 0 || len(entry.Locations) != 2 {
				t.Fatalf("surviving data discarded: %+v", entry)
			}
			primary := byID[entry.Locations[0].Node].node
			live, _ := primary.Bucket(bucket.ID())
			if _, err := live.Append(ctx, actor, object, []byte("-active"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
				t.Fatal("committed surviving set cannot accept writes", err)
			}
			for _, loc := range entry.Locations {
				copy, _ := byID[loc.Node].node.Bucket(bucket.ID())
				data, _, err := copy.Get(ctx, actor, object)
				if err != nil || string(data) != "once-active" {
					t.Fatal("active replica missed acknowledged write", string(data), err)
				}
			}
			replacement := addReplicaDataVolume(t, fourth.node, "blank", "hdd", 8<<20)
			awaitReplicaDestinations(t, primary, 3)
			awaitReplicaDestinations(t, coordinator, 3)
			publishGroup(t, coordinator, group)
			p, ok := primary.scopes.fixturePlacementStep(live.Describe())
			if !ok {
				t.Fatal("missing replica was not scheduled")
			}
			if !p.ReplicaAdd || p.Volume != replacement.Identity().VolumeID || p.Target != fourth.node.scopes.node {
				t.Fatal("replacement did not use replica addition", p)
			}
			if err := primary.scopes.move(ctx, p); err != nil {
				t.Fatal("copy replacement", err)
			}
			entry, _ = primary.placement.Load().lookup(client.ID(bucket.ID()), client.ObjectID(object))
			if len(entry.Locations) != 3 {
				t.Fatal("required replica count not restored", entry)
			}
			if replay, err := live.Append(ctx, actor, object, []byte("once"), options); err != nil || replay != original {
				t.Fatal("original append retry changed", replay, err)
			}
			for _, loc := range entry.Locations {
				copy, _ := byID[loc.Node].node.Bucket(bucket.ID())
				data, _, err := copy.Get(ctx, actor, object)
				if err != nil || string(data) != "once-active" {
					t.Fatal("replacement data", string(data), err)
				}
			}
			if err := replacement.Sync(); err != nil {
				t.Fatal("replacement sync", err)
			}
			reopened := restartDaemonTestNode(t, fourth)
			disk, err := reopened.node.scopes.destination(p)
			if err != nil {
				t.Fatal("missing replacement", err)
			}
			if disk.Identity().Class != volume.HDD || disk.Stats().InFlightReservedPhysical != 0 {
				t.Fatal("wrong replacement class or leaked capacity")
			}
			h, err := disk.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			got, _, err := h.Get(volume.Key{Bucket: bucket.ID(), Object: object})
			if err != nil || string(got) != "once-active" {
				t.Fatalf("local replacement after restart %q: %v", got, err)
			}

		})
	}
}

func TestDaemonReplicaPrimariesRotateWithoutPayloadCopies(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	third := addReplicaThirdNode(t, source)
	nodes := []*daemonTestNode{source, target, third}
	for _, node := range nodes {
		addTestVolume(t, node.node, "data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 3)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	var buckets []*Bucket
	for _, name := range []string{"one", "two", "three"} {
		buckets = append(buckets, replicaTestBucket(t, source.node, group, name))
	}
	// Initial assignment must distribute authority before any handoff.
	counts := map[client.ID]int{}
	for _, b := range buckets {
		row, ok := source.node.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
		if !ok || len(row.Locations) != 3 {
			t.Fatal("missing copies", row)
		}
		counts[row.Locations[0].Node]++
		for _, n := range nodes {
			peer, ok := n.node.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
			if !ok || !slices.Equal(row.Locations, peer.Locations) || len(n.node.currentSystem.Load().next.bucketEntries(client.ID(b.ID()))) > 0 {
				t.Fatal("inconsistent initial placement", peer)
			}
		}
	}
	coord := source.node
	for _, n := range nodes {
		if counts[n.node.scopes.node] != 1 {
			t.Fatal("uneven primary distribution", counts)
		}
		if n.node.scopes.node.String() < coord.scopes.node.String() {
			coord = n.node
		}
	}
	publishGroup(t, coord, group)
	for _, n := range nodes {
		for _, b := range buckets {
			if len(n.node.currentSystem.Load().next.bucketEntries(client.ID(b.ID()))) > 0 {
				t.Fatal("balanced primaries scheduled a move")
			}
		}
	}
}
