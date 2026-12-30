// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"context"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func peerUDPSubmissions(s *Server) (n uint64) {
	count := func(w *wsSession) {
		if w != nil && w.peerUDP != nil {
			a, _, _ := w.peerUDP.tx.Stats()
			n += a
		}
	}
	s.wsMu.Lock()
	for w := range s.sockets {
		count(w)
	}
	s.wsMu.Unlock()
	s.peerStatsMu.Lock()
	for _, o := range s.peerStats {
		if o.connection != nil {
			count(o.connection.memory)
		}
	}
	s.peerStatsMu.Unlock()
	return
}
func TestPeerTransportComparison(t *testing.T) {
	if os.Getenv("STQR_COMPARE_PEERS") != "1" {
		t.Skip("set STQR_COMPARE_PEERS=1 for paired replica measurements")
	}
	for _, mode := range []string{"0", "1", "1", "0"} {
		t.Run("UDP"+mode, func(t *testing.T) {
			t.Setenv("STQR_PEER_UDP", mode)
			source, target := startAutomaticDaemonPair(t, false)
			addTestVolume(t, source.node, "replica-data", "hdd", 64<<20)
			addTestVolume(t, target.node, "replica-data", "hdd", 64<<20)
			deadline := time.Now().Add(10 * time.Second)
			for {
				dest, _ := source.node.scopes.destinations(BucketDescription{Policy: DefaultBucketPolicy()})
				if len(dest) >= 2 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("peer volume statistics missing")
				}
				time.Sleep(25 * time.Millisecond)
			}
			group := volume.ID(client.NewRequestID())
			storage := storagePolicy(DefaultBucketPolicy())
			storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
			centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
			b := replicaTestBucket(t, source.node, group, "replicated-db")
			entry, ok := source.node.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
			if !ok || len(entry.Locations) != 2 {
				t.Fatalf("replica placement: %+v", entry)
			}
			admin := source.node
			if entry.Locations[0].Node != source.node.scopes.node {
				source, target = target, source
				b, _ = source.node.Bucket(b.ID())
			}

			actor := userPrincipal(t, admin)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			id := volume.ObjectID{4}
			follower, err := target.node.Bucket(b.ID())
			if err != nil {
				t.Fatal(err)
			}
			count := func() uint64 { return peerUDPSubmissions(source.node) + peerUDPSubmissions(target.node) }
			for _, size := range []int{4096, 65536, 1048576} {
				data := bytes.Repeat([]byte{27}, size)
				var latency [40]time.Duration
				var begin time.Time
				var before uint64
				for i := -3; i < len(latency); i++ {
					if i == 0 {
						before = count()
						begin = time.Now()
					}
					data[0] = byte(i)
					start := time.Now()
					if _, err := b.Put(ctx, actor, id, data, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
						t.Fatal(i, err)
					}
					if i >= 0 {
						latency[i] = time.Since(start)
					}
				}
				elapsed := time.Since(begin)
				after := count()
				got, _, err := follower.Get(ctx, actor, id)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatal("replica", len(got), err)
				}
				sort.Slice(latency[:], func(i, j int) bool { return latency[i] < latency[j] })
				t.Logf("bytes=%d MiB/s=%.2f p50=%v p95=%v sends=%d", size, float64(size*len(latency))/(1<<20)/elapsed.Seconds(), latency[19], latency[37], after-before)
				if (after > before) != (mode == "1") {
					t.Fatal("unexpected transport", before, after)
				}
			}
		})
	}
}
