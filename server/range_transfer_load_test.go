// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Run with STQR_TRANSFER_LOAD=1 go test -v ./server -run '^TestRangeTransferLoad$' -count=3.
// Use the same fixture on the base commit for comparison.
func TestRangeTransferLoad(t *testing.T) {
	if os.Getenv("STQR_TRANSFER_LOAD") != "1" {
		t.Skip("opt-in local transfer measurements")
	}
	for _, nearFull := range []bool{false, true} {
		t.Run(fmt.Sprintf("nearFull=%v", nearFull), func(t *testing.T) {
			s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
			src := addReplicaDataVolume(t, s, "source", "hdd", 32<<20)
			hot, _ := createProtocolBucket(t, s, "foreground")
			actor := userPrincipal(t, s)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			put := func(b *Bucket, id byte, data []byte) {
				if _, err := b.Put(ctx, actor, volume.ObjectID{id}, data, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
					t.Fatal(err)
				}
			}
			small := bytes.Repeat([]byte{77}, 4096)
			put(hot, 1, small)
			const workers = 6
			var buckets [workers]*Bucket
			payload := bytes.Repeat([]byte{42}, 1<<20)
			for i := range buckets {
				group := volume.ID(client.NewRequestID())
				storage := storagePolicy(DefaultBucketPolicy())
				centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
				buckets[i] = centralBucket(t, s, group, fmt.Sprintf("transfer%d", i), 4<<20)
				put(buckets[i], 1, payload)
			}
			if nearFull {
				for i := 2; src.AdmissionFreePhysical() > src.Size()/10; i++ {
					if i > 64 {
						t.Fatal("failed to fill source")
					}
					put(hot, byte(i), payload[:512<<10])
				}
			}
			dst := addReplicaDataVolume(t, s, "target", "hdd", 32<<20)
			var plans [workers]rangePlan
			for i, b := range buckets {
				before, ok := s.routingPatch(b.ID(), volume.ObjectID{1})
				if !ok {
					t.Fatal("missing route")
				}
				p, err := planRangeMove(before, before.Entries[0], s.scopes.node, dst.Identity().VolumeID, uint8(volume.HDD), 2<<20)
				if err != nil {
					t.Fatal(err)
				}
				plans[i] = p
			}
			free := src.AdmissionFreePhysical()
			var samples [4][]time.Duration
			var readers sync.WaitGroup
			stop := make(chan struct{})
			for i := range samples {
				readers.Add(1)
				go func() {
					defer readers.Done()
					for {
						select {
						case <-stop:
							return
						default:
						}
						start := time.Now()
						data, _, err := hot.Get(ctx, actor, volume.ObjectID{1})
						for err != nil && statusOf(err) == 503 && ctx.Err() == nil {
							time.Sleep(time.Millisecond)
							data, _, err = hot.Get(ctx, actor, volume.ObjectID{1})
						}
						if err != nil || !bytes.Equal(data, small) {
							t.Errorf("foreground data: %v", err)
							return
						}
						samples[i] = append(samples[i], time.Since(start))
					}
				}()
			}
			done := make(chan error, workers)
			start := time.Now()
			for _, p := range plans {
				go func() { done <- s.scopes.move(ctx, p) }()
			}
			for range plans {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
			elapsed := time.Since(start)
			close(stop)
			readers.Wait()
			if t.Failed() {
				return
			}
			for _, b := range buckets {
				entry, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{1})
				if len(entry.Locations) != 1 || entry.Locations[0].Volume != client.ID(dst.Identity().VolumeID) || entry.Locations[0].Class != uint8(volume.HDD) {
					t.Fatal("unexpected placement", entry)
				}
				data, _, err := b.Get(ctx, actor, volume.ObjectID{1})
				if err != nil || !bytes.Equal(data, payload) {
					t.Fatal("moved object", err)
				}
			}
			all := slices.Concat(samples[:]...)
			if len(all) < 100 {
				t.Fatal("too few foreground samples", len(all))
			}
			slices.Sort(all)
			t.Logf("free=%.1f%% p99_us=%.1f completion_ms=%.1f MiB/s=%.2f GET/s=%.0f", 100*float64(free)/float64(src.Size()), float64(all[len(all)*99/100])/1e3, elapsed.Seconds()*1e3, workers/elapsed.Seconds(), float64(len(all))/elapsed.Seconds())
		})
	}
}
