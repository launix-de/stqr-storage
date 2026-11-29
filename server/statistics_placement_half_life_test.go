// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
)

func TestPlacementForecastConfiguredAndWeeklyFrames(t *testing.T) {
	for _, peer := range []bool{false, true} {
		name := "local"
		if peer {
			name = "peer"
		}
		t.Run(name, func(t *testing.T) {
			node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
			s := &Server{cfg: Config{PlacementStatsHalfLife: time.Hour}}
			start := time.Now()
			snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1, CapturedUnixNS: uint64(start.UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
			observe := func() {
				if peer {
					s.statistics.observePeer(snap, s.placementStatsHalfLife())
				} else {
					s.observeStatistics(snap)
				}
			}
			source := func() *statisticsBook {
				if peer {
					return s.statistics.peers[node]
				}
				return &s.statistics
			}
			sample := func(elapsed time.Duration, read, write uint64) {
				snap.CapturedUnixNS = uint64(start.Add(elapsed).UnixNano())
				snap.Sequence++
				snap.Volumes = []client.VolumeStats{{ID: disk, IO: client.IOStats{PhysicalReadBytes: read, PhysicalWriteBytes: write}}}
				observe()
			}
			observe()
			sample(3*time.Second, 300, 600)
			read, write := s.statistics.volumeForecast(node, boot, disk, time.Now())
			initialMean := 100 * (1 - math.Exp2(-3/time.Hour.Seconds()))
			if math.Abs(read-initialMean) > 1e-10 || math.Abs(write-2*initialMean) > 1e-10 {
				t.Fatal("first real interval", read, write)
			}
			sample(3*time.Second+time.Hour, 300, 600)
			read, write = s.statistics.volumeForecast(node, boot, disk, time.Now())
			weekly := source().frames(nil).Volumes[disk.String()]
			want := 100 * (1 - math.Exp2(-3/decay.DefaultLongHalfLife.Seconds())) * math.Pow(0.5, float64(time.Hour)/float64(decay.DefaultLongHalfLife))
			if math.Abs(read-initialMean/2) > 1e-10 || math.Abs(write-initialMean) > 1e-10 {
				t.Fatalf("configured1h placement mean: got%g/%g want%g/%g", read, write, initialMean/2, initialMean)
			}
			if weekly.Read == nil || weekly.Write == nil || math.Abs(weekly.Read.Average-want) > 1e-10 || math.Abs(weekly.Write.Average-2*want) > 1e-10 {
				t.Fatal("weekly UI changed with placement configuration", weekly, want)
			}
			if weekly.Read.Last != 0 || weekly.Write.Last != 0 {
				t.Fatal("idle interval not completed", weekly)
			}
			cut := source().observed
			// Duplicate source frames and arbitrary consumers cannot advance either cut.
			observe()
			for i := 0; i < 20; i++ {
				r, w := s.statistics.volumeForecast(node, boot, disk, time.Now())
				if r != read || w != write {
					t.Fatal("reader advanced forecast")
				}
				source().frames(nil)
			}
			if source().observed != cut {
				t.Fatal("consumer advanced source cut")
			}
			if r, w := s.statistics.volumeForecast(node, boot, disk, time.Now().Add(11*time.Second)); r != 0 || w != 0 {
				t.Fatal("stale source used", r, w)
			}
			// Counter reset makes both families unknown, not a negative measurement.
			sample(6*time.Second+time.Hour, 0, 0)
			if r, w := s.statistics.volumeForecast(node, boot, disk, time.Now()); r != 0 || w != 0 {
				t.Fatal("reset kept forecast", r, w)
			}
			if p := source().frames(nil).Volumes[disk.String()].Read; p != nil {
				t.Fatal("reset kept weekly mean", p)
			}
			sample(9*time.Second+time.Hour, 300, 600)
			if r, _ := s.statistics.volumeForecast(node, boot, disk, time.Now()); math.Abs(r-initialMean) > 1e-10 {
				t.Fatal("reset did not establish new interval", r)
			}
			snap.BootID = client.ID{9}
			sample(12*time.Second+time.Hour, 300, 600)
			if r, w := s.statistics.volumeForecast(node, boot, disk, time.Now()); r != 0 || w != 0 {
				t.Fatal("old boot reused", r, w)
			}
			if p := source().frames(nil).Volumes[disk.String()].Read; p != nil {
				t.Fatal("new boot retained weekly mean")
			}
			snap.Volumes = nil
			snap.Sequence++
			snap.CapturedUnixNS += uint64(3 * time.Second)
			observe()
			if len(source().volumes) != 0 {
				t.Fatal("removed volume retains forecast state")
			}
		})
	}
}

func TestPlacementForecastDefaultEqualsWeekly(t *testing.T) {
	for _, configured := range []time.Duration{0, -time.Second, decay.DefaultLongHalfLife} {
		var book statisticsBook
		node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
		start := time.Now()
		snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1, CapturedUnixNS: uint64(start.UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
		book.observe(snap, nil, configured)
		snap.Sequence++
		snap.CapturedUnixNS += uint64(3 * time.Second)
		snap.Volumes[0].IO.PhysicalReadBytes = 300
		book.observe(snap, nil, configured)
		snap.Sequence++
		snap.CapturedUnixNS += uint64(time.Hour)
		book.observe(snap, nil, configured)
		read, _ := book.volumeForecast(node, boot, disk, time.Now())
		weekly := book.frames(nil).Volumes[disk.String()].Read
		if weekly == nil || read != weekly.Average {
			t.Fatal("default/configured week diverges", configured, read, weekly)
		}
	}
}

func TestPlacementForecastOnlyVolumeRowsAllocate(t *testing.T) {
	var book statisticsBook
	id := client.ID{7}
	user := client.ID{8}.String()
	snap := client.StatsSnapshot{Sequence: 1, CapturedUnixNS: uint64(time.Now().UnixNano()), Volumes: []client.VolumeStats{{ID: id}}, Buckets: []client.BucketStats{{ID: id}}}
	book.observe(snap, map[string]client.IOStats{user: {}}, time.Hour)
	if book.volumes[id.String()].placement == nil {
		t.Fatal("volume lacks forecast pair")
	}
	if book.io.placement != nil || book.userIO.placement != nil || book.buckets[id.String()].placement != nil || book.users[user].placement != nil {
		t.Fatal("non-volume record allocated forecast counters")
	}
}
