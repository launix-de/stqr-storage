// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestSharedForecastGrowthExactIdleShrinkAndBoot(t *testing.T) {
	for _, peer := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "peer"}[peer], func(t *testing.T) {
			var b statisticsBook
			node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
			start := time.Now()
			snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1, CapturedUnixNS: uint64(start.UnixNano())}
			base := uint64(1<<60) + 11
			observe := func(elapsed time.Duration, size uint64) {
				snap.CapturedUnixNS = uint64(start.Add(elapsed).UnixNano())
				snap.Sequence++
				snap.Volumes = []client.VolumeStats{{ID: disk, AllocatedPhysical: size}}
				if peer {
					b.observePeer(snap, time.Hour)
				} else {
					b.observe(snap, nil, time.Hour)
				}
			}
			observe(0, base)
			observe(3*time.Second, base+300)
			want := 100 * (1 - math.Exp2(-3/time.Hour.Seconds()))
			if rate := b.volumeGrowthForecast(node, boot, disk, time.Now()); math.Abs(rate-want) > 1e-10 {
				t.Fatal("integer delta or second scaling lost", rate)
			}
			observe(3*time.Second+time.Hour, base)
			if rate := b.volumeGrowthForecast(node, boot, disk, time.Now()); math.Abs(rate-want/2) > 1e-10 {
				t.Fatal("shrink reset mean instead of contributing measured zero", rate)
			}
			for i := 0; i < 10; i++ {
				if rate := b.volumeGrowthForecast(node, boot, disk, time.Now()); math.Abs(rate-want/2) > 1e-10 {
					t.Fatal("getter modified mean", rate)
				}
			}
			if rate := b.volumeGrowthForecast(node, boot, disk, time.Now().Add(11*time.Second)); rate != 0 {
				t.Fatal("stale source used", rate)
			}
			snap.BootID = client.ID{9}
			observe(2*time.Hour, base)
			if rate := b.volumeGrowthForecast(node, boot, disk, time.Now()); rate != 0 {
				t.Fatal("old boot reused", rate)
			}
		})
	}
}

func TestSharedForecastAllocationSourceAndPruning(t *testing.T) {
	s := &Server{}
	disk, bucket := volume.ID{3}, volume.ID{4}
	start := time.Now()
	snap := client.StatsSnapshot{Node: client.ID{1}, BootID: client.ID{2}, CapturedUnixNS: uint64(start.UnixNano())}
	observe := func(seconds int, size uint64) {
		snap.CapturedUnixNS = uint64(start.Add(time.Duration(seconds) * time.Second).UnixNano())
		snap.Sequence++
		s.quotaUsage.Store(&quotaUsageImage{volumes: map[volume.ID][]volume.BucketStorage{disk: {{Bucket: bucket, Physical: size}}}})
		s.observeStatistics(snap)
	}
	observe(0, 100)
	observe(3, 400)
	want := 100 * (1 - math.Exp2(-3/defaultPlacementStatsHalfLife.Seconds()))
	for i := 0; i < 100; i++ {
		if rate := s.statistics.allocationGrowth(client.ID(bucket), disk, time.Now()); math.Abs(rate-want) > 1e-10 {
			t.Fatal("shared bucket/volume growth lost", rate)
		}
	}
	// A missing maintained image invalidates the forecast; it never scans storage.
	snap.CapturedUnixNS += uint64(3 * time.Second)
	snap.Sequence++
	s.quotaUsage.Store(nil)
	s.observeStatistics(snap)
	if rate := s.statistics.allocationGrowth(client.ID(bucket), disk, time.Now()); rate != 0 {
		t.Fatal("unknown image retained stale growth", rate)
	}
}

func TestSharedForecastMoveDurationUsesCommonFrames(t *testing.T) {
	var b statisticsBook
	start := time.Now()
	snap := client.StatsSnapshot{Node: client.ID{1}, BootID: client.ID{2}, CapturedUnixNS: uint64(start.UnixNano())}
	b.observe(snap, nil)
	b.recordMove(10 * time.Second)
	b.recordMove(30 * time.Second)
	if got := b.moveHorizon(); got != 30*time.Second {
		t.Fatal("uncompleted current frame leaked", got)
	}
	snap.CapturedUnixNS += uint64(3 * time.Second)
	b.observe(snap, nil)
	if got := b.moveHorizon(); got != 80*time.Second {
		t.Fatal("duration/count ratio incorrect", got)
	}
	snap.CapturedUnixNS += uint64(7 * 24 * time.Hour)
	b.observe(snap, nil)
	if got := b.moveHorizon(); got != 80*time.Second {
		t.Fatal("idle decay changed duration per move", got)
	}
	snap.BootID = client.ID{9}
	b.observe(snap, nil)
	if got := b.moveHorizon(); got != 30*time.Second {
		t.Fatal("new boot reused old move history", got)
	}
}
