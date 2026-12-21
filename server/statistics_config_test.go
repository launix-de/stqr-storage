// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
)

func TestStatisticsPlacementVolumeRetainsConfiguredHalfLife(t *testing.T) {
	for _, configured := range []time.Duration{0, 3 * time.Second} {
		t.Run(configured.String(), func(t *testing.T) {
			s := &Server{cfg: Config{PlacementStatsHalfLife: configured}}
			s.scopes = &rangeManager{server: s}
			start := time.Unix(100, 0)
			node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
			key := rangeMetricKey{bucket: client.ID{4}}
			metric := newRangeMetric(start)
			s.scopes.metrics.Store(key, metric)
			sample := func(seq uint64, at time.Time, total uint64) {
				s.observeStatistics(client.StatsSnapshot{Node: node, BootID: boot, Sequence: seq, CapturedUnixNS: uint64(at.UnixNano()), Volumes: []client.VolumeStats{{ID: disk, IO: client.IOStats{PhysicalReadBytes: total, PhysicalWriteBytes: 2 * total}}}})
			}
			sample(1, start, 0)
			s.scopes.recordMetric(key, metric, start, 300, 600)
			sample(2, start.Add(3*time.Second), 300)
			halfLife := s.placementStatsHalfLife()
			sample(3, start.Add(3*time.Second+halfLife), 300)
			read, write := s.statistics.volumeForecast(node, boot, disk, time.Now())
			initialMean := 100 * (1 - math.Exp2(-3/halfLife.Seconds()))
			if math.Abs(read-initialMean/2) > 1e-9 || math.Abs(write-initialMean) > 1e-9 {
				t.Fatalf("configured volume half-life ignored: got read=%g write=%g; want %g/%g", read, write, initialMean/2, initialMean)
			}
			rangeRead, rangeWrite := s.scopes.rangeWorkload(key)
			if math.Abs(rangeRead-read) > 1e-9 || math.Abs(rangeWrite-write) > 1e-9 {
				t.Fatal("volume and range configuration diverged", read, write, rangeRead, rangeWrite)
			}
			displayed := s.statistics.frames(nil).Volumes[disk.String()]
			want := 100 * (1 - math.Exp2(-3/decay.DefaultLongHalfLife.Seconds())) * math.Exp2(-halfLife.Seconds()/decay.DefaultLongHalfLife.Seconds())
			if displayed.Read == nil || math.Abs(displayed.Read.Average-want) > 1e-9 || displayed.Read.Last != 0 {
				t.Fatal("dashboard weekly history changed with placement config", displayed.Read, want)
			}
		})
	}
}
