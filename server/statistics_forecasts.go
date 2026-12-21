// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type statisticsAllocationKey struct {
	bucket client.ID
	volume volume.ID
}

func observeGrowthEntities[K comparable](records map[K]*statisticsCounter, totals map[K]uint64, now time.Time, halfLife time.Duration) map[K]*statisticsCounter {
	return observeStatisticsRecords(records, totals, func(c *statisticsCounter, total uint64) { c.observeGrowth(now, total, halfLife) })
}

// The publisher samples immutable, already-maintained quota images. No planner
// or forecast visits object/receipt indexes or takes a native volume handle.
func (b *statisticsBook) observeAllocationGrowth(now time.Time, image *quotaUsageImage, halfLife time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.observed.Equal(now) {
		return
	}
	if image == nil {
		b.allocations = nil
		return
	}
	totals := make(map[statisticsAllocationKey]uint64)
	for disk, rows := range image.volumes {
		for _, row := range rows {
			totals[statisticsAllocationKey{client.ID(row.Bucket), disk}] = row.Physical
		}
	}
	b.allocations = observeGrowthEntities(b.allocations, totals, now, halfLife)
}

func meanCounter(c *statisticsCounter) float64 {
	if c != nil {
		if pair := c.rate(); pair != nil {
			return pair.Average
		}
	}
	return 0
}
func (b *statisticsBook) volumeGrowthForecast(node, boot, id client.ID, now time.Time) (growth float64) {
	b.readSource(node, boot, now, func(source *statisticsBook) { growth = meanCounter(source.volumeGrowth[id.String()]) })
	return
}
func (b *statisticsBook) allocationGrowth(bucket client.ID, disk volume.ID, now time.Time, held ...uint64) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.observed.IsZero() || now.Before(b.received) || now.Sub(b.received) >= 10*time.Second {
		return 0
	}
	c := b.allocations[statisticsAllocationKey{bucket, disk}]
	// Attribute growth by measured physical bytes on this disk. An inherited
	// COW value with no allocation contributes no additional disk pressure.
	if len(held) != 0 && c != nil {
		return meanCounter(c) * float64(min(held[0], c.previous)) / float64(max(1, c.previous))
	}
	return meanCounter(c)
}

// Completed moves are events in the common measurement stream. A ratio of
// equally weighted duration/count rates gives mean duration per move, including
// idle decay, without a private moving average in the rebuild worker.
func (b *statisticsBook) recordMove(elapsed time.Duration) {
	if elapsed <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.moveNS.Add(int64(elapsed))
	b.moveCount.Add(1)
}
func (b *statisticsBook) moveHorizon() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	ns, count := b.moveNS.Snapshot(), b.moveCount.Snapshot()
	if !ns.Known || !count.Known || ns.Saturated || count.Saturated || count.Average <= 0 {
		return 30 * time.Second
	}
	// A forecast cannot overflow the duration used for advisory headroom/rest.
	duration := time.Duration(math.Min(float64(24*time.Hour), 4*ns.Average/count.Average))
	return max(30*time.Second, duration)
}
