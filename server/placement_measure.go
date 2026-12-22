// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"maps"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Live RAM accounting estimates are inputs for optimization, never authority
// for PREPARE. The existing executor always measures/reserves the actual move.
type placementMeasurement struct {
	cost         uint64
	retained     map[volume.ID]uint64
	growth       float64
	estimateOnly bool
	reset        client.ID
	read, write  float64
}

func (r *rangeManager) measuredPlacementWithGrowth(shape placementShape, entry client.RangeEntry) (placementMeasurement, bool) {
	before, ok := r.server.routingPatch(volume.ID(shape.bucket), volume.ObjectID(shape.start))
	if !ok {
		return placementMeasurement{}, false
	}
	measurement := placementMeasurement{retained: make(map[volume.ID]uint64), estimateOnly: true}
	cost, _, _, err := r.placementCostTotals(before, entry, measurement.retained)
	if err != nil {
		return placementMeasurement{}, false
	}
	measurement.cost = cost
	for disk, held := range measurement.retained {
		measurement.growth += r.server.statistics.allocationGrowth(shape.bucket, disk, time.Now(), held)
	}
	return measurement, true
}

// Physical allocations belong to exactly one namespace. Inherited logical
// bytes never enter the capacity or move budget a second time.
func (r *rangeManager) familyMeasurement(members []placementShape, image *placementImage, work *placementWorkload, remote map[rangeMetricKey]placementMeasurement) (placementMeasurement, bool) {
	var total placementMeasurement
	for i, shape := range members {
		key := rangeMetricKey{shape.bucket, shape.start, shape.bits}
		m, ok := remote[key]
		if !ok && image != nil {
			entry, found := image.lookup(shape.bucket, shape.start)
			if !found {
				continue
			}
			if len(entry.Locations) == 0 || entry.Locations[0].Node != r.node || entry.PrefixBits > shape.bits {
				return placementMeasurement{}, false
			}
			entry.Start, entry.PrefixBits = shape.start, shape.bits
			m, ok = r.measuredPlacementWithGrowth(shape, entry)
			m.read, m.write = r.measuredWorkload(shape, image)
		}
		if !ok {
			return placementMeasurement{}, false
		}
		work.Read += m.read
		work.Write += m.write
		if i == 0 {
			total = m
			if len(members) > 1 {
				total.retained = maps.Clone(m.retained)
			}
			continue
		}
		if total.retained == nil {
			total.retained = make(map[volume.ID]uint64)
		}
		total.cost = addCapacity(total.cost, m.cost)
		total.growth += m.growth
		for disk, n := range m.retained {
			total.retained[disk] = addCapacity(total.retained[disk], n)
		}
	}
	return total, true
}

// Propose at most one bisection. Capacity repairs, replicas, recovery
// cohorts and COW families keep their existing planning paths.
func writeCandidates(trigger *loadTrigger, x placementShape, row client.RangeEntry) (client.RangeEntry, client.RangeEntry, bool) {
	if trigger.reasons&loadStorage == 0 || trigger.bucket != x.bucket || x.bits != 0 || x.copies != 1 || len(row.Locations) != 1 || row.Locations[0].Volume == (client.ID{}) || row.Runtime != (client.ID{}) {
		return client.RangeEntry{}, client.RangeEntry{}, false
	}
	left, right, err := client.SplitRange(row)
	return left, right, err == nil
}

// For speculative halves report the last completed publisher interval.
// A long-term average starting at zero can hide a saturated new writer for
// days. No observation here advances the statistics clock.
func (r *rangeManager) measuredWorkload(x placementShape, image *placementImage) (float64, float64) {
	if x.bits == 1 {
		if row, ok := image.lookup(x.bucket, x.start); ok && row.PrefixBits == 0 {
			if value, ok := r.metrics.Load(rangeMetricKey{bucket: x.bucket}); ok {
				m := value.(*rangeMetric)
				m.mu.Lock()
				defer m.mu.Unlock()
				frame := m.traffic[0].Snapshot()
				if frame.Known && frame.Interval > 0 && time.Since(frame.Switched) < rangeIdle && m.active.Load() != 0 {
					return m.splitRead[x.start[0]>>7], m.splitWrite[x.start[0]>>7]
				}
			}
			return 0, 0
		}
	}
	return r.rangeWorkload(rangeMetricKey{x.bucket, x.start, x.bits})
}

func (r *rangeManager) canStripeWrites(a, b placementShape, image *placementImage, remote map[rangeMetricKey]placementMeasurement) bool {
	var read, write float64
	for _, x := range []placementShape{a, b} {
		var w placementWorkload
		m, ok := r.familyMeasurement([]placementShape{x}, image, &w, remote)
		if !ok || m.cost == 0 || w.Write <= 0 {
			return false
		}
		read += w.Read
		write += w.Write
	}
	return write > read
}
