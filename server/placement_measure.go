// SPDX-License-Identifier: GPL-3.0-only
package server

import (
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
func (r *rangeManager) familyMeasurement(members []placementShape, entry client.RangeEntry, work *placementWorkload, remote map[rangeMetricKey]placementMeasurement) (placementMeasurement, bool) {
	var total placementMeasurement
	for i, shape := range members {
		key := rangeMetricKey{shape.bucket, shape.start, shape.bits}
		m, ok := remote[key]
		if entry.Locations[0].Node == r.node {
			m, ok = r.measuredPlacementWithGrowth(shape, entry)
			m.read, m.write = r.rangeWorkload(key)
		}
		if !ok {
			return placementMeasurement{}, false
		}
		work.Read += m.read
		work.Write += m.write
		if i == 0 {
			total = m
			continue
		}
		total.cost = addCapacity(total.cost, m.cost)
		total.growth += m.growth
		for disk, n := range m.retained {
			total.retained[disk] = addCapacity(total.retained[disk], n)
		}
	}
	return total, true
}
