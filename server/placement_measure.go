// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Live RAM accounting estimates are inputs for optimization, never authority
// for PREPARE. The existing executor always measures/reserves the actual move.
type placementMeasurement struct {
	cost         uint64
	retained     map[volume.ID]uint64
	estimateOnly bool
}

// Software contract: the periodic planner uses RAM aggregates exclusively,
// even for expired samples, invalid placements, pressure and policy changes.
// Missing statistics mean unknown, not an empty range. No cache miss or timer
// is permission to census object, request or replica indexes. Exact inventory
// belongs to execution of a selected map difference, not optimization scoring.
func (r *rangeManager) measuredPlacement(shape placementShape, entry client.RangeEntry) (placementMeasurement, bool) {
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
	return measurement, true
}

// Local quota images originate in volume.usage and are sorted by bucket. Keep
// this fast path separate from storagePhysical's externally supplied slices.
func sortedStoragePhysical(rows []volume.BucketStorage, bucket volume.ID) uint64 {
	i := sort.Search(len(rows), func(i int) bool {
		return bytes.Compare(rows[i].Bucket[:], bucket[:]) >= 0
	})
	if i < len(rows) && rows[i].Bucket == bucket {
		return rows[i].Physical
	}
	return 0
}
