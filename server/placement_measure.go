// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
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
}

// placementWeight is bounded by map entries and volumes, never object count.
// A split has no exact child byte count until work on those children supplies
// one. Apportion maintained bucket totals by owned hash width, rather than
// reconstructing child totals by reading object/receipt metadata. These are
// optimization estimates only: PREPARE still reserves the actual move.
type placementWeightKey struct {
	bucket client.ID
	volume volume.ID
}

func (r *rangeManager) placementWeights(image *placementImage, buckets map[client.ID]BucketDescription) map[placementWeightKey]float64 {
	weights := make(map[placementWeightKey]float64)
	for bucket := range buckets {
		for _, entry := range image.bucketEntries(bucket) {
			if len(entry.Locations) == 0 || entry.Locations[0].Node != r.node {
				continue
			}
			before := client.MapPatch{Bucket: bucket, Entries: []client.RangeEntry{entry}}
			for _, store := range r.sourceVolumes(rangePlan{Before: before, Moving: entry, Source: r.node}) {
				weights[placementWeightKey{bucket, store.Identity().VolumeID}] += math.Ldexp(1, -int(entry.PrefixBits))
			}
		}
	}
	return weights
}

func (r *rangeManager) measuredPlacementWithGrowth(shape placementShape, entry client.RangeEntry, weights map[placementWeightKey]float64) (placementMeasurement, bool) {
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
	for disk := range measurement.retained {
		weight := weights[placementWeightKey{shape.bucket, disk}]
		if weight > 0 {
			measurement.growth += r.server.statistics.allocationGrowth(shape.bucket, disk, time.Now()) * math.Min(1, math.Ldexp(1, -int(shape.bits))/weight)
		}
	}
	return measurement, true
}
