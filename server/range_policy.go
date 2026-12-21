// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math"
)

// placementCostTotals is advisory RAM accounting, never a PREPARE proof.
// Physical already includes retry receipts, tombstones and shared index bytes.
// Splits without observed child totals are apportioned by owned hash width.
// No placement retry may reopen an object/request/replica index to refine this
// estimate. Only the selected transfer reads records as it actually copies them;
// destination admission remains authoritative and rejects insufficient storage.
func (r *rangeManager) placementCostTotals(before client.MapPatch, moving client.RangeEntry, retained ...map[volume.ID]uint64) (physical, logical, count uint64, err error) {
	if err = validatePlanningRange(before, moving); err != nil {
		return
	}
	stores := r.sourceVolumes(rangePlan{Before: before, Moving: moving, Source: r.node})
	if len(stores) == 0 {
		// A running node with only its bootstrap metadata volume can own an
		// initial, unbound empty data range. Its complete local inventory is
		// positive absence evidence, unlike an unreachable or missing pinned
		// owner. Moving that empty range lets its first write use a peer disk.
		b, e := r.server.Bucket(volume.ID(before.Bucket))
		parent := before.Entries[0]
		if e == nil && b != nil && volume.ID(before.Bucket) != systemBucket && r.server.system != nil && len(r.server.quotaVolumes()) == 0 && parent.Runtime == (client.ID{}) && len(parent.Locations) == 1 && parent.Locations[0].Node == r.node && parent.Locations[0].Volume == (client.ID{}) {
			return 0, 0, 0, nil
		}
		return 0, 0, 0, fail(503, "source storage accounting is unavailable")
	}
	scope := volume.AccountingRange{Bucket: volume.ID(before.Bucket), Start: volume.ObjectID(moving.Start), PrefixBits: moving.PrefixBits}
	for _, store := range stores {
		n, l, c, e := planningRangeEstimate(store, scope)
		if e != nil {
			return 0, 0, 0, e
		}
		physical, logical, count = addCapacity(physical, n), addCapacity(logical, l), addCapacity(count, c)
		if len(retained) > 0 {
			retained[0][store.Identity().VolumeID] = n
		}
	}
	return
}

func (r *rangeManager) policyPlacementCost(before client.MapPatch, moving client.RangeEntry, target client.ID, destination volume.ID, retained ...map[volume.ID]uint64) (uint64, uint64, error) {
	byVolume := make(map[volume.ID]uint64)
	physical, _, count, err := r.placementCostTotals(before, moving, byVolume)
	if err != nil {
		return 0, 0, err
	}
	if len(retained) > 0 {
		for id, n := range byVolume {
			retained[0][id] = n
		}
	}
	return placementPolicyBudget(physical, count, target == r.node, destination, byVolume), count, nil
}

func placementPolicyBudget(physical, count uint64, localTarget bool, destination volume.ID, byVolume map[volume.ID]uint64) uint64 {
	// Reuse an existing local copy, but subtract its existing allocation only
	// after computing the source cost. Retained bytes are not copied again.
	if localTarget {
		var copied uint64
		for id, n := range byVolume {
			if id != destination {
				copied = addCapacity(copied, n)
			}
		}
		// A saturated sum minus one retained component must not erase other
		// known copied components.
		physical = max(copied, subtractCapacity(physical, byVolume[destination]))
	}
	// Budget target index/record growth without enumerating records. The source
	// aggregate already accounts for retry/abort history, so it is not scanned
	// again or charged once per object by a second pass.
	if physical > 0 {
		physical = addCapacity(addCapacity(physical, saturatingProduct(count, 256)), 64<<10)
	}
	return physical
}

func saturatingProduct(a, b uint64) uint64 {
	if b != 0 && a > math.MaxUint64/b {
		return math.MaxUint64
	}
	return a * b
}
