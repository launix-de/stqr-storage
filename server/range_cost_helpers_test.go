// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Cost is advisory scheduling information, never quota admission or proof that
// a destination can store the selected records. An unobserved child uses the
// known ancestor's mean hash density. The actual transfer still checks space
// and seeds exact counters from its existing enumeration before publication.
// Keep the ancestor record count as an upper bound for unknown children so an
// estimate cannot declare a nonempty range to be empty or indivisible.
func planningRangeCost(v rangeAccountingReader, scope volume.AccountingRange, reclaim bool) (uint64, uint64, error) {
	if !reclaim {
		physical, _, records, err := planningRangeEstimate(v, scope)
		return physical, records, err
	}
	if _, _, err := client.RangeEnd(client.ObjectID(scope.Start), scope.PrefixBits); err != nil {
		return 0, 0, err
	}
	view, known, err := planningRangeBasis(v, scope, false)
	if err != nil {
		return 0, 0, err
	}
	if !known {
		return 0, 0, volume.ErrAccountingNotReady
	}
	total := view.Totals
	records, err := costAdd(total.Ordinary.Records, total.Imported.Records)
	if err != nil {
		return 0, 0, err
	}
	var physical uint64
	for _, n := range []uint64{total.Ordinary.Payload, total.Ordinary.Metadata, total.Imported.Payload, total.Imported.Metadata} {
		physical, err = costAdd(physical, n)
		if err != nil {
			return 0, 0, err
		}
	}
	return planningFraction(physical, scope.PrefixBits-view.Scope.PrefixBits), records, nil
}

// Capacity, pressure and drain use the same cost path as policy and periodic
// placement. Existing range telemetry retains demand and growth histories; exact
// occupancy comes from maintained Volume aggregates, never another history.
func (r *rangeManager) rangeCosts(before client.MapPatch) (func(client.RangeEntry, *volume.ID) (uint64, uint64, error), func()) {
	measure := func(entry client.RangeEntry, onlyVolume *volume.ID) (uint64, uint64, error) {
		if err := validatePlanningRange(before, entry); err != nil {
			return 0, 0, err
		}
		if onlyVolume == nil {
			return r.policyPlacementCost(before, entry, client.ID{}, volume.ID{})
		}
		var physical, records uint64
		for _, v := range r.sourceVolumes(rangePlan{Before: before, Moving: before.Entries[0]}) {
			if v.Identity().VolumeID != *onlyVolume {
				continue
			}
			n, count, err := planningRangeCost(v, volume.AccountingRange{Bucket: volume.ID(before.Bucket), Start: volume.ObjectID(entry.Start), PrefixBits: entry.PrefixBits}, true)
			if err != nil {
				return 0, 0, err
			}
			physical = addCapacity(physical, n)
			records = addCapacity(records, count)
		}
		return physical, records, nil
	}
	return measure, func() {}
}
