// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type rangeAccountingReader interface {
	QueryAccountingRange(volume.AccountingRange) (volume.AccountingRangeTotals, bool, error)
	QueryAccountingRangeUsage(volume.AccountingRange, bool) (volume.BucketStorage, bool, error)
}

// Real volumes provide a bounded lookup that never runs exact complement
// proofs for an advisory estimate. Legacy lightweight readers retain fallback.
type rangeAccountingBasisReader interface {
	QueryAccountingRangeBasis(volume.AccountingRange) (volume.AccountingRangeView, bool, error)
}

func planningRangeBasis(v rangeAccountingReader, scope volume.AccountingRange, withUsage bool) (volume.AccountingRangeView, bool, error) {
	if fast, ok := v.(rangeAccountingBasisReader); ok {
		view, known, err := fast.QueryAccountingRangeBasis(scope)
		if err == nil && known && (view.Scope.Bucket != scope.Bucket || view.Scope.PrefixBits > scope.PrefixBits || accountingAncestor(scope, view.Scope.PrefixBits) != view.Scope) {
			return volume.AccountingRangeView{}, false, volume.ErrRange
		}
		return view, known, err
	}
	for n := int(scope.PrefixBits); n >= 0; n-- {
		parent := accountingAncestor(scope, uint16(n))
		total, known, err := v.QueryAccountingRange(parent)
		if err != nil {
			return volume.AccountingRangeView{}, false, err
		}
		if !known {
			continue
		}
		if !withUsage {
			return volume.AccountingRangeView{Scope: parent, Totals: total}, true, nil
		}
		usage, known, err := v.QueryAccountingRangeUsage(parent, false)
		if err != nil {
			return volume.AccountingRangeView{}, false, err
		}
		if known {
			return volume.AccountingRangeView{Scope: parent, Totals: total, Usage: usage}, true, nil
		}
	}
	return volume.AccountingRangeView{}, false, nil
}

func costAdd(a, b uint64) (uint64, error) {
	if b > ^uint64(0)-a {
		return 0, volume.ErrRange
	}
	return a + b, nil
}

func accountingAncestor(r volume.AccountingRange, bits uint16) volume.AccountingRange {
	r.PrefixBits = bits
	if bits < 256 {
		at := int(bits / 8)
		r.Start[at] &= byte(0xff << uint(8-bits%8))
		for i := at + 1; i < len(r.Start); i++ {
			r.Start[i] = 0
		}
	}
	return r
}

func planningFraction(n uint64, bits uint16) uint64 {
	if bits == 0 || n == 0 {
		return n
	}
	if bits >= 64 {
		return 1
	}
	q := n >> bits
	if n&((uint64(1)<<bits)-1) != 0 {
		q++
	}
	return q
}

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
			b, err := r.server.Bucket(volume.ID(before.Bucket))
			if err != nil {
				return 0, 0, err
			}
			return r.policyPlacementCost(before, entry, client.ID{}, volume.ID{}, bucketCodec(b.storageDescription().Policy))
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

func validatePlanningRange(before client.MapPatch, entry client.RangeEntry) error {
	if len(before.Entries) != 1 {
		return volume.ErrRange
	}
	parent := before.Entries[0]
	if _, _, err := client.RangeEnd(entry.Start, entry.PrefixBits); err != nil {
		return err
	}
	end, toEnd, err := client.RangeEnd(parent.Start, parent.PrefixBits)
	if err != nil || entry.PrefixBits < parent.PrefixBits || bytes.Compare(entry.Start[:], parent.Start[:]) < 0 || !toEnd && bytes.Compare(entry.Start[:], end[:]) >= 0 {
		return volume.ErrRange
	}
	return nil
}

// A single prefix query supplies policy, pressure and periodic estimates.
// Unknown children use a known ancestor only for scoring; its record count
// remains an upper bound so hash skew cannot manufacture an empty child.
func planningRangeEstimate(v rangeAccountingReader, scope volume.AccountingRange) (physical, logical, records uint64, err error) {
	if _, _, err = client.RangeEnd(client.ObjectID(scope.Start), scope.PrefixBits); err != nil {
		return
	}
	view, known, e := planningRangeBasis(v, scope, true)
	if e != nil {
		return 0, 0, 0, e
	}
	if !known {
		return 0, 0, 0, volume.ErrAccountingNotReady
	}
	records, e = costAdd(view.Totals.Ordinary.Records, view.Totals.Imported.Records)
	if e != nil {
		return 0, 0, 0, e
	}
	return planningFraction(view.Usage.Physical, scope.PrefixBits-view.Scope.PrefixBits), planningFraction(view.Usage.Logical, scope.PrefixBits-view.Scope.PrefixBits), records, nil
}
