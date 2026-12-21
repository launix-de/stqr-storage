// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/volume"
)

func accountingPrefix(p rangePlan) volume.AccountingRange {
	return volume.AccountingRange{Bucket: volume.ID(p.Before.Bucket), Start: volume.ObjectID(p.Moving.Start), PrefixBits: p.Moving.PrefixBits}
}

type rangeAccountingSeed struct {
	token  volume.AccountingRangeToken
	totals volume.AccountingRangeTotals
	needed bool
}

// The active transfer is already in the immutable accounting partition. The
// observation protects the baseline while the selected transfer
// collects it; releasing it does not remove the still-active scope.
func observeRangeAccounting(v *volume.Volume, p rangePlan, source bool) (*rangeAccountingSeed, error) {
	token, err := v.ObserveAccountingRange(accountingPrefix(p))
	if err != nil {
		return nil, err
	}
	state := &rangeAccountingSeed{token: token}
	totals, known, err := v.QueryAccountingRange(token.Range)
	if err != nil {
		v.ReleaseAccountingRange(token)
		return nil, err
	}
	if known {
		state.totals = totals
		return state, nil
	}
	if !source {
		v.ReleaseAccountingRange(token)
		return nil, fail(503, "incoming range accounting is not yet established")
	}
	parent := p.Before.Entries[0]
	totals, known, err = v.QueryAccountingRange(volume.AccountingRange{Bucket: token.Range.Bucket, Start: volume.ObjectID(parent.Start), PrefixBits: parent.PrefixBits})
	if err != nil {
		v.ReleaseAccountingRange(token)
		return nil, err
	}
	if !known {
		// An exact zero terminal-record count for the whole bucket is also
		// a proof for this child, even when an earlier split left its current
		// parent unmeasured. No other parent count is inferred from the root.
		totals, known, err = v.QueryAccountingRange(volume.AccountingRange{Bucket: token.Range.Bucket})
		if err != nil {
			v.ReleaseAccountingRange(token)
			return nil, err
		}
	}
	// The object/request snapshot does not enumerate terminal replica metadata.
	// Only an exact zero in the registered parent proves it contributes nothing
	// to this child. Never replace already-known child counts with a partial sum.
	if !known || totals.Ordinary.ReplicaRecords != 0 || totals.Imported.ReplicaRecords != 0 {
		v.ReleaseAccountingRange(token)
		return nil, fail(503, "range accounting awaits existing replica metadata coverage")
	}
	state.needed = true
	return state, nil
}

func (s *rangeAccountingSeed) add(record volume.AccountingRecord) {
	if !s.needed {
		return
	}
	t := &s.totals.Ordinary
	if record.Imported {
		t = &s.totals.Imported
	}
	t.Logical += record.Totals.Logical
	t.Payload += record.Totals.Payload
	t.Metadata += record.Totals.Metadata
	t.Records += record.Totals.Records
	t.Objects += record.Totals.Objects
	t.ReplicaRecords += record.Totals.ReplicaRecords
}

// Ownership must never be published first and only then discover that its
// exact quota predicate is unknown. This applies to logical/unlimited buckets
// and no-copy replica transitions too, not just physical-quota handoffs.
// Caller holds node opMu, but never r.mu or a volume handle.
func (r *rangeManager) checkAccountingActivation(p rangePlan) error {
	for _, v := range r.server.quotaVolumes() {
		stamp := r.server.quotaOwnership(v)
		if stamp.standalone {
			continue
		}
		var changes []volume.AccountingOwnershipChange
		for _, after := range p.After.Entries {
			k := volume.Key{Bucket: volume.ID(p.Before.Bucket), Object: volume.ObjectID(after.Start)}
			before := p.Before.Entries[0]
			c := volume.AccountingOwnershipChange{Range: volume.AccountingRange{Bucket: k.Bucket, Start: k.Object, PrefixBits: after.PrefixBits}, BeforeOrdinary: stamp.includesEntry(k, false, before), BeforeImported: stamp.includesEntry(k, true, before), AfterOrdinary: stamp.includesEntry(k, false, after), AfterImported: stamp.includesEntry(k, true, after)}
			if c.BeforeOrdinary == c.AfterOrdinary && c.BeforeImported == c.AfterImported {
				continue
			}
			changes = appendAccountingChange(changes, c)
		}
		for _, change := range changes {
			if _, known, err := v.QueryAccountingRange(change.Range); err != nil {
				return err
			} else if !known {
				return fail(503, "ownership activation awaits exact range accounting")
			}
		}
	}
	return nil
}

func appendAccountingChange(out []volume.AccountingOwnershipChange, c volume.AccountingOwnershipChange) []volume.AccountingOwnershipChange {
	out = append(out, c)
	for len(out) > 1 {
		a, b := out[len(out)-2], out[len(out)-1]
		if a.Range.Bucket != b.Range.Bucket || a.Range.PrefixBits == 0 || a.Range.PrefixBits != b.Range.PrefixBits || a.BeforeOrdinary != b.BeforeOrdinary || a.BeforeImported != b.BeforeImported || a.AfterOrdinary != b.AfterOrdinary || a.AfterImported != b.AfterImported {
			break
		}
		bit := a.Range.PrefixBits - 1
		right := a.Range.Start
		mask := byte(1 << (7 - bit%8))
		if right[bit/8]&mask != 0 {
			break
		}
		right[bit/8] |= mask
		if right != b.Range.Start {
			break
		}
		a.Range.PrefixBits--
		out = append(out[:len(out)-2], a)
	}
	return out
}

func (p rangePlan) inventoryPage(store *volume.Volume, seed *rangeAccountingSeed, after *volume.ObjectID) ([]volume.ObjectRecord, error) {
	h, err := store.Open(false)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	rows, err := p.scanObjects(h, after, 32)
	if err == nil && seed != nil && seed.needed {
		for _, row := range rows {
			accounting, e := h.AccountingForObject(row.Key)
			if e != nil {
				return nil, e
			}
			seed.add(accounting)
		}
	}
	return rows, err
}
