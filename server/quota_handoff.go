// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (r *rangeManager) physicalFootprint(p rangePlan) (uint64, error) {
	if p.ReplicaAdd || p.ReplicaRemove || p.ReplicaPromote || p.ReplicaRelocate {
		return 0, nil
	}
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return 0, err
	}
	if quotaPolicy(b.storageDescription()).Limits.Accounting != "physical" || quotaPolicy(b.storageDescription()).Limits.Unlimited || p.Source == p.Target {
		return 0, nil
	}
	var n uint64
	for _, v := range r.sourceVolumes(p) {
		if err := r.server.refreshQuotaOwnership(v); err != nil {
			return 0, err
		}
		debit, known, err := v.QueryAccountingRangeDebit(accountingPrefix(p))
		if err != nil {
			return 0, err
		}
		if !known {
			return 0, fail(503, "physical handoff accounting is not yet established")
		}
		n = addCapacity(n, debit)
	}
	return n, nil
}

// The incoming copy is fenced operating space until COMMIT. Before READY, its
// future owner must cover all current physical usage with existing credits plus
// exactly the source debit carried in BOTH durable READYs. Layout
// expansion can require additional ordinary credit transfers, never new quota.
func (r *rangeManager) checkPhysicalActivation(t *rangeTxn, transferred uint64) error {
	s := r.server
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return r.checkPhysicalActivationLocked(t, transferred)
}
func (r *rangeManager) checkPhysicalActivationLocked(t *rangeTxn, transferred uint64) error {
	s := r.server
	b, err := s.Bucket(volume.ID(t.plan.Before.Bucket))
	if err != nil {
		return err
	}
	p := quotaPolicy(b.storageDescription())
	if p.Limits.Unlimited || p.Limits.Accounting != "physical" {
		return nil
	}
	allowance, err := s.quotaAllowance(t.plan.Before.Bucket)
	if err != nil {
		return err
	}
	used, err := b.physicalUsage()
	if err != nil {
		return err
	}
	store, err := r.destination(t.plan)
	if err != nil {
		return err
	}
	incomingRow, known, err := store.QueryAccountingRangeUsage(accountingPrefix(t.plan), false)
	if err != nil {
		return err
	}
	if !known {
		return fail(503, "incoming physical accounting is not yet established")
	}
	incoming := incomingRow.Physical
	if t.plan.Source == t.plan.Target || t.plan.ReplicaRelocate {
		retired := volume.ID{}
		if t.plan.ReplicaRelocate {
			for _, loc := range t.plan.Before.Entries[0].Locations {
				if loc.Node == t.plan.Target {
					retired = volume.ID(loc.Volume)
				}
			}
		}
		used = 0
		for _, v := range s.quotaVolumes() {
			h, err := v.Open(false)
			if err != nil {
				return err
			}
			all, err := h.OwnedStorageUsage()
			h.Close()
			if err != nil {
				return err
			}
			retained := storagePhysical(all, b.ID())
			if retired == (volume.ID{}) || v.Identity().VolumeID == retired {
				debit, known, err := v.QueryAccountingRangeDebit(accountingPrefix(t.plan))
				if err != nil {
					return err
				}
				if !known {
					return fail(503, "retained physical accounting is not yet established")
				}
				retained = subtractCapacity(retained, debit)
			}
			used = addCapacity(used, retained)
		}
	}
	used = addCapacity(used, incoming)
	limit := addCapacity(allowance, transferred)
	if limit > p.Limits.Absolute {
		return volume.ErrFull
	}
	if used > limit {
		if subtractCapacity(used, transferred) > p.Limits.Absolute {
			return volume.ErrFull
		}
		if s.quotas.requestActivation(b.ID(), volume.ObjectID(t.plan.Before.Begin), subtractCapacity(used, transferred)) {
			return fail(503, "waiting for physical handoff growth credits")
		}
		return volume.ErrFull
	}
	return nil
}

func (r *rangeManager) checkPhysicalSourceLocked(t *rangeTxn, transferred uint64) error {
	if t.plan.ReplicaAdd || t.plan.ReplicaRemove || t.plan.ReplicaPromote || t.plan.ReplicaRelocate {
		return nil
	}
	b, err := r.server.Bucket(volume.ID(t.plan.Before.Bucket))
	if err != nil {
		return err
	}
	p := quotaPolicy(b.storageDescription())
	if p.Limits.Unlimited || p.Limits.Accounting != "physical" || t.plan.Source == t.plan.Target {
		return nil
	}
	used, err := b.physicalUsage()
	if err != nil {
		return err
	}
	released, err := r.physicalFootprint(t.plan)
	if err != nil {
		return err
	}
	retained := subtractCapacity(used, released)
	allowance, err := r.server.quotaAllowance(t.plan.Before.Bucket)
	if err != nil {
		return err
	}
	required := addCapacity(retained, transferred)
	if required > allowance {
		if r.server.quotas.requestActivation(b.ID(), volume.ObjectID(t.plan.Before.Begin), required) {
			return fail(503, "waiting for physical source handoff credits")
		}
		return volume.ErrFull
	}
	return nil
}

// A promotion retains the replica bytes, so it has no import pages. Resolve
// just the selected interval through the same metadata view as COW listing.
// Include the first key (the listing cursor is exclusive) and stop at end.
func (r *rangeManager) inheritedPrefixUsage(ctx context.Context, p rangePlan, b *Bucket) (uint64, error) {
	if p.Moving.PrefixBits == 0 {
		return b.observedCOWLogicalUsage()
	}
	g, err := r.server.cowTopology()
	if err != nil {
		return 0, err
	}
	start := volume.ObjectID(p.Moving.Start)
	var after *volume.ObjectID
	if start != (volume.ObjectID{}) {
		for i := len(start) - 1; i >= 0; i-- {
			start[i]--
			if start[i] != 255 {
				break
			}
		}
		after = &start
	}
	end, _, err := client.RangeEnd(p.Moving.Start, p.Moving.PrefixBits)
	if err != nil {
		return 0, err
	}
	var used uint64
	for {
		rows, next, more, err := r.server.cowTopologyPage(ctx, b.ID(), after, 128, false, g, r.server.placement.Load(), volume.ObjectID(end))
		if err != nil {
			return 0, err
		}
		for _, row := range rows {
			used, err = costAdd(used, row.Info.Length)
			if err != nil {
				return 0, err
			}
		}
		if !more {
			return used, nil
		}
		after = &next
	}
}

func (r *rangeManager) sourcePrefixUsage(p rangePlan) (uint64, error) {
	var used uint64
	var err error
	stores := r.sourceVolumes(p)
	if len(stores) == 0 {
		return 0, errControlConflict
	}
	for _, store := range stores {
		usage, known, e := store.QueryAccountingRangeUsage(accountingPrefix(p), true)
		if e != nil {
			return 0, e
		}
		if !known {
			return 0, fail(503, "handoff usage unavailable")
		}
		used, err = costAdd(used, usage.Logical)
		if err != nil {
			return 0, err
		}
	}
	return used, nil
}
