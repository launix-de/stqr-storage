// SPDX-License-Identifier: GPL-3.0-only
package volume

import "fmt"

// TryUsageSnapshot reads maintained accounting only. It never waits for a
// publisher, initializes counters, or reprojects ownership. The caller supplies
// the same comparable ownership stamp used by SetOwnershipFilter. Unknown or
// contended accounting is retryable, never an empty volume.
func (v *Volume) TryUsageSnapshot(stamp any) (StorageSnapshot, error) {
	var snapshot StorageSnapshot
	err := v.tryUsage(stamp, func() { snapshot = v.storageSnapshot(v.accounting, v.owned, v.sb) })
	return snapshot, err
}

// TryOwnedBucket reads one maintained counter without building a snapshot
// for every bucket on the volume. The same ownership proof is required.
func (v *Volume) TryOwnedBucket(stamp any, id ID) (AccountingTotals, error) {
	var total AccountingTotals
	err := v.tryUsage(stamp, func() { total = publicAccounting(v.owned[id]) })
	return total, err
}

func (v *Volume) tryUsage(stamp any, read func()) error {
	if !v.mu.TryRLock() {
		return ErrBusy
	}
	defer v.mu.RUnlock()
	if !v.accountMu.TryLock() {
		return ErrBusy
	}
	defer v.accountMu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if !v.AccountingReady() || v.accounting == nil || v.owned == nil || !v.usageOwnershipMatches(stamp) {
		return v.accountingReadinessError(stamp)
	}
	read()
	return nil
}

// TryRefreshGuaranteedReserve updates the volatile reserve from an exact
// maintained snapshot under the same lock as publication. Foreground admission
// must not queue for this maintenance while holding a node-wide lock.
func (v *Volume) TryRefreshGuaranteedReserve(stamp any, reserve func([]BucketStorage) uint64) error {
	if !v.mu.TryLock() {
		return ErrBusy
	}
	defer v.mu.Unlock()
	if !v.accountMu.TryLock() {
		return ErrBusy
	}
	defer v.accountMu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if !v.AccountingReady() || v.accounting == nil || v.owned == nil || !v.usageOwnershipMatches(stamp) {
		return v.accountingReadinessError(stamp)
	}
	n := reserve(v.usage(v.accounting, v.sb))
	if !v.reserveFitsLocked(n, v.inFlightReserved) {
		return ErrFull
	}
	v.guaranteed = n
	return nil
}

func (v *Volume) usageOwnershipMatches(stamp any) bool {
	if v.ownerStamp == stamp {
		return true
	}
	if delta, ok := stamp.(OwnershipDelta); ok {
		changed, known := delta.ChangedOwnershipBuckets(v.ownerStamp)
		return known && len(changed) == 0
	}
	return false
}

// TryCapacityStats is a nonblocking, IO-free capacity/state observation. An
// unavailable volume is reported as unknown rather than omitted from the pool.
func (v *Volume) TryCapacityStats() (Stats, State, error) {
	if !v.mu.TryRLock() {
		return Stats{}, 0, ErrBusy
	}
	defer v.mu.RUnlock()
	if err := v.check(false); err != nil {
		return Stats{}, 0, err
	}
	s := v.sb
	pending := v.nativeReserve.snapshot()
	return Stats{IO: v.ioStatsLocked(), Identity: s.Identity, Generation: s.Generation, Objects: s.Objects, LogicalBytes: s.LogicalBytes, CapacityPhysical: s.Identity.Size, AllocatedPhysical: s.MetadataBytes + s.PayloadBytes, MetadataPhysical: s.MetadataBytes, DataPhysical: s.PayloadBytes, ArenaUnusedPhysical: s.ArenaUnused, OperatingReservePhysical: scratchPages*PageSize + v.writebackReservePhysicalLocked(), GuaranteedRemainingPhysical: v.guaranteed, InFlightReservedPhysical: v.inFlightReserved + pending.uncovered(v.guaranteed, v.inFlightReserved), AdmissionFreePhysical: v.admissionFreeWithPendingLocked(pending)}, v.state, nil
}

// Reports only readiness dimensions, never bucket names, users or stamp data.
func (v *Volume) accountingReadinessError(stamp any) error {
	return fmt.Errorf("%w (ready=%t aggregate=%t owned=%t ownership=%t)", ErrAccountingNotReady, v.AccountingReady(), v.accounting != nil, v.owned != nil, v.usageOwnershipMatches(stamp))
}
