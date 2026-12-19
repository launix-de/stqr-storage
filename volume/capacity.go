// SPDX-License-Identifier: GPL-3.0-only
package volume

// AdmissionFreePhysical returns current unreserved physical capacity without
// collecting identity, object or I/O statistics. Like Stats it is advisory:
// actual mutations recheck admission under the exclusive volume operation lock.
func (v *Volume) AdmissionFreePhysical() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.admissionFreePhysicalLocked()
}

// ImportReservedPhysical returns only the control protocol's outstanding import
// reserve. Stats.InFlightReservedPhysical additionally includes private payload
// claims, which must not be reinstalled or debited as a range import budget.
func (v *Volume) ImportReservedPhysical() uint64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.inFlightReserved
}

func (v *Volume) admissionFreePhysicalLocked() uint64 {
	return v.admissionFreeWithPendingLocked(v.nativeReserve.snapshot())
}
func (v *Volume) admissionFreeWithPendingLocked(pending nativeReserveSnapshot) uint64 {
	free := v.unclaimedAdmissionFreePhysicalLocked()
	return free - min(free, pending.uncovered(v.guaranteed, v.inFlightReserved))
}

// Native claims use this baseline; their book subtracts outstanding claims
// atomically while classifying their funding. External observers use the
// projection above, which also includes those pending claims.
func (v *Volume) unclaimedAdmissionFreePhysicalLocked() uint64 {
	free := v.sb.FreeBytes
	extra := v.writebackReservePhysicalLocked()
	if extra >= free {
		return 0
	}
	free -= extra
	if free > v.guaranteed && free-v.guaranteed > v.inFlightReserved {
		return free - v.guaranteed - v.inFlightReserved
	}
	return 0
}

// The fixed scratch is already absent from sb.FreeBytes. Additional active WAL
// arenas remain in its free tree but cannot be admitted to another writer.
func journalExtraPhysical(r allocation) uint64 {
	start, end := max(r.off, uint64(4*PageSize)), min(r.off+r.n, treeStart)
	inside := uint64(0)
	if end > start {
		inside = end - start
	}
	return r.n - inside
}
func (v *Volume) writebackReservePhysicalLocked() uint64 {
	var total uint64
	if v.deferred != nil {
		total += journalExtraPhysical(v.deferred.journal)
	}
	if v.fence != nil {
		for _, r := range v.fence.reserved {
			total += journalExtraPhysical(r)
		}
	}
	return total
}
func (v *Volume) fenceReservePhysicalLocked() uint64 {
	var total uint64
	if v.fence != nil {
		for _, r := range v.fence.reserved {
			total += journalExtraPhysical(r)
		}
	}
	return total
}

// Installing a public reserve cannot spend an already admitted private claim.
// A smaller reserve is legal: still-live protected claims retain their bytes as
// uncovered private reservations until publication/abort releases the lease.
func (v *Volume) reserveFitsLocked(guarantee, flight uint64) bool {
	free := v.sb.FreeBytes - min(v.sb.FreeBytes, v.writebackReservePhysicalLocked())
	pending := v.nativeReserve.snapshot()
	for _, n := range []uint64{pending.common, max(guarantee, pending.guaranteed), max(flight, pending.inFlight)} {
		if n > free {
			return false
		}
		free -= n
	}
	return true
}

// OnLowSpace signals a downward crossing at publication. The callback runs
// under the writer lock and must only signal, never wait or access the volume.
func (v *Volume) OnLowSpace(threshold uint64, notify func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.lowSpaceThreshold, v.lowSpace = threshold, notify
	if notify != nil && v.unclaimedAdmissionFreePhysicalLocked() < threshold {
		notify()
	}
}
