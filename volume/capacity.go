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
func (v *Volume) admissionFreePhysicalLocked() uint64 {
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
