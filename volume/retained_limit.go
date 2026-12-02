// SPDX-License-Identifier: GPL-3.0-only
package volume

// SetRetainedPageLimit changes this volume's bounded accepted-write RAM budget.
// A positive value counts PageSize pages. Zero restores the default. Lowering a
// budget never discards already accepted bytes or forces persistence: existing
// pages remain readable, and subsequent new retained pages backpressure until
// explicit Sync or normal reclamation makes room. Final direct payload pages
// do not count as retained RAM pages.
func (v *Volume) SetRetainedPageLimit(pages int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if pages <= 0 {
		pages = deferredPageLimit
	}
	v.retainedPageLimit = pages
	if v.deferred != nil {
		v.deferred.pageLimit = pages
		v.deferred.store.limit = pages
	}
	if v.stageStore != nil {
		v.stageStore.limit = pages
	}
	// An active fence is immutable; its owner's bound is not changed here.
}
func (v *Volume) retainedPagesLocked() int {
	if v.retainedPageLimit <= 0 {
		return deferredPageLimit
	}
	return v.retainedPageLimit
}
