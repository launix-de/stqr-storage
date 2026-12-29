// SPDX-License-Identifier: GPL-3.0-only
package volume

import "sync"

// A fence owns immutable pages until their physical checkpoint completes. The
// live volume already publishes these bytes; later buffered writes overlay them.
// Only durability waiters wait for I/O. No disk format or object version is added.
type writeFence struct {
	nextRead *publishedRead
	root     *immutablePages

	group    *deferredGroup
	image    *transaction
	reserved []allocation
}

func (f *writeFence) page(off uint64) ([]byte, bool, error) {
	if f.group != nil {
		return f.group.store.get(off)
	}
	if f.image == nil {
		return nil, false, nil
	}
	if b, ok := f.image.pages[off]; ok {
		return b, true, nil
	}
	if _, ok := f.image.spilled[off]; ok {
		b, err := f.image.page(off)
		return b, true, err
	}
	return nil, false, nil
}

// Maintenance reservations survive overlapping callers while physical I/O
// releases mu. Every caller owns one reservation and releases it under mu,
// including panic exits. Admission waits for the last owner, not an old snapshot.
func (v *Volume) beginMaintenance() {
	if v.prepareCond == nil {
		v.prepareCond = sync.NewCond(&v.mu)
	}
	v.maintenance++
}

func (v *Volume) endMaintenance() {
	v.maintenance--
	if v.maintenance == 0 {
		v.prepareCond.Broadcast()
	}
}

// Keep the generic builder's reservation limited to its prerequisite drain.
func (v *Volume) drainMaintenance() error {
	v.beginMaintenance()
	defer v.endMaintenance()
	return v.flushDeferred()
}

// checkBuffered permits bounded mutations while a physical fence is running.
// Other maintenance/publication paths still use check(true) and wait before
// building their changes, rather than constructing a stale allocator image.
func (v *Volume) checkBuffered() error {
	if !v.AccountingReady() {
		return ErrAccountingNotReady
	}
	if v.maintenance != 0 {
		return ErrBusy
	}
	if v.checkpointing && v.fence != nil {
		if err := v.check(false); err != nil {
			return err
		}
		if v.sb.Moving {
			return ErrBusy
		}
		if v.state == Draining {
			return ErrDraining
		}
		return nil
	}
	return v.check(true)
}

// The caller owns v.mu exclusively. The callback only touches its private I/O
// view and immutable pages. Concurrent accepted writes never modify that view,
// its WAL, or its page images. Failure fences the complete live instance.
func (v *Volume) runFence(f *writeFence, ioView *Volume, run func() error) (err error) {
	if v.prepareCond == nil {
		v.prepareCond = sync.NewCond(&v.mu)
	}
	// Freeze derived counters before physical I/O releases the metadata lock.
	// Concurrent accepted writes publish a later cut; they must never leak into
	// the sidecar for this checkpoint. Encoding/cache failures are advisory.
	cacheGeneration := v.sb.Generation
	cachePath, cacheData, _ := v.encodeAccountingCheckpointCacheLocked()
	if f.group != nil {
		f.root = pageRetain(f.group.store.root)
	}
	if f.image != nil {
		for _, guard := range f.image.pageGuards {
			guard.Close()
		}
		f.image.pageGuards = nil
	}
	if f.image != nil && f.image.pageGuard != nil {
		f.image.pageGuard.Close()
		f.image.pageGuard = nil
	}
	v.fence, v.checkpointing = f, true
	ownGuard := v.operationGuard
	ownMetadata := v.metadataLease
	v.metadataLease = nil
	v.operationGuard = nil
	completed := false
	pinCut := v.readPins.cut()
	var physicalWrites []allocation
	if f.group != nil {
		walkExtents(f.group.store.root, 0, ^uint64(0), func(ext *immutablePages) error {
			if ext.page != nil {
				physicalWrites = append(physicalWrites, allocation{ext.off, uint64(len(ext.page)), false})
			}
			return nil
		})
	} else if f.image != nil {
		for off := range f.image.pages {
			physicalWrites = append(physicalWrites, allocation{off, PageSize, false})
		}
		for off := range f.image.spilled {
			physicalWrites = append(physicalWrites, allocation{off, PageSize, false})
		}
	}
	// These pages still belong to the outgoing checkpoint even when the new
	// free tree already considers their old objects retired. A concurrent native
	// reservation must not write them until the fence has applied its image.
	f.reserved = mergeAllocations(append(f.reserved, physicalWrites...))
	cut := uint64(0)
	if current := v.publishedRead.Load(); current != nil {
		cut = current.epoch
	}
	oldLookups := v.lookupEpochs.before(cut)
	v.mu.Unlock()
	defer func() {
		v.mu.Lock()
		v.operationGuard = ownGuard
		v.metadataLease = ownMetadata
		if f.group != nil {
			f.group.store.close()
		}
		pageRelease(f.root)
		f.root = nil
		v.fence, v.checkpointing = nil, false
		if !completed {
			v.invalidateKeyMembership()
			v.failed = ErrRecovery
		} else if err != nil {
			v.invalidateKeyMembership()
			v.failed = ioView.failed
			if v.failed == nil {
				v.failed = err
			}
		} else {
			v.durableGeneration = max(v.durableGeneration, ioView.durableGeneration)
		}
		v.publishRead(f.nextRead)
		f.nextRead = nil
		v.prepareCond.Broadcast()
	}()
	for _, done := range oldLookups {
		<-done
	}
	changed, compareErr := v.changedPinnedWrites(pinCut, f.root, physicalWrites)
	if compareErr != nil {
		err = compareErr
		completed = true
		return err
	}
	v.readPins.waitOverlaps(pinCut, changed)
	err = run()
	completed = true
	if err == nil && ioView.durableGeneration >= cacheGeneration {
		// The canonical checkpoint is confirmed already. Sidecar filesystem work
		// stays outside v.mu, performs no fsync, and cannot fail the user's ACK.
		// Keeping checkpointing set serializes this publication with later cuts.
		_ = writeAccountingCache(cachePath, cacheData)
	}
	return err
}

// Opening a handle does not itself publish anything. Operation-specific checks
// decide whether to buffer a write or wait for the current physical fence.
func (v *Volume) checkHandle(write bool) error {
	if write && v.checkpointing && v.fence != nil {
		return v.checkBuffered()
	}
	return v.check(write)
}

// TryOpenBuffered is foreground admission for bounded buffered mutations. Idle
// maintenance must retain TryOpen, which never enters a running checkpoint.
func (v *Volume) TryOpenBuffered() (h *Handle, acquired bool, err error) {
	if !v.AccountingReady() {
		return nil, false, ErrAccountingNotReady
	}
	// Opening a capability neither changes the allocator nor reserves a
	// publication slot. The actual mutation revalidates under the write lock.
	if !v.mu.TryRLock() {
		return nil, false, nil
	}
	if v.checkpointing && v.fence == nil {
		v.mu.RUnlock()
		return nil, false, nil
	}
	err = v.checkBuffered()
	v.mu.RUnlock()
	if err != nil {
		if err == ErrBusy {
			err = &AdmissionBusyError{volume: v}
		}
		return nil, false, err
	}
	h = v.newHandle(true)
	h.lease.try = true
	return h, true, nil
}

func (v *Volume) checkpointLockedThrough(generation uint64) error {
	for generation > v.durableGeneration {
		for v.checkpointing && generation > v.durableGeneration {
			v.prepareCond.Wait()
		}
		if generation <= v.durableGeneration {
			return nil
		}
		if err := v.check(false); err != nil {
			return err
		}
		if err := v.flushDeferred(); err != nil {
			return err
		}
	}
	return nil
}

// Metadata remains available while management waits for borrowed mappings.
// A maintenance/closing owner excludes new pins before using this barrier.
func (v *Volume) waitReadPinsLocked() {
	cut := v.readPins.cut()
	payloadCut := v.payloads.cut()
	v.mu.Unlock()
	v.readPins.wait(cut)
	v.payloads.wait(payloadCut)
	v.mu.Lock()
}

// prepareFenceRoot charges and freezes every private image before its metadata
// cut can become visible. Failure cannot publish a partially budgeted state.
func (v *Volume) prepareFenceRoot(f *writeFence) error {
	if f.nextRead == nil {
		var err error
		f.nextRead, err = v.newPublishedRead()
		if err != nil {
			return err
		}
	}
	if f.image == nil {
		return nil
	}
	install := func(off uint64, page []byte) error {
		var owner *retainedPage
		if f.image.acceptedPages != nil {
			if node := pageLookupNode(f.image.acceptedPages.root, off); node != nil && len(node.page) > 0 && &node.slice(off)[0] == &page[0] {
				owner = node.owner
			}
		}
		return updateWorkingPage(&f.root, off, page, dirtyProtected, owner, v.memoryBudget.Load())
	}
	for off, page := range f.image.pages {
		if err := install(off, page); err != nil {
			pageRelease(f.root)
			f.root = nil
			f.nextRead.release()
			f.nextRead = nil
			return err
		}
	}
	for off := range f.image.spilled {
		page, err := f.image.page(off)
		if err == nil {
			err = install(off, page)
		}
		if err != nil {
			pageRelease(f.root)
			f.root = nil
			f.nextRead.release()
			f.nextRead = nil
			return err
		}
	}
	return nil
}
