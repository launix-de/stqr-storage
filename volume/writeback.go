// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"crypto/sha256"
	"io"
)

// WritebackFact describes a fully authenticated, unconfirmed native cut. It is
// NOT a durability receipt. Node restart reconciliation must independently bind
// this exact fact to its issuance domain; generations are not coverage proofs.
type WritebackFact struct {
	VolumeID, CutToken                          ID
	AcceptedGeneration, BaseCanonicalGeneration uint64
	BaseCanonicalFingerprint, PayloadSHA        [32]byte
	Complete                                    bool
}

// RestoredWritebackFact returns only an optional cut validated completely by Open.
// A missing, stale or torn optional cut is an ordinary canonical-cache miss.
func (v *Volume) RestoredWritebackFact() (WritebackFact, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.restoredWriteback, v.restoredWriteback.Complete
}

const writebackMagic = "STQRWBK2"

func (v *Volume) writeOptionalWriteback(token ID) (WritebackFact, error) {
	var fact WritebackFact
	if v.failed != nil {
		// A previously failed checkpoint cannot produce optional coverage. Close
		// still releases the backend; it does not repeat a failed mutation.
		return fact, nil
	}
	if v.deferred == nil && token == (ID{}) {
		return fact, nil
	}
	if v.sb.Identity.Class == RAM || v.sb.Identity.Class == RAMCache {
		return fact, nil
	}
	base, err := loadSuperblocks(v.dev)
	if err != nil {
		return fact, err
	}
	if base.Generation != v.durableGeneration || base.Identity != v.sb.Identity {
		return fact, ErrCorrupt
	}
	baseline, err := base.MarshalBinary()
	if err != nil {
		return fact, err
	}
	header, err := v.sb.MarshalBinary()
	if err != nil {
		return fact, err
	}
	// Capture maintained aggregate facts, never a metadata/object census. A missing
	// accounting cache stays unknown; it cannot be replaced with invented zeros.
	_, accounts, err := v.encodeAccountingCheckpointCacheLocked()
	if err != nil {
		return fact, err
	}
	if err = v.beginDeferred(); err != nil {
		return fact, err
	}
	g := v.deferred
	var protected, free uint64
	if err = g.store.eachSorted(func(_ uint64, flag byte, _ []byte) error {
		switch flag {
		case dirtyFree, dirtyDirect:
			free++
		case 2:
			protected++
		default:
			return ErrCorrupt
		}
		return nil
	}); err != nil {
		return fact, err
	}
	// Free payload needs only an address+digest, not another full payload copy.
	// Arithmetic is bounded by the actual device before allocating/spooling.
	if protected > v.limit/PageSize || free > v.limit/PageSize {
		return fact, ErrCorrupt
	}
	length := uint64(PageSize+24) + protected*(PageSize+8) + free*40 + uint64(len(accounts))
	if length > v.limit*2 {
		return fact, ErrWritebackPressure
	}
	t := v.transaction()
	err = g.reserveRedoBytes(t, length)
	t.close()
	if err != nil {
		return fact, err
	}
	// Retired baseline-free pages may still have advisory direct-page entries.
	// A later journal can reclaim them: never witness bytes overwritten by the
	// witness itself. The chosen journal is free in the current and durable cuts.
	free = 0
	if err = g.store.eachSorted(func(off uint64, flag byte, _ []byte) error {
		if overlap(allocation{off, PageSize, false}, g.journal) {
			if flag == dirtyProtected {
				return ErrCorrupt
			}
			return nil
		}
		if flag == dirtyFree || flag == dirtyDirect {
			free++
		}
		return nil
	}); err != nil {
		return fact, err
	}
	length = uint64(PageSize+24) + protected*(PageSize+8) + free*40 + uint64(len(accounts))
	scratch, err := v.reserveControl(PageSize * 2)
	if err != nil {
		return fact, err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	payload := &journalStreamWriter{v: v, start: g.journal.off, length: length}
	digest := sha256.New()
	writer := io.MultiWriter(payload, digest)
	if _, err = writer.Write(header); err != nil {
		return fact, err
	}
	var numbers [24]byte
	diskOrder.PutUint64(numbers[:], protected)
	diskOrder.PutUint64(numbers[8:], free)
	diskOrder.PutUint64(numbers[16:], uint64(len(accounts)))
	if _, err = writer.Write(numbers[:]); err != nil {
		return fact, err
	}
	var address [8]byte
	if err = g.store.eachSorted(func(off uint64, flag byte, page []byte) error {
		if flag != 2 {
			return nil
		}
		diskOrder.PutUint64(address[:], off)
		if _, e := writer.Write(address[:]); e != nil {
			return e
		}
		_, e := writer.Write(page)
		return e
	}); err != nil {
		return fact, err
	}
	if err = g.store.eachSorted(func(off uint64, flag byte, page []byte) error {
		if flag != dirtyFree && flag != dirtyDirect {
			return nil
		}
		if overlap(allocation{off, PageSize, false}, g.journal) {
			return nil
		}
		n := min(uint64(PageSize), v.limit-off)
		if flag == dirtyDirect {
			// Already in place: witness the device bytes the cut references.
			page = make([]byte, PageSize)
			if e := readFullAt(v.dev, page[:n], off); e != nil {
				return e
			}
		} else if e := v.rawWrite(page[:n], off); e != nil {
			return e
		}
		diskOrder.PutUint64(address[:], off)
		sum := sha256.Sum256(page[:n])
		if _, e := writer.Write(address[:]); e != nil {
			return e
		}
		_, e := writer.Write(sum[:])
		return e
	}); err != nil {
		return fact, err
	}
	if _, err = writer.Write(accounts); err != nil {
		return fact, err
	}
	if err = payload.finish(); err != nil {
		return fact, err
	}
	fact = WritebackFact{VolumeID: base.Identity.VolumeID, CutToken: token, AcceptedGeneration: v.sb.Generation, BaseCanonicalGeneration: base.Generation, BaseCanonicalFingerprint: sha256.Sum256(baseline), Complete: true}
	copy(fact.PayloadSHA[:], digest.Sum(nil))
	anchor := make([]byte, PageSize)
	copy(anchor, writebackMagic)
	diskOrder.PutUint64(anchor[8:], fact.AcceptedGeneration)
	diskOrder.PutUint64(anchor[16:], g.journal.off)
	diskOrder.PutUint64(anchor[24:], length)
	copy(anchor[32:64], fact.PayloadSHA[:])
	copy(anchor[64:80], fact.VolumeID[:])
	diskOrder.PutUint64(anchor[80:], fact.BaseCanonicalGeneration)
	copy(anchor[88:120], fact.BaseCanonicalFingerprint[:])
	copy(anchor[120:136], token[:])
	diskOrder.PutUint64(anchor[136:], g.journal.n)
	diskOrder.PutUint32(anchor[PageSize-4:], checksum(anchor[:PageSize-4]))
	// No fence here. Reordering/torn publication is detected on Open; canonical
	// pages remain untouched even when the optional anchor reaches disk first.
	if err = v.rawWrite(anchor, uint64(2+int(v.sb.Generation%2))*PageSize); err != nil {
		return WritebackFact{}, err
	}
	return fact, nil
}

func (v *Volume) restoreOptionalWriteback() {
	if v.sb.Identity.Class == RAM || v.sb.Identity.Class == RAMCache {
		return
	}
	// Optional recovery must never turn a read error into a startup blocker.
	// Existing strict recoverWAL already ran independently before this function.
	var candidates [][]byte
	for slot := 2; slot < 4; slot++ {
		b := make([]byte, PageSize)
		if readFullAt(v.dev, b, uint64(slot*PageSize)) == nil && string(b[:8]) == writebackMagic && checksum(b[:PageSize-4]) == diskOrder.Uint32(b[PageSize-4:]) {
			candidates = append(candidates, b)
		}
	}
	if len(candidates) == 2 && diskOrder.Uint64(candidates[0][8:]) < diskOrder.Uint64(candidates[1][8:]) {
		candidates[0], candidates[1] = candidates[1], candidates[0]
	}
	for _, b := range candidates {
		if v.restoreOptionalCandidate(b) == nil {
			return
		}
	}
}

func (v *Volume) restoreOptionalCandidate(anchor []byte) (err error) {
	baseline, err := v.sb.MarshalBinary()
	if err != nil {
		return err
	}
	baseHash := sha256.Sum256(baseline)
	if !bytes.Equal(anchor[64:80], v.sb.Identity.VolumeID[:]) || diskOrder.Uint64(anchor[80:]) != v.sb.Generation || !bytes.Equal(anchor[88:120], baseHash[:]) {
		return ErrCorrupt
	}
	generation := diskOrder.Uint64(anchor[8:])
	start := diskOrder.Uint64(anchor[16:])
	length := diskOrder.Uint64(anchor[24:])
	arena := diskOrder.Uint64(anchor[136:])
	if generation < v.sb.Generation || length < PageSize+24 || length > v.limit*2 || start < 4*PageSize || start%PageSize != 0 || arena == 0 || arena%PageSize != 0 || start > v.limit || arena > v.limit-start || (length+PageSize-17)/(PageSize-16) > arena/PageSize {
		return ErrCorrupt
	}
	payload := &journalPayloadReader{dev: v.dev, start: start, length: length, limit: v.limit}
	digest := sha256.New()
	var consumed uint64
	for i := uint64(0); consumed < length; i++ {
		if i >= arena/PageSize {
			return ErrCorrupt
		}
		page := make([]byte, PageSize)
		off := start + i*PageSize
		if err = readFullAt(v.dev, page, off); err != nil {
			return err
		}
		used := uint64(diskOrder.Uint32(page[8:]))
		remaining := length - consumed
		if used != min(uint64(PageSize-16), remaining) || checksum(page[16:]) != diskOrder.Uint32(page[12:]) {
			return ErrCorrupt
		}
		expected := uint64(0)
		if remaining > used {
			expected = off + PageSize
		}
		if diskOrder.Uint64(page) != expected {
			return ErrCorrupt
		}
		if _, err = digest.Write(page[16 : 16+used]); err != nil {
			return err
		}
		consumed += used
	}
	if !bytes.Equal(digest.Sum(nil), anchor[32:64]) {
		return ErrCorrupt
	}
	header := make([]byte, PageSize)
	if _, err = payload.ReadAt(header, 0); err != nil {
		return err
	}
	next, err := DecodeSuperblock(header)
	if err != nil || next.Generation != generation || next.Identity != v.sb.Identity {
		return ErrCorrupt
	}
	var counts [24]byte
	if _, err = payload.ReadAt(counts[:], PageSize); err != nil {
		return err
	}
	protected, free, accountLen := diskOrder.Uint64(counts[:]), diskOrder.Uint64(counts[8:]), diskOrder.Uint64(counts[16:])
	if protected > v.limit/PageSize || free > v.limit/PageSize-protected || accountLen > accountingCacheLimit || uint64(PageSize+24)+protected*(PageSize+8)+free*40+accountLen != length {
		return ErrCorrupt
	}
	g := &deferredGroup{journal: allocation{start, arena, false}, pageLimit: deferredPageLimit, store: v.newDirtyStore(v.retainedPagesLocked(), false), protectedPages: protected, baseFreeRoot: v.sb.FreeRoot, baseNodes: newNodeCache(128, 1<<20)}
	g.pages = g.store.pages
	complete := false
	defer func() {
		if !complete {
			g.store.close()
		}
	}()
	scratch := start == 4*PageSize && arena <= scratchPages*PageSize
	if !scratch {
		ok, e := g.baselineFree(v, start, arena)
		if e != nil {
			return e
		}
		if !ok {
			return ErrCorrupt
		}
	}
	pos := int64(PageSize + 24)
	var previous uint64
	var address [8]byte
	for which, count := range []uint64{protected, free} {
		previous = 0
		for i := uint64(0); i < count; i++ {
			if _, err = payload.ReadAt(address[:], pos); err != nil {
				return err
			}
			pos += 8
			off := diskOrder.Uint64(address[:])
			if off < treeStart || off%PageSize != 0 || off >= v.limit || i > 0 && off <= previous || overlap(allocation{off, min(uint64(PageSize), v.limit-off), false}, g.journal) {
				return ErrCorrupt
			}
			previous = off
			exists, e := g.store.flag(off)
			if e != nil {
				return e
			}
			if exists != 0 {
				return ErrCorrupt
			}
			page := make([]byte, PageSize)
			flag := dirtyProtected
			if which == 0 {
				if _, err = payload.ReadAt(page, pos); err != nil {
					return err
				}
				pos += PageSize
			} else {
				flag = dirtyDirect
				var want [32]byte
				if _, err = payload.ReadAt(want[:], pos); err != nil {
					return err
				}
				pos += 32
				n := min(uint64(PageSize), v.limit-off)
				if err = readFullAt(v.dev, page[:n], off); err != nil {
					return err
				}
				if sha256.Sum256(page[:n]) != want {
					return ErrCorrupt
				}
				ok, e := g.baselineFree(v, off, PageSize)
				if e != nil {
					return e
				}
				if !ok {
					return ErrCorrupt
				}
				// Authenticated and already in place: keep only its address.
				page = nil
			}
			if err = g.store.put(off, page, flag); err != nil {
				return err
			}
		}
	}
	accounts := make([]byte, int(accountLen))
	if len(accounts) != 0 {
		if _, err = payload.ReadAt(accounts, pos); err != nil {
			return err
		}
	}
	// Validate target roots in a private view before publishing either metadata or
	// coverage. No source slices escape; dirtyStore owns every retained page.
	candidate := newVolume(v.dev, next, OpenOptions{})
	candidate.deferred = g
	if _, err = candidate.node(next.ObjectRoot); err != nil {
		return err
	}
	if _, err = candidate.node(next.FreeRoot); err != nil {
		return err
	}
	if !scratch {
		ok, e := freeContains(candidate.node, next.FreeRoot, start, arena)
		if e != nil {
			return e
		}
		if !ok {
			return ErrCorrupt
		}
	}
	v.sb = next
	v.deferred = g
	v.limit = next.Identity.Size
	v.writebackAccounting = accounts
	v.cache.clear()
	v.nodes.clear()
	v.publishIdentity()
	v.restoredWriteback = WritebackFact{VolumeID: next.Identity.VolumeID, AcceptedGeneration: generation, BaseCanonicalGeneration: diskOrder.Uint64(anchor[80:]), BaseCanonicalFingerprint: baseHash, Complete: true}
	copy(v.restoredWriteback.CutToken[:], anchor[120:136])
	copy(v.restoredWriteback.PayloadSHA[:], anchor[32:64])
	complete = true
	return nil
}

// projectedWritebackAccountingBytes sizes maintained quota/known-range facts
// in O(1), plus only this operation's touched-scope projection. Unknown telemetry
// is not charged as a serialized row; no registered-row census is performed.
func (v *Volume) projectedWritebackAccountingBytes(all, owned map[ID]bucketAllocation, projections ...accountingRangeProjection) uint64 {
	if !v.accountReady.Load() {
		return 0
	}
	bytes := v.writebackAccountingSnapshotBytes(all, owned, v.rangeAccounting)
	if bytes != 0 && v.rangeAccounting != nil && !v.rangeAccounting.cacheUnknown {
		for _, projection := range projections {
			for r, next := range projection {
				row := v.rangeAccounting.rows[r]
				known := row != nil && row.known
				if next.known && !known {
					bytes += accountingRangeCacheEntry
				} else if !next.known && known {
					bytes -= accountingRangeCacheEntry
				}
			}
		}
	}
	return bytes
}
func (v *Volume) writebackAccountingSnapshotBytes(all, owned map[ID]bucketAllocation, ranges *accountingRangeIndex) uint64 {
	if v.accountCachePath == "" || !v.accountManaged.Load() || all == nil || owned == nil || !v.accountOwnerKnown {
		return 0
	}
	bytes := uint64(accountingCacheHeader+sha256.Size) + uint64(2*len(all))*accountingCacheEntry
	if ranges != nil && !ranges.cacheUnknown {
		bytes += 8 + ranges.knownRows*accountingRangeCacheEntry
	}
	return bytes
}

// RAM accounting scope/configuration changes must not consume the witness
// headroom already promised to accepted persistent data. Preflight before rows,
// ownership maps or observation leases are published. No aggregate serialization
// or object traversal is needed; every possible owned map is a subset of all.
func (v *Volume) reserveWritebackAccountingRows(additional int) error {
	g := v.deferred
	if g == nil || g.store.ram {
		return nil
	}
	bytes := v.projectedWritebackAccountingBytes(v.accounting, v.owned)
	if bytes == 0 {
		return nil
	}
	if additional > 0 && (v.rangeAccounting == nil && len(v.accounting) == 0 || v.rangeAccounting != nil && !v.rangeAccounting.cacheUnknown) {
		bytes += uint64(additional) * accountingRangeCacheEntry
		if v.rangeAccounting == nil {
			bytes += 8
		}
	}
	return v.reserveWritebackAccountingBytes(bytes)
}
func (v *Volume) reserveWritebackAccountingBytes(bytes uint64) error {
	g := v.deferred
	if g == nil || g.store.ram || bytes == 0 {
		return nil
	}
	t := v.transaction()
	defer t.close()
	if v.guaranteed > ^uint64(0)-v.inFlightReserved {
		return ErrFull
	}
	return g.reserveAcceptedWitness(t, g.store.count, g.protectedPages, bytes, v.guaranteed+v.inFlightReserved)
}
