// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"fmt"
)

// ErrWritebackPressure is bounded backpressure, never permission to flush. A
// caller may explicitly SYNC or free capacity and retry; a server must not turn
// it into an unsolicited durability fence. No rejected transaction is published.
var ErrWritebackPressure = fmt.Errorf("%w: unsynced writeback needs more RAM or safe redo space; explicit SYNC may release it", ErrBusy)

func (g *deferredGroup) baselineNode(v *Volume, off uint64) (treeNode, error) {
	if n, ok := g.baseNodes.get(off); ok {
		return n, nil
	}
	var page []byte
	if v.fence != nil {
		p, ok, err := v.fence.page(off)
		if err != nil {
			return treeNode{}, err
		}
		if ok {
			page = p
		}
	}
	if page == nil {
		page = make([]byte, PageSize)
		if err := readFullAt(v.dev, page, off); err != nil {
			return treeNode{}, err
		}
	}
	n, err := decodeNode(page, v.sb.Identity.VolumeID)
	if err == nil {
		g.baseNodes.put(off, n)
	}
	return n, err
}
func (g *deferredGroup) baselineFree(v *Volume, off, n uint64) (bool, error) {
	span, found, err := treeNeighbor(func(off uint64) (treeNode, error) { return g.baselineNode(v, off) }, g.baseFreeRoot, spaceKey(off), false)
	if err != nil {
		return false, err
	}
	start := keyOffset(span.key)
	return found && start <= off && off-start <= span.value && n <= span.value-(off-start), nil
}
func freeContains(read func(uint64) (treeNode, error), root, off, n uint64) (bool, error) {
	span, ok, err := treeNeighbor(read, root, spaceKey(off), false)
	if err != nil {
		return false, err
	}
	start := keyOffset(span.key)
	return ok && start <= off && off-start <= span.value && n <= span.value-(off-start), nil
}
func (g *deferredGroup) reserveRedo(t *transaction, protected uint64) error {
	// One header + count + (address,page) records, framed in fixed WAL pages.
	if protected > (^uint64(0)-PageSize-8)/(PageSize+8) {
		return ErrWritebackPressure
	}
	return g.reserveRedoBytes(t, PageSize+8+protected*(PageSize+8))
}

// reserveRedoBytes claims common-free writeback space before publication. It
// never writes or flushes either the accepted overlay or the canonical image.
func (g *deferredGroup) reserveRedoBytes(t *transaction, bytes uint64) error {
	return g.reserveRedoBytesBudget(t, bytes, ^uint64(0))
}
func (g *deferredGroup) reserveRedoBytesBudget(t *transaction, bytes, maxFree uint64) error {
	if bytes > ^uint64(0)-PageSize {
		return ErrWritebackPressure
	}
	needed := (bytes + PageSize - 17) / (PageSize - 16) * PageSize
	if needed <= g.journal.n {
		return nil
	}
	size := max(needed, g.journal.n*2)
	// Extending in place avoids requiring both the old and new arena when free
	// space is ample but fragmented. Neither arena has been written before Sync.
	for _, n := range []uint64{size, needed} {
		if n > maxFree {
			continue
		}
		candidates := []uint64{g.journal.off}
		if g.journal.off+g.journal.n >= n {
			candidates = append(candidates, (g.journal.off+g.journal.n-n)/PageSize*PageSize)
		}
		for _, off := range candidates {
			current, err := t.freeContains(t.sb.FreeRoot, off, n)
			if err != nil {
				return err
			}
			baseline, err := g.baselineFree(t.v, off, n)
			if err != nil {
				return err
			}
			blocked := false
			if t.v.fence != nil {
				for _, r := range t.v.fence.reserved {
					blocked = blocked || overlap(allocation{off, n, false}, r)
				}
			}
			if current && baseline && !blocked {
				g.journal = allocation{off, n, false}
				return nil
			}
		}
	}

	// Intersect current and baseline free extents. The existing allocator prunes
	// by subtree maxima; failed baseline candidates advance by an extent, not by
	// each byte/page of a large retired-but-not-durable interval.
	for _, n := range []uint64{size, needed} {
		if n > maxFree {
			continue
		}
		minimum := uint64(0)
		for minimum < t.sb.Identity.Size {
			_, _, off, err := t.findSpace(n, PageSize, false, minimum)
			if err == ErrFull {
				break
			}
			if err != nil {
				return err
			}
			ok, err := g.baselineFree(t.v, off, n)
			if err != nil {
				return err
			}
			if ok {
				g.journal = allocation{off, n, false}
				return nil
			}
			span, found, err := treeNeighbor(func(p uint64) (treeNode, error) { return g.baselineNode(t.v, p) }, g.baseFreeRoot, spaceKey(off), true)
			if err != nil {
				return err
			}
			if !found {
				break
			}
			next := keyOffset(span.key)
			if next <= off {
				next = off + PageSize
			}
			minimum = next
		}
	}
	return ErrWritebackPressure
}

// publishStaging preflights every new protected address and WAL reservation
// and the bounded RAM budget before modifying the accepted image. Direct pages
// are already in place; only their addresses join the accepted image.
func (g *deferredGroup) publishStaging(t *transaction, accountingBytes, protectedReserve uint64) error {
	staging := t.v.stageStore
	protected := g.protectedPages
	count := g.store.count
	held := g.store.held
	if err := staging.usable(); err != nil {
		return err
	}
	if err := g.store.usable(); err != nil {
		return err
	}
	nextRoot := pageRetain(g.store.root)
	var added, direct, clearDirect []uint64
	committed := false
	defer func() {
		if !committed {
			for _, base := range added {
				g.store.direct[base].credit.Release()
				delete(g.store.direct, base)
			}
			pageRelease(nextRoot)
		}
	}()
	// Prepare one candidate tree. Until admission succeeds, neither readers
	// nor checkpoints can observe the candidate or altered direct markers.
	err := walkExtents(staging.root, 0, ^uint64(0), func(ext *immutablePages) error {
		off := ext.off
		if ext.flag == dirtyProtected {
			// The whole span is baseline-allocated. No direct markers can overlap it.
			fresh := ext.end() - off
			walkExtents(g.store.root, off, ext.end(), func(old *immutablePages) error {
				fresh -= min(old.end(), ext.end()) - max(off, old.off)
				return nil
			})
			n := fresh / PageSize
			count += n
			protected += n
			held += int(n)
			return editExtent(&nextRoot, off, ext.page, ext.flag, ext.owner, g.store.pool)
		}
		prior, err := g.store.flag(off)
		if err != nil {
			return err
		}
		if prior == 0 {
			count++
		}
		if ext.flag == dirtyDirect {
			if prior == dirtyDirect {
				return nil
			}
			if prior != 0 {
				return ErrCorrupt
			}
			base := off / directSpan
			if g.store.direct[base] == nil {
				if err := g.store.reserveBlock(base, g.store.pool); err != nil {
					return err
				}
				added = append(added, base)
			}
			direct = append(direct, off)
			return nil
		}
		flag := prior
		switch prior {
		case dirtyDirect:
			clearDirect = append(clearDirect, off)
			flag = dirtyFree
			held++
		case 0:
			free, err := g.baselineFree(t.v, off, PageSize)
			if err != nil {
				return err
			}
			flag = dirtyFree
			if !free {
				flag = dirtyProtected
				protected++
			}
			held++
		}
		return editExtent(&nextRoot, off, ext.page, flag, ext.owner, g.store.pool)
	})
	if err != nil {
		return err
	}
	if held > g.store.limit {
		return ErrWritebackPressure
	}
	if g.store.ram {
		if err = g.reserveRedo(t, protected); err != nil {
			return err
		}
	} else if err = g.reserveAcceptedWitness(t, count, protected, accountingBytes, protectedReserve); err != nil {
		return err
	}
	var forgotten []uint64
	for _, retired := range t.retired {
		for off := (retired.off + PageSize - 1) / PageSize * PageSize; off+PageSize <= retired.off+retired.n; off += PageSize {
			_, flag := pageLookup(nextRoot, off)
			if flag == 0 {
				if staged, _ := staging.flag(off); staged == dirtyDirect {
					forgotten = append(forgotten, off)
				} else if prior, _ := g.store.flag(off); prior == dirtyDirect {
					forgotten = append(forgotten, off)
				}
				continue
			}
			if flag == dirtyProtected {
				continue
			}
			root, err := pageDeleteBudget(nextRoot, off, g.store.pool)
			if err != nil {
				return err
			}
			pageRelease(nextRoot)
			nextRoot = root
			held--
			forgotten = append(forgotten, off)
		}
	}
	for _, off := range direct {
		w, m := g.store.directWord(off)
		*w |= m
	}
	for _, off := range clearDirect {
		if w, m := g.store.directWord(off); w != nil {
			*w &^= m
		}
	}
	for _, off := range forgotten {
		if w, m := g.store.directWord(off); w != nil {
			*w &^= m
		}
		count--
	}
	g.store.count, g.store.held = count, held
	oldRoot := g.store.root
	g.store.root = nextRoot
	pageRelease(oldRoot)
	committed = true
	g.protectedPages = protected

	return nil
}

func (g *deferredGroup) reserveAcceptedWitness(t *transaction, count, protected, accountingBytes, protectedReserve uint64) error {
	if count < protected || count > t.sb.Identity.Size/PageSize || accountingBytes > accountingCacheLimit {
		return ErrFull
	}
	bytes := uint64(PageSize+24) + protected*(PageSize+8) + (count-protected)*40 + accountingBytes
	fence := t.v.fenceReservePhysicalLocked()
	if protectedReserve > t.sb.FreeBytes || fence > t.sb.FreeBytes-protectedReserve {
		return fmt.Errorf("%w: accepted writeback reservation", ErrFull)
	}
	previous := g.journal
	err := g.reserveRedoBytesBudget(t, bytes, t.sb.FreeBytes-protectedReserve-fence)
	if err == nil && (protectedReserve > t.sb.FreeBytes || t.v.fenceReservePhysicalLocked() > t.sb.FreeBytes-protectedReserve || journalExtraPhysical(g.journal) > t.sb.FreeBytes-protectedReserve-t.v.fenceReservePhysicalLocked()) {
		g.journal = previous
		err = ErrWritebackPressure
	}
	if errors.Is(err, ErrWritebackPressure) || errors.Is(err, ErrFull) {
		return fmt.Errorf("%w: accepted writeback reservation: %v", ErrFull, err)
	}
	return err
}
