// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"maps"
	"slices"
	"sort"
)

type allocation struct {
	off, n uint64
	meta   bool
}
type transaction struct {
	searchEnd        uint64
	freeAt, freePrev uint64
	body             frameRange
	prepaid          bool
	prepaidPages     map[uint64]bool
	pageCredits      map[uint64]*memorybudget.Credit
	resourceErr      error
	pageGuards       []*stripelock.Guard
	admissionTag     uint64
	nextRead         *publishedRead
	pageGuard        *stripelock.Guard

	v                                *Volume
	changed                          map[indexKey]bool
	replaceAccounting                bool
	replacementAll, replacementOwned map[ID]bucketAllocation
	sb                               Superblock
	pages                            map[uint64][]byte
	spilled                          map[uint64]int64
	spool                            *spillSpool
	acceptedPages                    *dirtyStore
	busy, pending, retired           []allocation
	reusable                         allocation
	// Split free-tree siblings remain searchable until their parent is published.
	freeSiblings []uint64
	// A claim removes its old extent before reinserting its free remainders.
	// Those bytes must remain available for free-tree metadata allocation.
	freeClaims []allocation
	inClaim    bool
	// Payload writes must not reuse pages retained by an older checkpoint.
	avoidPendingPhysical bool
}

func (v *Volume) transaction() *transaction {
	return &transaction{v: v, sb: v.sb, pages: map[uint64][]byte{}}
}

// Private transaction images are node-budgeted before allocation. They never
// spill to an OS file or an unaccounted object-sized RAM buffer.
func (t *transaction) close() {
	for _, credit := range t.pageCredits {
		credit.Release()
	}
	t.pageCredits = nil
	for _, guard := range t.pageGuards {
		guard.Close()
	}
	t.pageGuards = nil
	if t.nextRead != nil {
		t.nextRead.release()
		t.nextRead = nil
	}
	if t.pageGuard != nil {
		t.pageGuard.Close()
		t.pageGuard = nil
	}
	if t.acceptedPages != nil {
		t.acceptedPages.close()
		t.acceptedPages = nil
	}
	if t.spool != nil {
		t.spool.Close()
		t.spool = nil
	}
}
func (t *transaction) page(off uint64) ([]byte, error) {
	if err := t.reservePage(off); err != nil {
		return nil, err
	}
	if t.acceptedPages != nil {
		if p, ok, err := t.acceptedPages.get(off); err != nil || ok {
			if hot := t.pages[off]; hot != nil {
				return hot, nil
			}
			return p, err
		}
	}
	if b := t.pages[off]; b != nil {
		return b, nil
	}
	if at, ok := t.spilled[off]; ok {
		b := make([]byte, PageSize)
		_, e := t.spool.ReadAt(b, at)
		return b, e
	}
	return t.v.readPage(off)
}

// readOnlyPage lends immutable bytes only while the enclosing Volume operation
// owns the mapping/overlay lifetime. Editors must retain page's owned-copy path.
func (t *transaction) readOnlyPage(off uint64) ([]byte, error) {
	page, local, err := t.nodePage(off)
	if err != nil || local {
		return page, err
	}
	// A physical device may end partway through an aligned page. Preserve the
	// existing owned, zero-padded tail read; complete pages can be borrowed.
	if off%PageSize == 0 && off < t.v.limit && PageSize > t.v.limit-off {
		return t.v.readPage(off)
	}
	return t.v.readOnlyPage(off)
}

// reservePage accounts both the owned page and its map/address bookkeeping.
// A sticky error also protects putNode, whose tree-building interface is void.
func (t *transaction) reservePage(off uint64) error {
	if t.resourceErr != nil {
		return t.resourceErr
	}
	if t.prepaid || t.prepaidPages[off] {
		return nil
	}
	pool := t.v.memoryBudget.Load()
	if pool == nil {
		return nil
	}
	if _, ok := t.pageCredits[off]; ok {
		return nil
	}
	credit, ok := reserveRetained(pool, PageSize+128)
	if !ok {
		t.resourceErr = ErrWritebackPressure
		return t.resourceErr
	}
	if t.pageCredits == nil {
		t.pageCredits = make(map[uint64]*memorybudget.Credit)
	}
	t.pageCredits[off] = credit
	return nil
}
func (t *transaction) spillPages() error { return t.resourceErr }

func overlap(a, b allocation) bool { return a.off < b.off+b.n && b.off < a.off+a.n }
func (t *transaction) candidate(start, length, n, alignment, minimum uint64) (uint64, bool) {
	end := start + length
	off := (max(start, minimum) + alignment - 1) / alignment * alignment
	for off <= end && n <= end-off {
		blocked := false
		if t.v.deferred != nil && overlap(allocation{off, n, false}, t.v.deferred.journal) {
			off = (t.v.deferred.journal.off + t.v.deferred.journal.n + alignment - 1) / alignment * alignment
			continue
		}
		if t.avoidPendingPhysical && t.v.deferred != nil {
			if page, found := t.v.deferred.store.firstPhysicalWriteOverlap(off, n); found {
				off = (page + PageSize + alignment - 1) / alignment * alignment
				continue
			}
		}
		if t.v.fence != nil {
			// Checkpoint writeback ranges are sorted and may cover many pages.
			// Find the first range that can intersect this candidate without
			// scanning every retained page on each allocation attempt.
			fenced := t.v.fence.reserved
			i := sort.Search(len(fenced), func(i int) bool {
				return fenced[i].off+fenced[i].n > off
			})
			if i < len(fenced) && overlap(allocation{off, n, false}, fenced[i]) {
				off = (fenced[i].off + fenced[i].n + alignment - 1) / alignment * alignment
				continue
			}
		}
		for _, list := range [][]allocation{t.busy, t.retired, t.v.readPins.ranges(), t.v.payloads.ranges()} {
			for _, x := range list {
				if t.reusable.n > 0 && x.off >= t.reusable.off && x.off+x.n <= t.reusable.off+t.reusable.n {
					continue
				}
				if overlap(allocation{off, n, false}, x) {
					off = (x.off + x.n + alignment - 1) / alignment * alignment
					blocked = true
					break
				}
			}
			if blocked {
				break
			}
		}
		if !blocked {
			return off, true
		}
	}
	return 0, false
}

var stopTree = errors.New("tree scan complete")

func (t *transaction) findSpace(n, a uint64, tail bool, lower ...uint64) (uint64, uint64, uint64, error) {
	minimum := uint64(0)
	if len(lower) != 0 {
		minimum = lower[0]
	}
	var start, length, chosen uint64
	// Keep the first usable fallback during the same walk. Prefer small
	// fragments for small writes and leave long extents available for streams.
	best := 3
	var visit func(transactionTreeView, int) error
	visit = func(node transactionTreeView, depth int) error {
		if depth > 32 || node.kind() != treeFree {
			return ErrCorrupt
		}
		// Include the predecessor: its extent can contain the cursor.
		first := 0
		if minimum > dataStart {
			first = max(0, node.lower(spaceKey(minimum), true)-1)
		}
		for i := first; i < node.count(); i++ {
			x := node.entry(i)
			if node.level() > 0 {
				maxlen := x.maximum
				if a == PageSize {
					maxlen = x.aligned
				}
				if maxlen < n {
					continue
				}
				child, err := t.readTreeView(x.value)
				if err != nil {
					return err
				}
				if !treeViewChildValid(node, child) {
					return ErrCorrupt
				}
				if err = visit(child, depth+1); err != nil {
					return err
				}
				continue
			}
			s := keyOffset(x.key)
			rank := 0
			if tail && s%PageSize == 0 && x.value >= PageSize {
				rank++
			}
			if n < 4<<20 && x.value >= 4<<20 && (tail || n < PageSize) {
				rank++
			}
			if rank >= best {
				continue
			}
			if c, ok := t.candidate(s, x.value, n, a, minimum); ok {
				start, length, chosen, best = s, x.value, c, rank
				if rank == 0 {
					return stopTree
				}
			}
		}
		return nil
	}
	root, e := t.readTreeView(t.sb.FreeRoot)
	if e == nil {
		e = visit(root, 0)
		prev := t.sb.FreeRoot
		for e == nil && root.link() != 0 {
			at := root.link()
			root, e = nextListPage(t.readTreeView, root)
			if e == nil {
				oldBest := best
				e = visit(root, 0)
				if best < oldBest {
					t.freeAt, t.freePrev = at, prev
				}
			}
			prev = at
		}
	}
	if e == nil {
		for _, off := range t.freeSiblings {
			sibling, err := t.readTreeView(off)
			if err != nil {
				e = err
				break
			}
			if e = visit(sibling, 0); e != nil {
				break
			}
		}
	}
	if e == stopTree {
		return start, length, chosen, nil
	}
	if e != nil {
		return 0, 0, 0, e
	}
	for _, x := range t.freeClaims {
		if tail && x.off%PageSize == 0 && x.n >= PageSize {
			continue
		}
		if off, ok := t.candidate(x.off, x.n, n, a, minimum); ok {
			return x.off, x.n, off, nil
		}
	}
	if best < 3 {
		return start, length, chosen, nil
	}
	return 0, 0, 0, ErrFull
}

const hddWindow = 64 << 20

// Keep small objects and metadata out of the unwritten suffix of a stream.
// The exclusion only applies to this search. Never strand free capacity.
func (t *transaction) smallSpace(n, a uint64, packed bool, minimum uint64) (uint64, error) {
	v := t.v
	if v.payloadNext < v.payloadEnd {
		t.busy = append(t.busy, allocation{v.payloadNext, v.payloadEnd - v.payloadNext, false})
		lo, size, off, err := t.findSpace(n, a, packed, minimum)
		t.searchEnd = lo + size
		t.busy = t.busy[:len(t.busy)-1]
		if err != ErrFull {
			return off, err
		}
	}
	lo, size, off, err := t.findSpace(n, a, packed, minimum)
	t.searchEnd = lo + size
	return off, err
}

// Seek forward on rotating media. Prefer a long extent when starting a
// run, leaving a small metadata prefix on a fresh volume. The window is a
// hint, not a reservation: the caller claims and charges only n bytes.
func (t *transaction) objectSpace(n, a uint64, packed bool, minimum uint64, meta bool) (uint64, error) {
	v := t.v
	if t.sb.Identity.Class != HDD || meta || n < 64<<10 {
		return t.smallSpace(n, a, packed, minimum)
	}
	cursor := max(minimum, v.payloadNext)
	if v.payloadNext == 0 && t.sb.Identity.Size >= hddWindow+dataStart+BlockSize {
		cursor = max(cursor, uint64(dataStart+BlockSize))
	}
	if cursor+n > v.payloadEnd && n < hddWindow && t.sb.Identity.Size >= hddWindow {
		_, _, off, err := t.findSpace(hddWindow, a, false, cursor)
		if err == nil {
			v.payloadEnd = off + hddWindow
			v.payloadNext = off + n
			return off, nil
		}
		if err != ErrFull {
			return 0, err
		}
	}
	start, length, off, err := t.findSpace(n, a, false, cursor)
	if err == ErrFull && cursor > minimum {
		start, length, off, err = t.findSpace(n, a, false, minimum)
	}
	if err == nil {
		if off != v.payloadNext || off+n > v.payloadEnd {
			v.payloadEnd = min(start+length, off+max(uint64(hddWindow), n))
		}
		v.payloadNext = off + n
	}
	return off, err
}

func (t *transaction) metaPage() (uint64, error) {
	off, e := t.smallSpace(PageSize, PageSize, false, 0)
	if e != nil {
		return 0, e
	}
	x := allocation{off, PageSize, true}
	t.busy = append(t.busy, x)
	t.pending = append(t.pending, x)
	t.sb.FreeBytes -= PageSize
	t.sb.MetadataBytes += PageSize
	return off, nil
}
func (t *transaction) claim(off, n uint64) error {
	if t.sb.Format >= 9 {
		root, err := t.readTreeView(t.sb.FreeRoot)
		if err != nil {
			return err
		}
		if root.kind() != treeFree {
			return ErrCorrupt
		}
		if root.level() == 0 {
			return t.claimList(root, off, n)
		}
	}
	t.inClaim = true
	defer func() { t.inClaim = false }()
	x, found, e := t.neighbor(t.sb.FreeRoot, spaceKey(off), false)
	if e != nil {
		return e
	}
	s, l := keyOffset(x.key), x.value
	if !found || s > off || off-s > l || n > l-(off-s) {
		return ErrCorrupt
	}
	if e = t.remove(&t.sb.FreeRoot, x.key); e != nil {
		return e
	}
	// Publish the larger remainder first: inserting the smaller fragment may
	// split the free tree and need a metadata page from the larger remainder.
	left, right := allocation{s, off - s, false}, allocation{off + n, s + l - off - n, false}
	if right.n > left.n {
		left, right = right, left
	}
	count := len(t.freeClaims)
	t.freeClaims = append(t.freeClaims, left, right)
	defer func() { t.freeClaims = t.freeClaims[:count] }()
	for _, remainder := range []allocation{left, right} {
		if remainder.n > 0 {
			if e = t.set(&t.sb.FreeRoot, spaceKey(remainder.off), remainder.n); e != nil {
				return e
			}
		}
	}
	return nil
}
func (t *transaction) alloc(n uint64, meta bool) (uint64, error) {
	if n == 0 {
		return 0, nil
	}
	a := uint64(1)
	if n >= PageSize {
		a = PageSize
	}
	// Retired initial index pages remain available for metadata, but object
	// descriptors require payloads at or above dataStart.
	minimum := uint64(0)
	if !meta {
		minimum = dataStart
	}
	off, e := t.objectSpace(n, a, n < PageSize, minimum, meta)
	if e != nil {
		return 0, e
	}
	t.busy = append(t.busy, allocation{off, n, meta})
	if e = t.claim(off, n); e != nil {
		return 0, e
	}
	t.sb.FreeBytes -= n
	if meta {
		t.sb.MetadataBytes += n
	} else {
		t.sb.PayloadBytes += n
	}
	return off, nil
}
func (t *transaction) release(off, n uint64, meta bool) {
	if n == 0 {
		return
	}
	t.retired = append(t.retired, allocation{off, n, meta})
	t.sb.FreeBytes += n
	if meta {
		t.sb.MetadataBytes -= n
	} else {
		t.sb.PayloadBytes -= n
	}
}
func (t *transaction) freeSpan(off, n uint64) error {
	if t.sb.Format >= 9 {
		root, err := t.readTreeView(t.sb.FreeRoot)
		if err != nil {
			return err
		}
		if root.kind() != treeFree {
			return ErrCorrupt
		}
		if root.level() == 0 {
			return t.releaseList(root, off, n)
		}
	}
	previous, hasPrevious, e := t.neighbor(t.sb.FreeRoot, spaceKey(off), false)
	if e != nil {
		return e
	}
	next, hasNext, e := t.neighbor(t.sb.FreeRoot, spaceKey(off), true)
	if e != nil {
		return e
	}
	p, q := keyOffset(previous.key), keyOffset(next.key)
	if hasPrevious && p+previous.value > off || hasNext && off+n > q {
		return ErrCorrupt
	}
	mergePrevious := hasPrevious && p+previous.value == off
	mergeNext := hasNext && off+n == q
	if mergePrevious {
		length := previous.value + n
		if mergeNext {
			length += next.value
		}
		if e = t.set(&t.sb.FreeRoot, previous.key, length); e != nil {
			return e
		}
		if mergeNext {
			return t.remove(&t.sb.FreeRoot, next.key)
		}
		return nil
	}
	if mergeNext {
		_, e = t.replaceKeyAt(t.sb.FreeRoot, next.key, spaceKey(off), n+next.value)
		return e
	}
	return t.set(&t.sb.FreeRoot, spaceKey(off), n)
}
func (t *transaction) finalize() error {
	p, r := 0, 0
	for p < len(t.pending) || r < len(t.retired) {
		for p < len(t.pending) {
			x := t.pending[p]
			p++
			if e := t.claim(x.off, x.n); e != nil {
				return e
			}
		}
		// Coalescing can allocate and retire metadata pages. Claim any newly
		// allocated pages before processing the next retired extent.
		if r < len(t.retired) {
			x := t.retired[r]
			r++
			if e := t.freeSpan(x.off, x.n); e != nil {
				return e
			}
		}
	}
	return nil
}
func (v *Volume) readPage(off uint64) ([]byte, error) {
	if v.overlay != nil {
		return v.overlay.page(off)
	}
	if off%PageSize != 0 || off >= v.limit {
		return nil, ErrCorrupt
	}
	b := make([]byte, PageSize)
	var e error
	if v.pinnedLayers != nil {
		for _, root := range v.pinnedLayers {
			page, _ := pageLookup(root, off)
			if page != nil {
				copy(b, page)
				return b, nil
			}
		}
		e = readFullAt(v.dev, b[:min(uint64(PageSize), v.limit-off)], off)
	} else if v.deferred != nil || v.stageStore != nil || v.fence != nil {
		e = v.readVisibleBytes(b[:min(uint64(PageSize), v.limit-off)], off)
	} else {
		e = readFullAt(v.dev, b[:min(uint64(PageSize), v.limit-off)], off)
	}
	if e != nil {
		return nil, e
	}
	return b, nil
}
func (v *Volume) readBytes(dst []byte, off uint64) error {
	for len(dst) > 0 {
		n, at := len(dst), off
		if v.sb.Moving {
			from, end := v.sb.MoveFrom, v.sb.MoveFrom+v.sb.MoveDone
			if off >= from && off < end {
				n = min(n, int(end-off))
				at = v.sb.MoveTo + off - from
			} else if off < from {
				n = min(n, int(from-off))
			}
		}
		if err := v.readVisibleBytes(dst[:n], at); err != nil {
			return err
		}
		off += uint64(n)
		dst = dst[n:]
	}
	return nil
}

func (v *Volume) readVisibleBytes(dst []byte, off uint64) error {
	for len(dst) > 0 {
		data, n, _, err := v.visibleRegion(off, len(dst))
		if err != nil {
			return err
		}
		if n <= 0 {
			return ErrCorrupt
		}
		if data == nil {
			clear(dst[:n])
		} else {
			copy(dst[:n], data)
		}
		off += uint64(n)
		dst = dst[n:]
	}
	return nil
}

func (t *transaction) writeBytes(off uint64, b []byte) error {
	for len(b) > 0 {
		at := off % PageSize
		if at == 0 && len(b) >= PageSize {
			n := len(b) / PageSize * PageSize
			if e := t.v.write(b[:n], off); e != nil {
				return e
			}
			off += uint64(n)
			b = b[n:]
			continue
		}
		page := off - at
		if err := t.guardPage(page); err != nil {
			return err
		}
		p := t.pages[page]
		if p == nil {
			var e error
			p, e = t.page(page)
			if e != nil {
				return e
			}
			t.pages[page] = p
		}
		n := min(len(b), PageSize-int(at))
		copy(p[at:], b[:n])
		off += uint64(n)
		b = b[n:]
	}
	return t.spillPages()
}
func (t *transaction) patch(off uint64, b []byte) error {
	return t.patchFrom(off, uint64(len(b)), bytes.NewReader(b))
}
func (t *transaction) patchFrom(off, length uint64, src io.Reader) error {
	for page := off / PageSize * PageSize; page < off+length; page += PageSize {
		if err := t.guardPage(page); err != nil {
			return err
		}
	}
	return t.patchGuarded(off, length, src)
}

// The caller has validated the span and acquired all physical page stripes.
func (t *transaction) patchGuarded(off, length uint64, src io.Reader) error {
	for length > 0 {
		page := off / PageSize * PageSize
		p := t.pages[page]
		if p == nil {
			var e error
			// Full replacement needs a private image but no bytes from the
			// previous page. Partial writes still preserve packed neighbours.
			if off == page && length >= PageSize && page < t.v.limit && PageSize <= t.v.limit-page {
				e = t.reservePage(page)
				if e == nil {
					p = make([]byte, PageSize)
				}
			} else {
				p, e = t.page(page)
			}
			if e != nil {
				return e
			}
			t.pages[page] = p
		}
		at := int(off - page)
		n := min(length, uint64(PageSize-at))
		if _, err := io.ReadFull(src, p[at:at+int(n)]); err != nil {
			return err
		}
		off += n
		length -= n
	}
	return t.spillPages()
}
func (t *transaction) commit(useGuaranteed bool) error {
	return t.commitReserved(useGuaranteed, 0, 0)
}
func (t *transaction) commitReserved(useGuaranteed bool, allowance, guaranteedAllowance uint64) (err error) {
	if t.resourceErr != nil {
		return t.resourceErr
	}
	for off := range t.pages {
		if err := t.reservePage(off); err != nil {
			return err
		}
	}
	published := false
	above := t.v.lowSpace != nil && t.v.unclaimedAdmissionFreePhysicalLocked() >= t.v.lowSpaceThreshold
	defer func() {
		if published && above && t.v.unclaimedAdmissionFreePhysicalLocked() < t.v.lowSpaceThreshold {
			t.v.lowSpace()
		}
		if published && err != nil {
			err = publicationFailure(err)
		}
	}()
	defer t.close()
	var stateErr error
	t.nextRead, stateErr = t.v.newPublishedRead()
	if stateErr != nil {
		return stateErr
	}
	if t.v.stageStore == nil && (t.v.deferred != nil || t.v.checkpointing) {
		return ErrBusy
	}
	if e := t.finalize(); e != nil {
		return e
	}
	allDelta, err := t.projectAccounts(t.v.accounting, nil)
	if err != nil {
		return err
	}
	ownedDelta, err := t.projectAccounts(t.v.owned, t.v.ownerFilter)
	if err != nil {
		return err
	}
	rangeProjection, err := t.projectRangeAccounting()
	if err != nil {
		return err
	}
	accounts, owned := t.v.accounting, t.v.owned
	delta, compact := t.compactChange(allDelta, ownedDelta)
	if t.replaceAccounting {
		accounts, owned = t.replacementAll, t.replacementOwned
	} else if !compact {
		accounts = projected(accounts, allDelta)
		owned = projected(owned, ownedDelta)
	}
	dynamicReserve := uint64(0)
	var afterUsage StorageSnapshot
	if compact {
		afterUsage = StorageSnapshot{Unchanged: delta == nil, Delta: delta, AdmissionTag: t.admissionTag}
	} else if t.v.admission != nil || accounts != nil && t.v.observer != nil {
		afterUsage = t.v.storageSnapshot(accounts, owned, t.sb)
		afterUsage.AdmissionTag = t.admissionTag
	}
	if t.v.admission != nil {
		var beforeUsage StorageSnapshot
		if !compact {
			beforeUsage = t.v.storageSnapshot(t.v.accounting, t.v.owned, t.v.sb)
		}
		admissionAfter := afterUsage
		if delta != nil {
			copy := *delta
			admissionAfter.Delta = &copy
		}
		if accounts != nil && t.v.observer != nil {
			// A callback may alter its temporary slices. Keep the later observer's
			// publication isolated without repeating the accounting calculation.
			admissionAfter.All = slices.Clone(afterUsage.All)
			admissionAfter.Owned = slices.Clone(afterUsage.Owned)
		}
		dynamicReserve, err = t.v.admission(StorageChange{Delta: admissionAfter.Delta, Unchanged: afterUsage.Unchanged, AdmissionTag: t.admissionTag, Before: beforeUsage.All, After: admissionAfter.All, BeforeOwned: beforeUsage.Owned, AfterOwned: admissionAfter.Owned, Temporary: allowance != 0})
		if err != nil {
			return err
		}
	}
	publishAccounts := func() {
		if accounts == nil {
			return
		}
		if compact {
			maps.Copy(accounts, allDelta)
			maps.Copy(owned, ownedDelta)
		}
		t.v.accounting, t.v.owned = accounts, owned
		if t.v.observer != nil {
			t.v.observer(afterUsage)
		}
	}
	allowance = min(allowance, t.v.inFlightReserved)
	guaranteedAllowance = min(guaranteedAllowance, t.v.guaranteed)
	if useGuaranteed {
		guaranteedAllowance = t.v.guaranteed
	}
	protected := t.v.inFlightReserved - allowance
	if t.v.guaranteed-guaranteedAllowance > ^uint64(0)-protected {
		return ErrFull
	}
	protected += t.v.guaranteed - guaranteedAllowance
	if t.v.admission != nil {
		protected = t.v.inFlightReserved - allowance
		if dynamicReserve > ^uint64(0)-protected {
			return ErrFull
		}
		protected += dynamicReserve
	}
	if t.sb.FreeBytes < protected {
		return ErrFull
	}
	consumed, guaranteedConsumed := uint64(0), uint64(0)
	if t.sb.FreeBytes < t.v.sb.FreeBytes {
		growth := t.v.sb.FreeBytes - t.sb.FreeBytes
		consumed = min(allowance, growth)
		guaranteedConsumed = min(guaranteedAllowance, growth-consumed)
	}
	t.sb.Generation++
	t.sb.Sequence++
	if t.v.stageStore != nil {
		if err := t.sb.validateForWrite(); err != nil {
			return err
		}
		if t.body.data != nil {
			if err := t.body.stage(t.v); err != nil {
				return err
			}
		}
		if t.acceptedPages != nil {
			if err := t.acceptedPages.each(func(off uint64, _ byte, p []byte) error { return t.v.stageOwnedPage(p, off) }); err != nil {
				return err
			}
		}
		for off := range t.pages {
			if err := t.v.stageOwnedPage(t.pages[off], off); err != nil {
				return err
			}
		}
		for off := range t.spilled {
			page, err := t.page(off)
			if err != nil {
				return err
			}
			if err = t.v.stageOwnedPage(page, off); err != nil {
				return err
			}
		}

		if err := t.v.deferred.publishStaging(t, t.v.projectedWritebackAccountingBytes(accounts, owned, rangeProjection), protected); err != nil {
			return err
		}
		if t.sb.ReceiptRoot != 0 {
			t.v.receiptTreePresent.Store(true)
		}
		t.v.sb = t.sb
		published = true
		t.v.publishRangeAccounting(rangeProjection)
		t.v.invalidatePublishedPins(t.changed)
		t.v.publishIdentity()
		t.v.publishRead(t.nextRead)
		t.nextRead = nil
		publishAccounts()
		t.v.inFlightReserved -= consumed
		t.v.guaranteed -= guaranteedConsumed
		if t.v.admission != nil {
			t.v.guaranteed = dynamicReserve
		}
		// A bounded cache is cheaper and safer to invalidate than walking an
		// unbounded spill to update every decoded metadata entry.
		t.v.nodes.clear()

		return nil
	}
	header, e := t.sb.MarshalBinary()
	if e != nil {
		return e
	}
	all := make(map[uint64]bool, len(t.pages)+len(t.spilled))
	for off := range t.pages {
		all[off] = true
	}
	for off := range t.spilled {
		all[off] = true
	}
	offsets := make([]uint64, 0, len(all))
	var directOffsets []uint64
	for off := range all {
		_, err := t.page(off)
		if err != nil {
			return err
		}
		// An entirely free old page contains no confirmed neighbor. Stage it
		// directly; only updates to occupied/shared pages need redo images.
		span, ok, err := treeNeighbor(t.v.node, t.v.sb.FreeRoot, spaceKey(off), false)
		if err != nil {
			return err
		}
		start := keyOffset(span.key)
		if ok && start <= off && off-start <= span.value && PageSize <= span.value-(off-start) {
			directOffsets = append(directOffsets, off)
			continue
		}
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	payload := newRedoImage(header, offsets, t.page)
	credit, e := t.v.reserveControl(uint64(4*PageSize + len(all)*32))
	if e != nil {
		return e
	}
	if credit != nil {
		defer credit.Release()
	}
	digest := sha256.New()
	count := (payload.size + PageSize - 17) / (PageSize - 16)
	extra := uint64(max(int64(0), count-scratchPages)) * PageSize
	if extra > t.sb.FreeBytes-protected {
		return ErrFull
	}
	logPages := make([]uint64, count)
	for i := 0; i < len(logPages); {
		if i < scratchPages {
			logPages[i] = uint64(4*PageSize + i*PageSize)
			i++
			continue
		}
		// Claim temporary WAL space in runs, avoiding a growing busy-list lookup for
		// every page of a large range write. Fragmented volumes fall back to smaller runs.
		run := len(logPages) - i
		var off uint64
		for {
			_, _, chosen, err := t.findSpace(uint64(run)*PageSize, PageSize, false)
			if err == nil {
				off = chosen
				break
			}
			if err != ErrFull || run == 1 {
				return err
			}
			run = (run + 1) / 2
		}
		t.busy = append(t.busy, allocation{off, uint64(run) * PageSize, false})
		for j := 0; j < run; j++ {
			logPages[i+j] = off + uint64(j)*PageSize
		}
		i += run
	}
	live := t.v
	ioView := &Volume{readPins: live.readPins, dev: live.dev, sb: live.sb, limit: live.limit, durableGeneration: live.durableGeneration}
	ioView.memoryBudget.Store(live.memoryBudget.Load())
	fence := &writeFence{image: t}
	for _, off := range logPages {
		fence.reserved = append(fence.reserved, allocation{off, PageSize, false})
	}
	fence.reserved = mergeAllocations(fence.reserved)
	if err := live.prepareFenceRoot(fence); err != nil {
		return err
	}
	t.v.fence = fence
	if t.sb.ReceiptRoot != 0 {
		t.v.receiptTreePresent.Store(true)
	}
	t.v.sb = t.sb
	published = true
	t.v.publishRangeAccounting(rangeProjection)
	t.v.invalidatePublishedPins(t.changed)
	t.v.publishIdentity()
	t.v.publishRead(t.nextRead)
	t.nextRead = nil
	publishAccounts()
	t.v.inFlightReserved -= consumed
	t.v.guaranteed -= guaranteedConsumed
	if t.v.admission != nil {
		t.v.guaranteed = dynamicReserve
	}
	// The same address can switch page type during a split or upgrade.
	// Never keep a decoded preimage across that publication boundary.
	t.v.nodes.invalidatePages(all)
	// Invalidate object descriptors before unlocking: the new roots/pages are
	// visible now, even though this request's durability ACK is still pending.
	for key := range t.changed {
		if key[0] == 0 {
			live.cache.remove(key.object())
		}
	}
	t.v = ioView
	defer func() { t.v = live }()
	return live.runFence(fence, ioView, func() error {
		for _, off := range directOffsets {
			page, err := t.page(off)
			if err != nil {
				return err
			}
			if err = t.v.rawWrite(page, off); err != nil {
				return err
			}
		}
		for i, off := range logPages {
			p := make([]byte, PageSize)
			if i+1 < len(logPages) {
				diskOrder.PutUint64(p, logPages[i+1])
			}
			from := int64(i) * (PageSize - 16)
			size := min(int64(PageSize-16), payload.size-from)
			diskOrder.PutUint32(p[8:], uint32(size))
			if _, e = payload.ReadAt(p[16:16+size], from); e != nil {
				return e
			}
			digest.Write(p[16 : 16+size])
			diskOrder.PutUint32(p[12:], checksum(p[16:]))
			if e = t.v.write(p, off); e != nil {
				return e
			}
		}
		if e = t.v.rawSync(); e != nil {
			return e
		}
		anchor := make([]byte, PageSize)
		copy(anchor, "STQRCMT2")
		diskOrder.PutUint64(anchor[8:], t.sb.Generation)
		diskOrder.PutUint64(anchor[16:], logPages[0])
		diskOrder.PutUint64(anchor[24:], uint64(payload.size))
		copy(anchor[32:64], digest.Sum(nil))
		copy(anchor[64:80], t.sb.Identity.VolumeID[:])
		diskOrder.PutUint32(anchor[PageSize-4:], checksum(anchor[:PageSize-4]))
		if e = t.v.write(anchor, uint64(2+int(t.sb.Generation%2))*PageSize); e != nil {
			return e
		}
		if e = t.v.rawSync(); e != nil {
			return e
		}
		for _, off := range offsets {
			page, err := t.page(off)
			if err != nil {
				return err
			}
			if e = t.v.write(page[:min(uint64(PageSize), t.sb.Identity.Size-off)], off); e != nil {
				return e
			}
		}
		if e = t.v.rawSync(); e != nil {
			return e
		}
		if e = t.v.write(header, t.sb.Generation%2*PageSize); e != nil {
			return e
		}
		if e = t.v.rawSync(); e != nil {
			return e
		}
		ioView.durableGeneration = t.sb.Generation
		return nil
	})
}
func recoverWAL(dev VolumeIO, s Superblock) (Superblock, error) {
	var anchor []byte
	var gen uint64
	for slot := 2; slot < 4; slot++ {
		b := make([]byte, PageSize)
		if e := readFullAt(dev, b, uint64(slot*PageSize)); e != nil {
			return s, e
		}
		g := diskOrder.Uint64(b[8:])
		if string(b[:8]) == "STQRCMT2" && g > s.Generation && g > gen && bytes.Equal(b[64:80], s.Identity.VolumeID[:]) && checksum(b[:PageSize-4]) == diskOrder.Uint32(b[PageSize-4:]) {
			anchor = b
			gen = g
		}
	}
	if anchor == nil {
		return s, nil
	}
	size, e := dev.Size()
	if e != nil {
		return s, e
	}
	length := diskOrder.Uint64(anchor[24:])
	if length > uint64(size)*2 || length < PageSize+8 {
		return s, ErrCorrupt
	}
	payload := &journalPayloadReader{dev: dev, start: diskOrder.Uint64(anchor[16:]), length: length, limit: uint64(size)}
	digest := sha256.New()
	off := diskOrder.Uint64(anchor[16:])
	seen := map[uint64]bool{}
	var consumed uint64
	for consumed < length {
		if off < PageSize*4 || off%PageSize != 0 || off+PageSize > uint64(size) || seen[off] {
			return s, ErrCorrupt
		}
		seen[off] = true
		p := make([]byte, PageSize)
		if e = readFullAt(dev, p, off); e != nil {
			return s, e
		}
		used := diskOrder.Uint32(p[8:])
		if used > PageSize-16 || used == 0 || uint64(used) > length-consumed || checksum(p[16:]) != diskOrder.Uint32(p[12:]) {
			return s, ErrCorrupt
		}
		if _, e = digest.Write(p[16 : 16+used]); e != nil {
			return s, e
		}
		consumed += uint64(used)
		off = diskOrder.Uint64(p)
	}
	if !bytes.Equal(digest.Sum(nil), anchor[32:64]) {
		return s, ErrCorrupt
	}
	header := make([]byte, PageSize)
	if _, e = payload.ReadAt(header, 0); e != nil {
		return s, e
	}
	next, e := DecodeSuperblock(header)
	if e != nil || next.Generation != gen || next.Identity.VolumeID != s.Identity.VolumeID || next.Identity.Size > uint64(size) {
		return s, ErrCorrupt
	}
	var n [8]byte
	if _, e = payload.ReadAt(n[:], PageSize); e != nil {
		return s, e
	}
	count := diskOrder.Uint64(n[:])
	if count > (length-PageSize-8)/(PageSize+8) || length != PageSize+8+count*(PageSize+8) {
		return s, ErrCorrupt
	}
	at := int64(PageSize + 8)
	page := make([]byte, PageSize)
	for i := uint64(0); i < count; i++ {
		if _, e = payload.ReadAt(n[:], at); e != nil {
			return s, e
		}
		pos := diskOrder.Uint64(n[:])
		at += 8
		if pos < treeStart || pos%PageSize != 0 || pos >= next.Identity.Size || seen[pos] {
			return s, ErrCorrupt
		}
		if _, e = payload.ReadAt(page, at); e != nil {
			return s, e
		}
		if e = writeFullAt(dev, page[:min(uint64(PageSize), next.Identity.Size-pos)], pos); e != nil {
			return s, e
		}
		at += PageSize
	}
	if e = dev.Sync(); e != nil {
		return s, e
	}
	if e = writeFullAt(dev, header, gen%2*PageSize); e != nil {
		return s, e
	}
	if e = dev.Sync(); e != nil {
		return s, e
	}
	return next, nil
}
