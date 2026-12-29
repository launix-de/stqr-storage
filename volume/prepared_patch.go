// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"hash"
	"io"
	"sync/atomic"
)

// WithImmutableFrame allows accepted writes to retain an input frame whose
// backing array is never modified or pooled. Pass the entire allocation from
// offset zero, including any protocol header. Ordinary callers omit this.
func (o Options) WithImmutableFrame(frame []byte) Options {
	o.immutableFrame = frame
	return o
}

// Keep packed neighbours on either edge in private page images. Only
// the aligned interior can be installed as one immutable extent.
func patchInterior(off, length uint64) (head, full uint64) {
	head = min(length, -off&(PageSize-1))
	return head, (length - head) / PageSize * PageSize
}

type frameRange struct {
	off    uint64
	data   []byte
	charge int
}

func (b frameRange) stage(v *Volume) error {
	owner := &retainedPage{uid: retainedPageSequence.Add(1), backing: b.charge}
	if pool := v.stageStore.pool; pool != nil {
		var ok bool
		owner.credit, ok = reserveRetained(pool, uint64(b.charge))
		if !ok {
			return ErrWritebackPressure
		}
	}
	// One charge spans the entire allocation until the last page, checkpoint
	// or read pin releases it, even after a partial overwrite.
	owner.retain()
	defer owner.release()
	// One predecessor proves whether the complete range is protected by
	// the old checkpoint. Only mixed or baseline-free ranges need individual
	// direct-write eligibility checks.
	g := v.deferred
	last := b.off + uint64(len(b.data)) - 1
	free, found, err := treeNeighbor(func(off uint64) (treeNode, error) { return g.baselineNode(v, off) }, g.baseFreeRoot, spaceKey(last), false)
	if err != nil {
		return err
	}
	if !found || keyOffset(free.key)+free.value <= b.off {
		s := v.stageStore
		n := len(b.data) / PageSize
		if n > s.limit-s.held {
			return ErrWritebackPressure
		}
		if err := editExtent(&s.root, b.off, b.data, dirtyProtected, owner, s.pool); err != nil {
			return err
		}
		s.held += n
		s.count += uint64(n)
		return nil
	}
	for len(b.data) > 0 {
		if err := v.stagePage(b.data[:PageSize:PageSize], b.off, owner); err != nil {
			return err
		}
		b.off += PageSize
		b.data = b.data[PageSize:]
	}
	return nil
}

// A preparedPatch owns private page images and a runtime observation lease. It
// keeps stable physical addresses for bounded ranged edits; no object revision,
// alternate ID, or permanent per-object lock table is created.
type preparedPatch struct {
	firstRange [1]frameRange
	ranges     []frameRange
	parts      []*PayloadReservation
	pages      map[uint64][]byte
	object     *object
	hash       hash.Hash
	valid      *atomic.Bool
	pins       *readPins
	token      uint64
	credit     *memorybudget.Credit
	pageGuard  *stripelock.Guard
}

func (p *preparedPatch) close() {
	if p == nil {
		return
	}
	for _, part := range p.parts {
		part.Abort()
	}
	p.parts = nil
	p.pageGuard.Close()
	p.pins.release(p.token)
	if p.credit != nil {
		p.credit.Release()
	}
}

// Both local publication and decided replicas transfer ownership of the
// page guards and the same prepaid redo images to their transaction.
func (t *transaction) adoptPatch(p *preparedPatch) error {
	t.pageGuard, p.pageGuard = p.pageGuard, nil
	t.ranges = p.ranges
	if len(t.pages) == 0 && len(p.pages) > 1 {
		t.pages = make(map[uint64][]byte, len(p.pages))
	}
	for off, page := range p.pages {
		if t.prepaidPages == nil {
			t.prepaidPages = make(map[uint64]bool, len(p.pages))
		}
		t.prepaidPages[off] = true
		t.pages[off] = page
	}
	for _, part := range p.parts {
		if _, err := t.adoptPayload(part, 0); err != nil {
			return err
		}
	}
	return nil
}

func physicalStripe(id ID, page uint64) stripelock.Index {
	return stripelock.Page(id, page/PageSize)
}

// All packed-page editors honor this nonblocking extension. A conflicting
// preimage preparation causes retry before publication, never a lock-order wait.
func (t *transaction) guardPage(off uint64) error {
	for _, guard := range t.pageGuards {
		if guard.Covers(physicalStripe(t.sb.Identity.VolumeID, off), true) {
			return nil
		}
	}
	if g := t.v.operationParentGuard; g != nil && g.Covers(physicalStripe(t.sb.Identity.VolumeID, off), true) {
		return nil
	}
	if g := t.v.operationGuard; g != nil && g.Covers(physicalStripe(t.sb.Identity.VolumeID, off), true) {
		return nil
	}
	if t.pageGuard == nil {
		t.pageGuard = stripelock.Acquire(stripelock.Set{})
	}
	guard := t.pageGuard
	var set stripelock.Set
	set.Add(physicalStripe(t.sb.Identity.VolumeID, off), true)
	if !guard.TryExtend(set) {
		return &StripeRequirementsError{Writes: []stripelock.Index{physicalStripe(t.sb.Identity.VolumeID, off)}}
	}
	return nil
}

func (v *Volume) prepareRawPatch(k Key, op uint8, offset, length uint64, source io.Reader, expected []byte, opts Options, guard *stripelock.Guard) (*preparedPatch, error) {
	if length == 0 || op != opPut && op != opPutRange && op != opCAS && op != opAppend {
		return nil, nil
	}
	if opts.prepare != nil && op != opAppend {
		return nil, nil
	}
	// The caller checked the request ID under the request stripe before
	// selecting a patch. Replica publication passes no request ID here.
	buffer, local := source.(*bytes.Buffer)
	pin, err := v.pinRead(k, 0, 0, Options{}, guard, local && length <= BlockSize && op != opAppend, nil)
	if err == ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	old := pin.object
	whole := op == opPut || op == opCAS && opts.WholeObject
	if whole && (offset != 0 || length > old.Info.Length) {
		return nil, nil
	}
	if op != opAppend && (offset > old.Info.Length || length > old.Info.Length-offset) {
		return nil, nil
	}
	if err := pin.shadow.precondition(old, opts); err != nil {
		return nil, err
	}
	if op == opCAS {
		if whole && uint64(len(expected)) != old.Info.Length {
			return nil, ErrPrecondition
		}
		equal, err := pin.shadow.compareObject(old, offset, expected)
		if err != nil {
			return nil, err
		}
		if !equal {
			return nil, ErrPrecondition
		}
	}
	if old.Inline {
		if op == opAppend {
			return nil, nil
		}
		payload := make([]byte, old.Info.Length)
		if err := pin.shadow.readObject(old, payload, 0); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(source, payload[offset:offset+length]); err != nil {
			return nil, err
		}
		token := v.readPins.add(nil)
		valid := v.readPins.bind(token, k)
		if !pin.Valid() || !valid.Load() {
			v.readPins.release(token)
			return nil, ErrBusy
		}
		patch := &preparedPatch{pins: v.readPins, token: token, valid: valid, object: cloneObject(old)}
		if whole {
			payload = payload[:length]
		}
		patch.object.InlineData, patch.object.Spans = payload, nil
		return patch, nil
	}
	if objectAliases(old) {
		return nil, nil
	}
	old = cloneObject(old)
	for i := range old.Spans {
		span := &old.Spans[i]
		if span.Direct && span.Skip == 0 && span.Stored == span.Length && span.Checksums>>32 == span.Stored {
			span.Direct = false
			span.Checksums = 0
		}
	}
	if op == opAppend {
		if !local || uint64(buffer.Len()) != length {
			return nil, nil
		}
		return v.prepareArenaAppend(pin, k, buffer.Bytes(), opts, guard, old)
	}
	if whole {
		if old.Segmented || !reusableReplacement(old, length) {
			return nil, nil
		}
		// Do not turn a whole replacement into a wait on an older borrowed
		// payload. Its owner may be waiting for this writer before closing.
		if len(v.readPins.overlaps(old.Spans[0].Location, length, pin.token-1)) != 0 {
			return nil, nil
		}
	}
	var touched, pageCount, fullPages int
	cursor := offset
	end := offset + length
	var set stripelock.Set
	var required []stripelock.Index
	for _, span := range old.Spans {
		start, stop := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if start >= stop {
			continue
		}
		if span.Direct || start > cursor {
			return nil, nil
		}
		if !span.validPayload(pin.shadow.limit) {
			return nil, ErrCorrupt
		}
		touched++
		cursor = stop
		from := span.Location + span.Skip + start - span.Offset
		until := span.Location + span.Skip + stop - span.Offset
		if opts.Accepted && (local || length <= BlockSize) {
			_, full := patchInterior(from, until-from)
			fullPages += int(full / PageSize)
		}
		pageCount += int((until-1)/PageSize - from/PageSize + 1)
		for page := from / PageSize * PageSize; page < until; page += PageSize {
			if index := physicalStripe(pin.shadow.sb.Identity.VolumeID, page); !guard.Covers(index, true) {
				set.Add(index, true)
				required = append(required, index)
			}
		}

	}
	if cursor != end {
		return nil, nil
	}
	pageGuard := stripelock.Acquire(stripelock.Set{})
	if !pageGuard.TryExtend(set) {
		pageGuard.Close()
		return nil, &StripeRequirementsError{Writes: required}
	}
	// The descriptor may have changed before a legacy caller joined the shared
	// pool. The active observation is checked again inside metadata publication.
	token := v.readPins.add(nil)
	valid := v.readPins.bind(token, k)
	patch := &preparedPatch{pins: v.readPins, token: token, valid: valid, pageGuard: pageGuard}
	success := false
	defer func() {
		if !success {
			patch.close()
		}
	}()
	if !pin.Valid() {
		return nil, ErrBusy
	}
	// The decoder exposes the replacement as the final field. Check actual
	// identity again after retries and any routing or COW transformations.
	frame := opts.immutableFrame
	share := local && touched == 1 && fullPages > 0 &&
		uint64(buffer.Len()) == length && len(frame) >= buffer.Len() &&
		&frame[len(frame)-buffer.Len()] == &buffer.Bytes()[0]
	// A borrowed frame is already paid for by the reader. A private extent
	// needs the same preparation credit as the pages it replaces.
	images := pageCount
	if share {
		images -= fullPages
	}
	cost := uint64(images+touched*2)*PageSize + 65536 + uint64(len(old.Spans))*160
	if pool := v.memoryBudget.Load(); pool != nil {
		var ok bool
		patch.credit, ok = pool.TryReserve(nil, cost)
		if !ok {
			return nil, ErrWritebackPressure
		}
	}
	t := pin.shadow.transaction()
	t.prepaid = true
	defer t.close()
	if edges := pageCount - fullPages; edges > 1 {
		t.pages = make(map[uint64][]byte, edges)
	}
	if fullPages > 0 {
		patch.ranges = patch.firstRange[:0]
	}
	next := old // already cloned before normalizing direct spans

	for i := range next.Spans {
		span := &next.Spans[i]
		start, stop := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if start >= stop {
			continue
		}
		at := span.Location + span.Skip + (start - span.Offset)
		// Keep only packed edges in the page map. Copy caller-owned
		// interior bytes once into an immutable extent, or borrow the
		// WebSocket frame when its identity and lifetime are proven.
		head, full := patchInterior(at, stop-start)
		if fullPages > 0 && full > 0 {
			if err := t.patchGuarded(at, head, source); err != nil {
				return nil, err
			}
			body := frameRange{off: at + head}
			if share {
				body.data = buffer.Next(int(full))[:full:full]
				body.charge = cap(frame)
			} else {
				body.data = make([]byte, full)
				body.charge = len(body.data)
				if _, err := io.ReadFull(source, body.data); err != nil {
					return nil, err
				}
			}
			patch.ranges = append(patch.ranges, body)
			at += head + full
			start += head + full
		}
		if err := t.patchGuarded(at, stop-start, source); err != nil {
			return nil, err
		}
	}
	if whole && length < old.Info.Length {
		span := &next.Spans[0]
		span.Length = length
		if err := t.trimRawAllocation(span); err != nil {
			return nil, err
		}
	}
	patch.pages = t.pages
	patch.object = next
	success = true
	return patch, nil
}

func (v *Volume) prepareArenaAppend(pin *PinnedRead, k Key, data []byte, opts Options, guard *stripelock.Guard, old *object) (*preparedPatch, error) {
	if len(old.Spans) == 0 {
		return nil, nil
	}
	last := old.Spans[len(old.Spans)-1]
	if last.Direct || last.Skip != 0 || last.Stored != last.Length || last.Checksums != 0 || last.Offset+last.Length != old.Info.Length || uint64(len(data)) > last.Capacity-last.Stored || last.Stored+uint64(len(data)) > BlockSize {
		return nil, nil
	}
	var set stripelock.Set
	var required []stripelock.Index
	start := last.Location + last.Stored
	end := start + uint64(len(data))
	for page := start / PageSize * PageSize; page < end; page += PageSize {
		if index := physicalStripe(pin.shadow.sb.Identity.VolumeID, page); !guard.Covers(index, true) {
			set.Add(index, true)
			required = append(required, index)
		}
	}
	pageGuard := stripelock.Acquire(stripelock.Set{})
	if !pageGuard.TryExtend(set) {
		pageGuard.Close()
		return nil, &StripeRequirementsError{Writes: required}
	}
	token := v.readPins.add(nil)
	valid := v.readPins.bind(token, k)
	patch := &preparedPatch{pins: v.readPins, token: token, valid: valid, pageGuard: pageGuard}
	success := false
	defer func() {
		if !success {
			patch.close()
		}
	}()
	if !pin.Valid() {
		return nil, ErrBusy
	}
	if pool := v.memoryBudget.Load(); pool != nil {
		var ok bool
		patch.credit, ok = pool.TryReserve(nil, uint64((len(data)+2*PageSize-1)/PageSize)*PageSize+1024+uint64(len(old.Spans))*160)
		if !ok {
			return nil, ErrWritebackPressure
		}
	}
	t := pin.shadow.transaction()
	t.prepaid = true
	defer t.close()
	pin.shadow.operationGuard = pageGuard
	pin.shadow.operationParentGuard = guard
	if err := t.patch(start, data); err != nil {
		return nil, err
	}
	next := old
	tail := &next.Spans[len(next.Spans)-1]
	tail.Stored += uint64(len(data))
	tail.Length += uint64(len(data))
	next.Segmented = true
	patch.pages = t.pages
	patch.object = next
	patch.hash = fingerprintCurrent(opAppend, k, 0, uint64(len(data)), opts, nil)
	patch.hash.Write(data)
	success = true
	return patch, nil
}
