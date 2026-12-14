// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"hash"
	"hash/crc32"
	"sync/atomic"
)

// A preparedPatch owns private page images and a runtime observation lease. It
// keeps stable physical addresses for bounded ranged edits; no object revision,
// alternate ID, or permanent per-object lock table is created.
type preparedPatch struct {
	parts     []*PayloadReservation
	pages     map[uint64][]byte
	object    *object
	hash      hash.Hash
	valid     *atomic.Bool
	pins      *readPins
	token     uint64
	credit    *memorybudget.Credit
	pageGuard *stripelock.Guard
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
func (v *Volume) prepareRawPatch(k Key, op uint8, offset uint64, data, expected []byte, opts Options, guard *stripelock.Guard) (*preparedPatch, error) {
	if len(data) == 0 || op != opPutRange && op != opCAS && op != opAppend {
		return nil, nil
	}
	if opts.WholeObject || opts.prepare != nil && op != opAppend {
		return nil, nil
	}
	if opts.RequestID != (ID{}) {
		v.mu.RLock()
		_, found, err := v.loadDedupe(opts.RequestID)
		v.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		if found {
			return nil, nil
		} // ordinary mutator validates the full replay fingerprint
	}

	pin, err := v.PinRead(k, 0, 0, guard)
	if err == ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	old := pin.object
	if old.Inline {
		if op == opAppend || offset > old.Info.Length || uint64(len(data)) > old.Info.Length-offset {
			return nil, nil
		}
		if err := pin.shadow.precondition(old, opts); err != nil {
			return nil, err
		}
		if op == opCAS {
			equal, err := pin.shadow.compareObjectZeroExtended(old, offset, expected)
			if err != nil {
				return nil, err
			}
			if !equal {
				return nil, ErrPrecondition
			}
		}
		payload := make([]byte, old.Info.Length)
		if err := pin.shadow.readObject(old, payload, 0); err != nil {
			return nil, err
		}
		copy(payload[offset:], data)
		token := v.readPins.add(nil)
		valid := v.readPins.bind(token, k)
		if !pin.Valid() || !valid.Load() {
			v.readPins.release(token)
			return nil, ErrBusy
		}
		patch := &preparedPatch{pins: v.readPins, token: token, valid: valid, object: cloneObject(old)}
		patch.object.InlineData, patch.object.Spans = payload, nil
		if opts.RequestID != (ID{}) {
			patch.hash = fingerprint(op, k, offset, uint64(len(data)), opts, expected)
			patch.hash.Write(data)
		}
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
		return v.prepareArenaAppend(pin, k, data, opts, guard, old)
	}

	if offset > old.Info.Length || uint64(len(data)) > old.Info.Length-offset {
		return nil, nil
	}
	var touched []dataSpan
	cursor := offset
	end := offset + uint64(len(data))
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
		touched = append(touched, span)
		cursor = stop
		from := span.Location + span.Skip + start - span.Offset
		until := span.Location + span.Skip + stop - span.Offset
		for page := from / PageSize * PageSize; page < until; page += PageSize {
			if index := physicalStripe(pin.shadow.sb.Identity.VolumeID, page); !guard.Covers(index, true) {
				set.Add(index, true)
				required = append(required, index)
			}
		}
		if span.Checksums != 0 {
			first := (span.Skip + start - span.Offset) / BlockSize
			last := (span.Skip + stop - span.Offset - 1) / BlockSize
			for page := (span.Checksums + first*4) / PageSize * PageSize; page < span.Checksums+last*4+4; page += PageSize {
				if index := physicalStripe(pin.shadow.sb.Identity.VolumeID, page); !guard.Covers(index, true) {
					set.Add(index, true)
					required = append(required, index)
				}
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
	if err := pin.shadow.precondition(old, opts); err != nil {
		return nil, err
	}
	if op == opCAS {
		equal, err := pin.shadow.compareObjectZeroExtended(old, offset, expected)
		if err != nil {
			return nil, err
		}
		if !equal {
			return nil, ErrPrecondition
		}
	}
	cost := uint64((len(data)+2*PageSize-1)/PageSize+len(touched)*2)*PageSize + 65536 + uint64(len(old.Spans))*160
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
	pin.shadow.operationGuard = pageGuard
	pin.shadow.operationParentGuard = guard
	next := cloneObject(old)
	source := bytes.NewReader(data)
	for i := range next.Spans {
		span := &next.Spans[i]
		start, stop := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if start >= stop {
			continue
		}
		if err := t.patchRaw(span, start-span.Offset, stop-start, source); err != nil {
			return nil, err
		}
	}
	patch.pages = t.pages
	patch.object = next
	if opts.RequestID != (ID{}) {
		patch.hash = fingerprint(op, k, offset, uint64(len(data)), opts, expected)
		patch.hash.Write(data)
	}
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
	if err := pin.shadow.precondition(old, opts); err != nil {
		return nil, err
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
	next := cloneObject(old)
	tail := &next.Spans[len(next.Spans)-1]
	tail.Stored += uint64(len(data))
	tail.Length += uint64(len(data))
	tail.CRC = crc32.Update(last.CRC, crcTable, data)
	next.Segmented = true
	patch.pages = t.pages
	patch.object = next
	patch.hash = fingerprint(opAppend, k, 0, uint64(len(data)), opts, nil)
	patch.hash.Write(data)
	success = true
	return patch, nil
}
