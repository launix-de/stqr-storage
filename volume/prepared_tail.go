// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// Capture the latest packed neighbour page off the metadata mutex. Its short
// physical stripe capability is transferred to publication, then dropped before
// any durability/replica wait. The actual incoming bytes remain independently
// readable in r.tail for replication and conditional retries.
func (r *PayloadReservation) prepareTail(guard *stripelock.Guard) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearPreparedTail()
	if r.closed {
		return ErrClosed
	}
	if r.published || r.tail == nil && r.head == nil {
		return nil
	}
	if guard == nil || !guard.Covers(stripelock.Object(r.key.Bucket, r.key.Object), true) {
		return ErrPrecondition
	}
	var want stripelock.Set
	var required []stripelock.Index
	id := r.v.Identity().VolumeID
	for _, page := range []struct {
		base uint64
		data []byte
	}{{r.headBase, r.head}, {r.tailBase, r.tail}} {
		if page.data != nil {
			index := physicalStripe(id, page.base)
			if !guard.Covers(index, true) {
				want.Add(index, true)
				required = append(required, index)
			}
		}
	}
	own := stripelock.Acquire(stripelock.Set{})
	if !own.TryExtend(want) {
		own.Close()
		return &StripeRequirementsError{Writes: required}
	}
	count := 0
	if r.head != nil {
		count++
	}
	if r.tail != nil {
		count++
	}
	var credit *memorybudget.Credit
	if r.budget != nil {
		var ok bool
		credit, ok = reserveRetained(r.budget, uint64(count)*(PageSize+128))
		if !ok {
			own.Close()
			return ErrWritebackPressure
		}
	}
	state, err := r.v.acquirePublishedRead()
	if err != nil {
		own.Close()
		if credit != nil {
			credit.Release()
		}
		return err
	}
	defer state.release()
	if err = state.view.check(false); err == nil && (state.view.mappingMaintenance != 0 || state.view.sb.Moving) {
		err = ErrBusy
	}
	prepare := func(base uint64, input []byte) ([]byte, error) {
		if input == nil {
			return nil, nil
		}
		page, err := state.view.readPage(base)
		if err != nil {
			return nil, err
		}
		from, to := max(base, r.region.off), min(base+PageSize, r.region.off+r.region.n)
		copy(page[from-base:to-base], input[from-base:to-base])
		return page, nil
	}
	var head, tail []byte
	if err == nil {
		head, err = prepare(r.headBase, r.head)
	}
	if err == nil {
		tail, err = prepare(r.tailBase, r.tail)
	}
	if err != nil {
		own.Close()
		if credit != nil {
			credit.Release()
		}
		return err
	}
	r.preparedHead = head
	r.preparedTail = tail
	r.preparedTailGuard = own
	r.preparedTailCredit = credit
	return nil
}

func (r *PayloadReservation) clearPreparedTail() {
	if r.preparedTailGuard != nil {
		r.preparedTailGuard.Close()
		r.preparedTailGuard = nil
	}
	r.preparedTail = nil
	r.preparedHead = nil
	if r.preparedTailCredit != nil {
		r.preparedTailCredit.Release()
		r.preparedTailCredit = nil
	}
}
func (r *ImportReservation) preparePublication(guard *stripelock.Guard) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || !r.sealed {
		return ErrClosed
	}
	for _, extent := range r.extents {
		if err := extent.data.prepareTail(guard); err != nil {
			for _, part := range r.extents {
				part.data.mu.Lock()
				part.data.clearPreparedTail()
				part.data.mu.Unlock()
			}
			return err
		}
	}
	return nil
}

func (r *ImportReservation) clearPrepared() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, extent := range r.extents {
		extent.data.mu.Lock()
		extent.data.clearPreparedTail()
		extent.data.mu.Unlock()
	}
}
