// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"hash"
	"io"
	"sync"
)

type importExtent struct {
	offset uint64
	data   *PayloadReservation
}

// ImportReservation stages only real sparse extents in their final native
// allocations. It owns every child until Abort, even after successful adoption.
type ImportReservation struct {
	requireShadow  bool
	mu             sync.Mutex
	v              *Volume
	key            Key
	info           Info
	opts           Options
	extents        []importExtent
	prefix         []byte
	hash           hash.Hash
	credits        []*memorybudget.Credit
	sealed, closed bool
	uses, readers  int
}

func (v *Volume) BeginImport(k Key, info Info, opts Options, guard *stripelock.Guard) (*ImportReservation, error) {
	if opts.prepare != nil && (opts.RequestID == (ID{}) || opts.prepare.Epoch == 0 || opts.prepare.Sequence == 0 || opts.prepare.SetHash == ([32]byte{})) {
		return nil, ErrRange
	}
	if info.Deleted && info.Length != 0 {
		return nil, ErrRange
	}
	if guard != nil && !guard.Covers(stripelock.Object(k.Bucket, k.Object), true) {
		return nil, ErrPrecondition
	}
	v.mu.RLock()
	err := v.check(false)
	v.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	credit, err := v.reserveControl(uint64(1024 + len(opts.Compare)))
	if err != nil {
		return nil, err
	}
	opts.Compare = bytes.Clone(opts.Compare)
	if opts.ExpectedLength != nil {
		n := *opts.ExpectedLength
		opts.ExpectedLength = &n
	}
	return &ImportReservation{v: v, key: k, info: info, opts: opts, credits: []*memorybudget.Credit{credit}, prefix: fingerprintCurrent(opSnapshot, k, 0, info.Length, opts, nil).Sum(nil)}, nil
}
func (r *ImportReservation) BeginExtent(offset, length uint64) (*PayloadReservation, error) {
	return r.beginExtentGuarded(offset, length, nil)
}
func (r *ImportReservation) beginExtentGuarded(offset, length uint64, guard *stripelock.Guard) (*PayloadReservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.sealed || r.info.Deleted || length == 0 || offset > r.info.Length || length > r.info.Length-offset {
		return nil, ErrRange
	}
	if len(r.extents) > 0 {
		last := r.extents[len(r.extents)-1]
		if offset < last.offset+last.data.length {
			return nil, ErrRange
		}
	}
	credit, err := r.v.reserveControl(128)
	if err != nil {
		return nil, err
	}
	opts := r.opts
	opts.RequestID = ID{}
	opts.ExpectedLength = nil
	opts.Compare = nil
	opts.CreateOnly = false
	opts.WholeObject = false
	opts.prepare = nil
	opts.Accepted = true
	opts.DeferPayloadPreconditions = true
	child, err := r.v.BeginPayload(r.key, PayloadPut, 0, length, opts, nil, guard)
	if err != nil {
		if credit != nil {
			credit.Release()
		}
		return nil, err
	}
	child.importOwner = r
	r.credits = append(r.credits, credit)
	r.extents = append(r.extents, importExtent{offset, child})
	return child, nil
}
func (r *ImportReservation) Seal() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if r.sealed {
		return nil
	}
	digest := fingerprintCurrent(opSnapshot, r.key, 0, r.info.Length, r.opts, nil)
	flags := byte(0)
	if r.info.Deleted {
		flags = 1
	}
	digest.Write([]byte{flags, 0})
	credit, err := r.v.reserveControl(64 << 10)
	if err != nil {
		return err
	}
	if credit != nil {
		defer credit.Release()
	}
	buffer := make([]byte, 64<<10)
	for _, extent := range r.extents {
		if err := extent.data.Seal(); err != nil {
			return err
		}
		var header [16]byte
		diskOrder.PutUint64(header[:], extent.offset)
		diskOrder.PutUint64(header[8:], extent.data.length)
		digest.Write(header[:])
		if r.opts.RequestID != (ID{}) || r.opts.prepare != nil {
			if _, err := io.CopyBuffer(digest, io.NewSectionReader(extent.data, 0, int64(extent.data.length)), buffer); err != nil {
				return err
			}
		}
	}
	r.hash = digest
	r.sealed = true
	return nil
}
func (o Options) WithImportReservation(r *ImportReservation) Options {
	o.importReservation = r
	return o
}
func (r *ImportReservation) Volume() *Volume { return r.v }

// Source lends immutable replayable extent readers without retaining a mutex
// across the consumer or any network wait. Sparse gaps are never materialized.
func (r *ImportReservation) Source() ExtentSource {
	return func(yield func(uint64, io.Reader, uint64) error) error {
		r.mu.Lock()
		if r.closed || !r.sealed {
			r.mu.Unlock()
			return ErrClosed
		}
		r.readers++
		extents := r.extents
		r.mu.Unlock()
		defer func() { r.mu.Lock(); r.readers--; r.releaseIfClosed(); r.mu.Unlock() }()
		for _, extent := range extents {
			if err := yield(extent.offset, io.NewSectionReader(extent.data, 0, int64(extent.data.length)), extent.data.length); err != nil {
				return err
			}
		}
		return nil
	}
}
func (r *ImportReservation) Abort() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.releaseIfClosed()
	return nil
}
func (r *ImportReservation) releaseIfClosed() {
	if !r.closed || r.uses != 0 || r.readers != 0 {
		return
	}
	for _, extent := range r.extents {
		extent.data.Abort()
	}
	r.extents = nil
	for _, credit := range r.credits {
		if credit != nil {
			credit.Release()
		}
	}
	r.credits = nil
	r.hash = nil
	r.opts = Options{}
	r.prefix = nil
}
func (r *ImportReservation) acquire(v *Volume, k Key, info Info, opts Options) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if !r.sealed || r.v != v || r.key != k || r.info != info || !bytes.Equal(r.prefix, fingerprintCurrent(opSnapshot, k, 0, info.Length, opts, nil).Sum(nil)) || (opts.RequestID != r.opts.RequestID && opts.RequestID != (ID{})) {
		return ErrPrecondition
	}
	for i, extent := range r.extents {
		child := extent.data
		if err := child.acquireForImport(r); err != nil {
			for _, prior := range r.extents[:i] {
				prior.data.finish(false)
			}
			return err
		}
	}
	r.uses++
	return nil
}
func (r *ImportReservation) finish(published bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, extent := range r.extents {
		extent.data.finish(published)
	}
	r.uses--
	r.releaseIfClosed()
}
func (t *transaction) adoptImport(r *ImportReservation) ([]dataSpan, error) {
	var spans []dataSpan
	for _, extent := range r.extents {
		next, err := t.adoptPayload(extent.data, extent.offset)
		if err != nil {
			return nil, err
		}
		spans = append(spans, next...)
	}
	return spans, nil
}

func (r *PayloadReservation) acquireForImport(owner *ImportReservation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if r.importOwner != owner || !r.sealed || r.failed != nil {
		return ErrPrecondition
	}
	r.uses++
	return nil
}

func (h *Handle) restoreWithImport(k Key, info Info, source ExtentSource, opts Options) error {
	v, err := h.operationVolume(true)
	if err != nil {
		return err
	}
	inherited := h.borrowedGuard()
	if opts.importReservation == nil {
		reservation, err := v.BeginImport(k, info, opts, inherited)
		if err != nil {
			return err
		}
		defer reservation.Abort()
		if source != nil {
			if err = source(func(offset uint64, reader io.Reader, length uint64) error {
				if reader == nil {
					return ErrRange
				}
				extent, err := reservation.beginExtentGuarded(offset, length, inherited)
				if err != nil {
					return err
				}
				return extent.WriteFrom(reader)
			}); err != nil {
				return err
			}
		}
		if err = reservation.Seal(); err != nil {
			return err
		}
		opts = opts.WithImportReservation(reservation)
	}
	_, err = withPreparedKeyHandle(h, k, opts.Accepted, opts.RequestID, opts.importReservation.preparePublication, opts.importReservation.clearPrepared, func(v *Volume) (struct{}, error) {
		run := func() error { return v.restoreLocked(k, info, nil, opts, true) }
		if opts.Accepted {
			return struct{}{}, v.acceptedBuild(run)
		}
		return struct{}{}, run()
	})
	return err
}
