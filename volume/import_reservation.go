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

type encodedImportExtent struct {
	span  dataSpan
	owner *PayloadReservation
}
type importExtent struct {
	offset uint64
	data   *PayloadReservation
}

// ImportReservation stages only real sparse extents in their final native
// allocations. It owns every child until Abort, even after successful adoption.
type ImportReservation struct {
	encoded        bool
	encodedExtents []encodedImportExtent
	arenaUsed      []uint64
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
	if !info.Compression.valid() || info.Deleted && info.Length != 0 || opts.Compression != nil && *opts.Compression != info.Compression {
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
	if opts.Compression != nil {
		c := *opts.Compression
		opts.Compression = &c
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
	if r.encoded || r.sealed || r.info.Deleted || length == 0 || offset > r.info.Length || length > r.info.Length-offset {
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
	opts.Compression = Codec(r.info.Compression)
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
	digest := fingerprint(opSnapshot, r.key, 0, r.info.Length, r.opts, nil)
	flags := byte(0)
	if r.info.Deleted {
		flags = 1
	}
	digest.Write([]byte{flags, byte(r.info.Compression)})
	credit, err := r.v.reserveControl(64 << 10)
	if err != nil {
		return err
	}
	if credit != nil {
		defer credit.Release()
	}
	buffer := make([]byte, 64<<10)
	if r.encoded {
		for i, extent := range r.extents {
			extent.data.mu.Lock()
			extent.data.length = r.arenaUsed[i]
			extent.data.sealed = true
			extent.data.mu.Unlock()
		}
		for _, extent := range r.encodedExtents {
			var header [16]byte
			diskOrder.PutUint64(header[:], extent.span.Offset)
			diskOrder.PutUint64(header[8:], extent.span.Length)
			digest.Write(header[:])
			if r.opts.RequestID != (ID{}) || r.opts.prepare != nil {
				if _, err := io.CopyBuffer(digest, io.NewSectionReader(encodedImportReader{extent}, 0, int64(extent.span.Length)), buffer); err != nil {
					return err
				}
			}
		}
		r.hash = digest
		r.sealed = true
		return nil
	}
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
		encoded := r.encoded
		encodedExtents := r.encodedExtents
		r.mu.Unlock()
		defer func() { r.mu.Lock(); r.readers--; r.releaseIfClosed(); r.mu.Unlock() }()
		if encoded {
			for _, extent := range encodedExtents {
				if err := yield(extent.span.Offset, io.NewSectionReader(encodedImportReader{extent}, 0, int64(extent.span.Length)), extent.span.Length); err != nil {
					return err
				}
			}
			return nil
		}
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
	r.encodedExtents = nil
	r.arenaUsed = nil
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

// AddEncoded preserves one verified native compression chunk. Only its stored
// bytes are reserved; logical holes and skipped bytes consume no extra space.
func (r *ImportReservation) AddEncoded(c EncodedChunk) error { return r.addEncodedGuarded(c, nil) }
func (r *ImportReservation) addEncodedGuarded(c EncodedChunk, guard *stripelock.Guard) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if r.sealed || !r.encoded && len(r.extents) > 0 {
		return ErrPrecondition
	}
	if r.info.Deleted || c.Length == 0 || c.Offset > r.info.Length || c.Length > r.info.Length-c.Offset || c.DecodedLength == 0 || c.DecodedLength > BlockSize || c.Skip > uint64(c.DecodedLength) || c.Length > uint64(c.DecodedLength)-c.Skip || !c.Codec.valid() || c.Codec != Raw && c.Codec != r.info.Compression || len(c.Data) == 0 || len(c.Data) > BlockSize || checksum(c.Data) != c.EncodedCRC {
		return ErrCorrupt
	}
	if len(r.encodedExtents) > 0 {
		last := r.encodedExtents[len(r.encodedExtents)-1].span
		if c.Offset < last.Offset+last.Length {
			return ErrRange
		}
	}
	scratch, err := r.v.reserveControl(uint64(c.DecodedLength)*4 + (1 << 20))
	if err != nil {
		return err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	raw, err := decompressBlock(c.Codec, c.Data, c.DecodedLength)
	if err != nil {
		return err
	}
	if checksum(raw) != c.RawCRC {
		return ErrCorrupt
	}
	metadata, err := r.v.reserveControl(512)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success && metadata != nil {
			metadata.Release()
		}
	}()
	n := uint64(len(c.Data))
	i := len(r.extents) - 1
	if i < 0 || r.extents[i].data.region.n-r.arenaUsed[i] < n {
		opts := r.opts
		opts.RequestID = ID{}
		opts.ExpectedLength = nil
		opts.Compare = nil
		opts.CreateOnly = false
		opts.WholeObject = false
		opts.prepare = nil
		opts.Compression = Codec(Raw)
		opts.Accepted = true
		opts.DeferPayloadPreconditions = true
		size := max(n, uint64(64<<10))
		child, err := r.v.BeginPayload(r.key, PayloadPut, 0, size, opts, nil, guard)
		if err == ErrFull && size != n {
			child, err = r.v.BeginPayload(r.key, PayloadPut, 0, n, opts, nil, guard)
		}
		if err != nil {
			return err
		}
		child.importOwner = r
		r.extents = append(r.extents, importExtent{data: child})
		r.arenaUsed = append(r.arenaUsed, 0)
		i++
	}
	child := r.extents[i].data
	used := r.arenaUsed[i]
	if _, err = child.WriteAt(c.Data, int64(used)); err != nil {
		return err
	}
	span := dataSpan{Offset: c.Offset, Length: c.Length, Skip: c.Skip, Location: child.region.off + used, Stored: n, Capacity: n, Codec: c.Codec, CRC: c.RawCRC, Checksums: uint64(c.DecodedLength)<<32 | uint64(c.EncodedCRC), Direct: true}
	child.mu.Lock()
	child.spans = append(child.spans, span)
	child.mu.Unlock()
	r.arenaUsed[i] += n
	r.encoded = true
	r.encodedExtents = append(r.encodedExtents, encodedImportExtent{span, child})
	r.credits = append(r.credits, metadata)
	success = true
	return nil
}

type encodedImportReader struct{ extent encodedImportExtent }

func (s encodedImportReader) ReadAt(dst []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	span := s.extent.span
	if uint64(off) >= span.Length {
		return 0, io.EOF
	}
	n := min(uint64(len(dst)), span.Length-uint64(off))
	owner := s.extent.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.closed {
		return 0, ErrClosed
	}
	shadow := &Volume{dev: &meteredIO{VolumeIO: reservedReadIO{VolumeIO: owner.v.dev, r: owner}}, limit: owner.limit}
	shadow.memoryBudget.Store(owner.budget)
	span.Offset = 0
	if _, err := shadow.readObjectViewAt(&object{Info: Info{Length: span.Length}, Spans: []dataSpan{span}}, dst[:n], uint64(off)); err != nil {
		return 0, err
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}
