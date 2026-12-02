// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"hash"
	"io"
	"math"
	"sort"
)

// BodyRange references decoded logical bytes either from the newly received
// body, or from the prior serialized object at this same stable Key.
type BodyRange struct {
	Body           bool
	Offset, Length uint64
}

// SetComposition builds a generic opaque same-key splice without rewriting old
// payload. The reservation retains independent ownership of prior until it is closed.
// Publication rechecks prior.Valid under the object's guard. Full ordinary PUT
// fingerprints are retained: old bytes are read/hash-checked off the mutex.
func (r *PayloadReservation) SetComposition(prefix []byte, prior *PinnedRead, ranges []BodyRange, opts Options) error {
	if prior == nil || prior.Key() != r.key || prior.registry != r.v.readPins || prior.offset != 0 || !prior.Valid() {
		return ErrPrecondition
	}
	owned, err := prior.retainForReservation(r.budget)
	if err != nil {
		return err
	}
	retained := false
	defer func() {
		if !retained {
			owned.Close()
		}
	}()
	prior = owned
	if err := r.SetPrefix(prefix, opts); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	prior.mu.Lock()
	defer prior.mu.Unlock()
	if prior.closed || !prior.Valid() {
		return ErrPrecondition
	}
	total := uint64(len(prefix))
	count := 1
	for _, part := range ranges {
		source := prior.object.Spans
		if part.Body {
			source = r.bodySpans
		}
		start := sort.Search(len(source), func(i int) bool { return source[i].Offset+source[i].Length > part.Offset })
		for i := start; i < len(source) && source[i].Offset < part.Offset+part.Length; i++ {
			extra := uint64(1)
			span := source[i]
			if !span.Direct && span.Codec != Raw {
				if span.Stored < 8 {
					return ErrCorrupt
				}
				var header [8]byte
				if err := prior.shadow.readBytes(header[:], span.Location); err != nil {
					return err
				}
				extra = diskOrder.Uint64(header[:])
				if extra == 0 || extra > (span.Stored-8)/32 {
					return ErrCorrupt
				}
			}
			if extra > uint64(math.MaxInt-count) {
				return ErrRange
			}
			count += int(extra)
		}
	}
	if uint64(count) > (^uint64(0)-512)/160 {
		return ErrRange
	}
	var credit *memorybudget.Credit
	if r.budget != nil {
		var ok bool
		credit, ok = reserveRetained(r.budget, uint64(count)*160+512)
		if !ok {
			return ErrWritebackPressure
		}
	}
	installed := false
	defer func() {
		if !installed && credit != nil {
			credit.Release()
		}
	}()
	spans := make([]dataSpan, 0, count)
	// Legacy expansion creates a temporary descriptor array in addition to
	// the retained composition slice. Its decode lease ends with this call.
	scope := prior.shadow.newMetadataLease()
	previousLease := prior.shadow.metadataLease
	prior.shadow.metadataLease = scope
	defer func() { prior.shadow.metadataLease = previousLease; scope.close() }()
	if len(prefix) > 0 {
		spans = append(spans, r.spans[0])
	}
	for _, part := range ranges {
		length, source := prior.object.Info.Length, prior.object.Spans
		if part.Body {
			length, source = r.bodyLength, r.bodySpans
		}
		if part.Offset > length || part.Length > length-part.Offset || part.Length > math.MaxInt64 || total > math.MaxInt64-part.Length {
			return ErrRange
		}
		stop := part.Offset + part.Length
		start := sort.Search(len(source), func(i int) bool { return source[i].Offset+source[i].Length > part.Offset })
		for i := start; i < len(source) && source[i].Offset < stop; i++ {
			span := source[i]
			from, to := max(part.Offset, span.Offset), min(stop, span.Offset+span.Length)
			if from >= to {
				continue
			}
			if !span.Direct && span.Codec != Raw { // Legacy packed chunk tables are expanded read-only.
				shadow := prior.shadow
				if part.Body {
					shadow = &Volume{dev: &meteredIO{VolumeIO: reservedReadIO{VolumeIO: r.v.dev, r: r}}, limit: r.limit}
					shadow.memoryBudget.Store(r.budget)
					shadow.metadataLease = scope
				}
				chunks, err := shadow.packedChunkReferences(span)
				if err != nil {
					return err
				}
				for _, chunk := range chunks {
					a, b := max(from, chunk.Offset), min(to, chunk.Offset+chunk.Length)
					if a < b {
						chunk.Skip += a - chunk.Offset
						chunk.Offset = total + a - part.Offset
						chunk.Length = b - a
						spans = append(spans, chunk)
					}
				}
			} else {
				span.Skip += from - span.Offset
				span.Offset = total + from - part.Offset
				span.Length = to - from
				spans = append(spans, span)
			}
		}
		total += part.Length
	}
	previousComposition := r.composition
	r.composition = prior
	r.spans = spans
	r.length = total
	r.prefix = fingerprintCurrent(opPut, r.key, 0, total, opts, nil).Sum(nil)
	digest := fingerprint(opPut, r.key, 0, total, opts, nil)
	if err := r.hashCompositionLocked(digest); err != nil {
		r.composition = previousComposition
		r.spans = nil
		r.failed = err
		return err
	}
	r.hash = digest
	if r.compositionCredit != nil {
		r.compositionCredit.Release()
	}
	r.compositionCredit = credit
	installed = true
	retained = true
	if previousComposition != nil {
		previousComposition.Close()
	}
	return nil
}

func (r *PayloadReservation) hashCompositionLocked(h hash.Hash) error {
	// prior.mu is already held, so route old reads through its immutable resolver
	// directly rather than recursively taking the pin's lifetime mutex.
	shadow := &Volume{dev: &meteredIO{VolumeIO: compositionReadIO{VolumeIO: r.v.dev, r: r}}, limit: r.limit}
	shadow.memoryBudget.Store(r.budget)
	object := &object{Info: Info{Length: r.length}, Spans: r.spans}
	return shadow.hashObjectViews(h, object)
}

// Reservation hashing borrows the same bounded views as ordinary reads and
// must fund decoder/output workspace before touching each payload chunk.
func (v *Volume) hashObjectViews(h hash.Hash, object *object) error {
	for offset := uint64(0); offset < object.Info.Length; {
		n := min(object.Info.Length-offset, uint64(BlockSize))
		credit, err := v.reserveReadView(object, offset, n)
		if err != nil {
			return err
		}
		view, err := v.objectReadView(object, offset, n)
		if err == nil {
			_, err = view.WriteTo(h)
		}
		if credit != nil {
			credit.Release()
		}
		if err != nil {
			return err
		}
		offset += n
	}
	return nil
}

type compositionReadIO struct {
	VolumeIO
	r *PayloadReservation
}

func (d compositionReadIO) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	at := uint64(off)
	if at >= d.r.region.off && at < d.r.region.off+d.r.region.n {
		if err := d.r.readPhysical(p, at); err != nil {
			return 0, err
		}
		return len(p), nil
	}
	if err := d.r.composition.shadow.readBytes(p, at); err != nil {
		return 0, err
	}
	return len(p), nil
}

var _ io.ReaderAt = compositionReadIO{}
