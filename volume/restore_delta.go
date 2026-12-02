// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"crypto/sha256"
	"io"
	"sort"
)

// RestorePatch is one sorted, disjoint changed interval of a migration shadow.
type RestorePatch struct {
	Offset uint64
	Data   []byte
}

func (h *Handle) RestoreDelta(k Key, base [32]byte, info Info, patches []RestorePatch, opts Options) error {
	source := func(yield func(uint64, io.Reader, uint64) error) error {
		for _, patch := range patches {
			if len(patch.Data) == 0 {
				return ErrRange
			}
			if err := yield(patch.Offset, bytes.NewReader(patch.Data), uint64(len(patch.Data))); err != nil {
				return err
			}
		}
		return nil
	}
	return h.RestoreDeltaSource(k, base, info, source, opts)
}

// RestoreDeltaSource hashes the immutable base outside v.mu, receives changed
// extents into their final private locations, and retains every unchanged old
// span. It never buffers or recopies the complete base. Only fenced raw import
// shadows of unchanged logical length accept this trusted operation.
func (h *Handle) RestoreDeltaSource(k Key, base [32]byte, info Info, source ExtentSource, opts Options) error {
	if opts.RequestID != (ID{}) || opts.Compression != nil && *opts.Compression != Raw || !opts.ImportShadow || info.Compression != Raw || info.Deleted {
		return ErrRange
	}
	pin, err := h.PinRead(k, 0, ^uint64(0))
	if err != nil {
		return err
	}
	defer pin.Close()
	if !pin.object.importShadow || pin.info != info {
		return ErrPrecondition
	}
	if err = pin.shadow.precondition(pin.object, opts); err != nil {
		return err
	}
	digest := sha256.New()
	if _, err = pin.WriteTo(digest); err != nil {
		return err
	}
	if !bytes.Equal(digest.Sum(nil), base[:]) || !pin.Valid() {
		return ErrPrecondition
	}
	v, err := h.operationVolume(true)
	if err != nil {
		return err
	}
	if opts.importReservation == nil {
		reservation, err := v.BeginImport(k, info, opts, h.borrowedGuard())
		if err != nil {
			return err
		}
		defer reservation.Abort()
		if source != nil {
			if err = source(func(offset uint64, reader io.Reader, length uint64) error {
				if reader == nil {
					return ErrRange
				}
				child, err := reservation.beginExtentGuarded(offset, length, h.borrowedGuard())
				if err != nil {
					return err
				}
				return child.WriteFrom(reader)
			}); err != nil {
				return err
			}
		}
		if err = reservation.Seal(); err != nil {
			return err
		}
		opts = opts.WithImportReservation(reservation)
	}
	reservation := opts.importReservation
	_, err = withPreparedKeyHandle(h, k, opts.Accepted, ID{}, reservation.preparePublication, reservation.clearPrepared, func(v *Volume) (struct{}, error) {
		run := func() (err error) {
			if !pin.Valid() {
				return ErrPrecondition
			}
			if err = reservation.acquire(v, k, info, opts); err != nil {
				return err
			}
			defer func() { reservation.finish(err == nil) }()
			if busy, e := v.pending(k); e != nil {
				return e
			} else if busy {
				return ErrBusy
			}
			checked := opts
			checked.Compare = nil // bytes were checked against this still-valid immutable base.
			if err = v.precondition(pin.object, checked); err != nil {
				return err
			}
			if reservation.encoded {
				return ErrRange
			}
			tx := v.transaction()
			tx.admissionTag = opts.AdmissionTag
			defer tx.close()
			next, err := tx.adoptImport(reservation)
			if err != nil {
				return err
			}
			for _, span := range pin.object.Spans {
				cursor, end := span.Offset, span.Offset+span.Length
				first := sort.Search(len(reservation.extents), func(i int) bool { part := reservation.extents[i]; return part.offset+part.data.length > cursor })
				keep := func(from, to uint64) {
					if from < to {
						copy := span
						copy.Skip += from - span.Offset
						copy.Offset = from
						copy.Length = to - from
						next = append(next, copy)
					}
				}
				for i := first; i < len(reservation.extents) && reservation.extents[i].offset < end; i++ {
					part := reservation.extents[i]
					keep(cursor, min(end, part.offset))
					cursor = max(cursor, part.offset+part.data.length)
				}
				keep(cursor, end)
			}
			sort.Slice(next, func(i, j int) bool { return next[i].Offset < next[j].Offset })
			object := cloneObject(pin.object)
			object.Spans = next
			object.Info = info
			object.Segmented = object.Segmented || len(next) > 1
			object.dirtyFrom = -1
			releaseUnsharedData(tx, pin.object, object)
			if err = tx.saveObject(k, object); err != nil {
				return err
			}
			if err = tx.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance); err != nil {
				return err
			}
			v.cache.remove(k)
			return nil
		}
		if opts.Accepted {
			return struct{}{}, v.acceptedBuild(run)
		}
		return struct{}{}, run()
	})
	return err
}
