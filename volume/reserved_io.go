// SPDX-License-Identifier: GPL-3.0-only
package volume

// Final reservations own complete aligned pages while unpublished. Partial
// transfers use one bounded aligned buffer, never a second object-sized area.
func (r *PayloadReservation) scratchPage() ([]byte, error) {
	if r.scratch != nil {
		return r.scratch, nil
	}
	if r.budget != nil {
		credit, ok := r.budget.TryReserve(nil, PageSize)
		if !ok {
			return nil, ErrWritebackPressure
		}
		r.credits = append(r.credits, credit)
	}
	r.scratch = make([]byte, PageSize)
	return r.scratch, nil
}
func (r *PayloadReservation) readPhysical(dst []byte, off uint64) error {
	for len(dst) > 0 {
		if r.headBase != 0 && off >= r.headBase && off < r.headBase+PageSize {
			if r.head == nil {
				return ErrPrecondition
			}
			n := min(len(dst), int(r.headBase+PageSize-off))
			copy(dst[:n], r.head[off-r.headBase:])
			dst = dst[n:]
			off += uint64(n)
			continue
		}
		if r.composition != nil && (off < r.region.off || off >= r.region.off+r.region.n) {
			p := r.composition
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				return ErrClosed
			}
			err := p.shadow.readBytes(dst, off)
			p.mu.Unlock()
			return err
		}
		if r.tailBase != 0 && off >= r.tailBase {
			if r.tail == nil {
				return ErrPrecondition
			}
			n := copy(dst, r.tail[off-r.tailBase:])
			if n != len(dst) {
				return ErrRange
			}
			return nil
		}
		if r.tailBase != 0 && off+uint64(len(dst)) > r.tailBase {
			n := r.tailBase - off
			if err := r.readPhysical(dst[:n], off); err != nil {
				return err
			}
			dst = dst[n:]
			off += n
			continue
		}
		at := off % PageSize
		if at == 0 && len(dst) >= PageSize {
			n := len(dst) / PageSize * PageSize
			if err := readFullAt(r.v.dev, dst[:n], off); err != nil {
				return err
			}
			off += uint64(n)
			dst = dst[n:]
			continue
		}
		page, err := r.scratchPage()
		if err != nil {
			return err
		}
		base := off - at
		if err = readFullAt(r.v.dev, page, base); err != nil {
			return err
		}
		n := min(len(dst), PageSize-int(at))
		copy(dst[:n], page[at:at+uint64(n)])
		dst = dst[n:]
		off += uint64(n)
	}
	return nil
}
func (r *PayloadReservation) writePhysical(src []byte, off uint64) error {
	// The free tree may have advanced past a published read that is still
	// resolving its descriptor. Let that reader register its exact physical
	// pin before writing into an allocation reclaimed since this reservation's
	// publication cut. A pin acquired afterward cannot refer to this free
	// allocation, and an active pin forces the caller to retry the reservation.
	if !r.priorReadsWaited {
		for _, done := range r.v.lookupEpochs.before(r.readEpoch) {
			<-done
		}
		r.priorReadsWaited = true
	}
	for len(src) > 0 {
		if r.headBase != 0 && off >= r.headBase && off < r.headBase+PageSize {
			if r.head == nil {
				if r.budget != nil {
					credit, ok := r.budget.TryReserve(nil, PageSize)
					if !ok {
						return ErrWritebackPressure
					}
					r.credits = append(r.credits, credit)
				}
				r.head = make([]byte, PageSize)
			}
			n := min(len(src), int(r.headBase+PageSize-off))
			copy(r.head[off-r.headBase:], src[:n])
			src = src[n:]
			off += uint64(n)
			continue
		}
		if r.tailBase != 0 && off >= r.tailBase {
			if r.tail == nil {
				if r.budget != nil {
					credit, ok := r.budget.TryReserve(nil, PageSize)
					if !ok {
						return ErrWritebackPressure
					}
					r.credits = append(r.credits, credit)
				}
				r.tail = make([]byte, PageSize)
			}
			n := copy(r.tail[off-r.tailBase:], src)
			if n != len(src) {
				return ErrRange
			}
			return nil
		}
		if r.tailBase != 0 && off+uint64(len(src)) > r.tailBase {
			n := r.tailBase - off
			if err := r.writePhysical(src[:n], off); err != nil {
				return err
			}
			src = src[n:]
			off += n
			continue
		}
		at := off % PageSize
		if at == 0 && len(src) >= PageSize {
			n := len(src) / PageSize * PageSize
			if len(r.v.readPins.overlaps(off, uint64(n), ^uint64(0))) != 0 {
				return ErrBusy
			}
			if err := writeFullAt(r.v.dev, src[:n], off); err != nil {
				return err
			}
			off += uint64(n)
			src = src[n:]
			continue
		}
		page, err := r.scratchPage()
		if err != nil {
			return err
		}
		base := off - at
		if err = readFullAt(r.v.dev, page, base); err != nil {
			return err
		}
		n := min(len(src), PageSize-int(at))
		copy(page[at:at+uint64(n)], src[:n])
		if len(r.v.readPins.overlaps(base, PageSize, ^uint64(0))) != 0 {
			return ErrBusy
		}
		if err = writeFullAt(r.v.dev, page, base); err != nil {
			return err
		}
		src = src[n:]
		off += uint64(n)
	}
	return nil
}

// A sealed but unpublished reservation has one private partial-page image.
// Readers (including replication and hashing) resolve that image before disk.
type reservedReadIO struct {
	VolumeIO
	r *PayloadReservation
}

func (d reservedReadIO) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if err := d.r.readPhysical(p, uint64(off)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (d reservedReadIO) borrowAt(off uint64, n int) ([]byte, int, error) {
	if d.r.composition != nil && (off < d.r.region.off || off >= d.r.region.off+d.r.region.n) {
		return d.r.composition.shadow.visibleBorrow(off, n)
	}
	if d.r.headBase != 0 && off >= d.r.headBase && off < d.r.headBase+PageSize {
		if d.r.head == nil {
			return nil, 0, ErrPrecondition
		}
		n = min(n, int(d.r.headBase+PageSize-off), int(d.r.region.off+d.r.region.n-off))
		return d.r.head[off-d.r.headBase : off-d.r.headBase+uint64(n)], n, nil
	}
	if d.r.tailBase != 0 && off >= d.r.tailBase && off < d.r.region.off+d.r.region.n {
		if d.r.tail == nil {
			return nil, 0, ErrPrecondition
		}
		n = min(n, int(d.r.region.off+d.r.region.n-off))
		return d.r.tail[off-d.r.tailBase : off-d.r.tailBase+uint64(n)], n, nil
	}
	if d.r.tailBase != 0 && off < d.r.tailBase {
		n = min(n, int(d.r.tailBase-off))
	}
	return d.r.v.dev.(*meteredIO).borrowAt(off, n)
}
func (v *Volume) visibleBorrow(off uint64, n int) ([]byte, int, error) {
	b, read, _, err := v.visibleRegion(off, n)
	return b, read, err
}
