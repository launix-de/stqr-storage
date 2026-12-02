// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"hash/crc32"
	"io"
)

// BeginBody leaves bounded leading room before the page-aligned final body.
// WriteAt and ReadBodyAt address the body. SetPrefix binds an opaque prefix and
// final native predicates/identity; neither this layer nor the daemon parses it.
func (v *Volume) BeginBody(k Key, bodyLength, maxPrefix uint64, opts Options, guard *stripelock.Guard) (*PayloadReservation, error) {
	if maxPrefix > ^uint64(0)-(PageSize-1) {
		return nil, ErrRange
	}
	room := (maxPrefix + PageSize - 1) / PageSize * PageSize
	total, err := add(bodyLength, room)
	if err != nil {
		return nil, err
	}
	total, err = add(total, 4)
	if err != nil {
		return nil, err
	}
	original := opts
	opts.Compression = Codec(Raw)
	opts.alignedPayload = true
	r, err := v.BeginPayload(k, PayloadPut, 0, total, opts, nil, guard)
	if err != nil {
		return nil, err
	}
	r.bodyMode = true
	r.bodyLength = bodyLength
	r.prefixLimit = maxPrefix
	r.bodyStart = r.region.off + room
	r.payloadStart = r.bodyStart
	r.length = bodyLength
	r.opts = original
	r.codec = Raw
	if original.Compression != nil {
		r.codec = *original.Compression
	}
	return r, nil
}
func (r *PayloadReservation) Length() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.length }
func (r *PayloadReservation) BodyLength() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.bodyMode {
		return r.bodyLength
	}
	return r.length
}
func (r *PayloadReservation) ReadBodyAt(dst []byte, offset int64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.bodyMode {
		return r.readAtLocked(dst, offset)
	}
	if r.closed {
		return 0, ErrClosed
	}
	if offset < 0 {
		return 0, ErrRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(offset) >= r.bodyLength {
		return 0, io.EOF
	}
	n := min(uint64(len(dst)), r.bodyLength-uint64(offset))
	if !r.bodySealed {
		if !covered(r.written, uint64(offset), n) {
			return 0, ErrPrecondition
		}
		if err := r.readPhysical(dst[:n], r.bodyStart+uint64(offset)); err != nil {
			return 0, err
		}
	} else {
		if err := r.readSpans(dst[:n], uint64(offset), r.bodySpans); err != nil {
			return 0, err
		}
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}
func (r *PayloadReservation) readSpans(dst []byte, offset uint64, spans []dataSpan) error {
	shadow := &Volume{dev: &meteredIO{VolumeIO: reservedReadIO{VolumeIO: r.v.dev, r: r}}, limit: r.limit}
	done := uint64(0)
	for _, span := range spans {
		if offset >= span.Offset+span.Length {
			continue
		}
		if offset < span.Offset {
			return ErrCorrupt
		}
		n := min(uint64(len(dst))-done, span.Length-(offset-span.Offset))
		if err := shadow.readSpan(span, dst[done:done+n], offset-span.Offset); err != nil {
			return err
		}
		offset += n
		done += n
		if done == uint64(len(dst)) {
			return nil
		}
	}
	if len(dst) == 0 {
		return nil
	}
	return io.ErrUnexpectedEOF
}
func (r *PayloadReservation) sealBodyLocked() error {
	if r.bodySealed {
		return nil
	}
	if err := r.sealLocked(); err != nil {
		return err
	}
	r.bodySpans = append([]dataSpan(nil), r.spans...)
	r.bodyChecksum = r.checksumRegion
	r.bodySealed = true
	return nil
}

// SetPrefix may be repeated after a failed conditional publication. The body
// remains encoded once at the same final addresses. A codec change is an explicit
// retry error; old encoded bytes are never reinterpreted under a new policy.
func (r *PayloadReservation) SetPrefix(prefix []byte, opts Options) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.bodyMode || r.closed || r.published || r.uses != 0 {
		return ErrPrecondition
	}
	if uint64(len(prefix)) > r.prefixLimit {
		return ErrRange
	}
	codec := r.codec
	if opts.Compression != nil {
		codec = *opts.Compression
	}
	if !codec.valid() {
		return ErrRange
	}
	if r.bodySealed && codec != r.codec {
		return ErrPrecondition
	}
	r.codec = codec
	if err := r.sealBodyLocked(); err != nil {
		return err
	}
	start := r.bodyStart - uint64(len(prefix))
	if err := r.writePhysical(prefix, start); err != nil {
		return err
	}
	spans := make([]dataSpan, 0, len(r.bodySpans)+1)
	checksumRegion := r.bodyChecksum
	if len(prefix) > 0 {
		span := dataSpan{Location: start, Length: uint64(len(prefix)), Stored: uint64(len(prefix)), Capacity: uint64(len(prefix)), Codec: Raw}
		if len(prefix) <= BlockSize {
			span.CRC = crc32.Checksum(prefix, crcTable)
		} else {
			count := (len(prefix) + BlockSize - 1) / BlockSize
			table := make([]byte, count*4)
			for i := 0; i < count; i++ {
				diskOrder.PutUint32(table[i*4:], checksum(prefix[i*BlockSize:min(len(prefix), (i+1)*BlockSize)]))
			}
			off := r.bodyStart + r.bodyLength + checksumRegion.n
			if err := r.writePhysical(table, off); err != nil {
				return err
			}
			span.Checksums = off
			if checksumRegion.n == 0 {
				checksumRegion = allocation{off, uint64(len(table)), true}
			} else {
				checksumRegion.n += uint64(len(table))
			}
		}
		spans = append(spans, span)
	}
	for _, body := range r.bodySpans {
		body.Offset += uint64(len(prefix))
		spans = append(spans, body)
	}
	opts.Compare = append([]byte(nil), opts.Compare...)
	if opts.ExpectedLength != nil {
		n := *opts.ExpectedLength
		opts.ExpectedLength = &n
	}
	if opts.Compression != nil {
		c := *opts.Compression
		opts.Compression = &c
	}
	r.opts = opts
	r.length = uint64(len(prefix)) + r.bodyLength
	r.prefix = fingerprintCurrent(opPut, r.key, 0, r.length, opts, nil).Sum(nil)
	r.spans = spans
	r.checksumRegion = checksumRegion
	r.prefixBound = true
	r.payloadStart = start
	r.sealed = true
	r.knownReplay = false
	h := fingerprint(opPut, r.key, 0, r.length, opts, nil)
	h.Write(prefix)
	shadow := &Volume{dev: &meteredIO{VolumeIO: reservedReadIO{VolumeIO: r.v.dev, r: r}}, limit: r.limit}
	bodyObject := &object{Info: Info{Length: r.bodyLength}, Spans: r.bodySpans}
	for off := uint64(0); off < r.bodyLength; {
		n := min(r.bodyLength-off, uint64(BlockSize))
		view, err := shadow.objectReadView(bodyObject, off, n)
		if err != nil {
			r.failed = err
			return err
		}
		if _, err = view.WriteTo(h); err != nil {
			return err
		}
		off += n
	}
	r.hash = h
	return nil
}
