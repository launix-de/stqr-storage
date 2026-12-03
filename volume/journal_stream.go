// SPDX-License-Identifier: GPL-3.0-only
package volume

import "io"

// journalStreamWriter frames a known-size encoding directly into its already
// reserved native journal. It owns one page, never a second copy of the cut.
// Publication of the authenticated anchor remains the caller's final step.
type journalStreamWriter struct {
	v                             *Volume
	start, length, written, frame uint64
	used                          int
	page                          [PageSize]byte
}

func (w *journalStreamWriter) Write(data []byte) (int, error) {
	if uint64(len(data)) > w.length-w.written {
		return 0, ErrCorrupt
	}
	total := 0
	for len(data) > 0 {
		n := copy(w.page[16+w.used:], data)
		w.used += n
		w.written += uint64(n)
		total += n
		data = data[n:]
		if w.used == PageSize-16 || w.written == w.length {
			if w.written < w.length {
				diskOrder.PutUint64(w.page[:], w.start+(w.frame+1)*PageSize)
			}
			diskOrder.PutUint32(w.page[8:], uint32(w.used))
			diskOrder.PutUint32(w.page[12:], checksum(w.page[16:]))
			if err := w.v.rawWrite(w.page[:], w.start+w.frame*PageSize); err != nil {
				return total, err
			}
			w.frame++
			w.used = 0
			clear(w.page[:])
		}
	}
	return total, nil
}
func (w *journalStreamWriter) finish() error {
	if w.written != w.length || w.used != 0 {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// journalPayloadReader borrows framed bytes from the native journal. Recovery
// authenticates the complete stream before it applies anything; this view then
// revisits individual records without retaining another payload-sized buffer.
// Calls are sequential within one recovery operation, not concurrent.
type journalPayloadReader struct {
	dev                  VolumeIO
	start, length, limit uint64
	position, physical   uint64
	used                 uint64
	loaded               bool
	page                 [PageSize]byte
}

func (r *journalPayloadReader) load(off uint64) error {
	if off < 4*PageSize || off%PageSize != 0 || off > r.limit || PageSize > r.limit-off {
		return ErrCorrupt
	}
	if err := readFullAt(r.dev, r.page[:], off); err != nil {
		return err
	}
	r.used = uint64(diskOrder.Uint32(r.page[8:]))
	if r.used == 0 || r.used > PageSize-16 || r.used > r.length-r.position || checksum(r.page[16:]) != diskOrder.Uint32(r.page[12:]) {
		return ErrCorrupt
	}
	r.physical = off
	r.loaded = true
	return nil
}
func (r *journalPayloadReader) ReadAt(dst []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(off) >= r.length {
		return 0, io.EOF
	}
	at := uint64(off)
	if !r.loaded || at < r.position {
		r.loaded = false
		r.position = 0
		if err := r.load(r.start); err != nil {
			return 0, err
		}
	}
	n := 0
	for n < len(dst) && at < r.length {
		for at >= r.position+r.used {
			next := diskOrder.Uint64(r.page[:])
			r.position += r.used
			if err := r.load(next); err != nil {
				return n, err
			}
		}
		within := at - r.position
		count := min(uint64(len(dst)-n), r.used-within)
		copy(dst[n:n+int(count)], r.page[16+within:16+within+count])
		n += int(count)
		at += count
	}
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}
