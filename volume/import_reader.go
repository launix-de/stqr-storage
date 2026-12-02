// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"io"
	"sort"
)

// ReadAt addresses the imported logical object, not its packed input stream.
// A sealed reservation is replayable until Abort; concurrent reads retain the
// native extent owners independently while sparse gaps synthesize zero bytes.
func (r *ImportReservation) ReadAt(dst []byte, off int64) (int, error) {
	if r == nil {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrRange
	}
	r.mu.Lock()
	if r.closed || !r.sealed {
		r.mu.Unlock()
		return 0, ErrClosed
	}
	r.readers++
	extents, encodedExtents, encoded, length := r.extents, r.encodedExtents, r.encoded, r.info.Length
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.readers--; r.releaseIfClosed(); r.mu.Unlock() }()
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(off) >= length {
		return 0, io.EOF
	}
	n := min(uint64(len(dst)), length-uint64(off))
	at := uint64(off)
	done := uint64(0)
	index := 0
	if encoded {
		index = sort.Search(len(encodedExtents), func(i int) bool { s := encodedExtents[i].span; return s.Offset+s.Length > at })
	} else {
		index = sort.Search(len(extents), func(i int) bool { x := extents[i]; return x.offset+x.data.length > at })
	}
	for done < n {
		var start, end uint64
		var source io.ReaderAt
		if encoded && index < len(encodedExtents) {
			x := encodedExtents[index]
			start, end, source = x.span.Offset, x.span.Offset+x.span.Length, encodedImportReader{x}
		} else if !encoded && index < len(extents) {
			x := extents[index]
			start, end, source = x.offset, x.offset+x.data.length, x.data
		}
		if source == nil {
			clear(dst[done:n])
			done = n
			break
		}
		if at < start {
			count := min(n-done, start-at)
			clear(dst[done : done+count])
			at += count
			done += count
			continue
		}
		count := min(n-done, end-at, uint64(BlockSize))
		read, err := source.ReadAt(dst[done:done+count], int64(at-start))
		done += uint64(read)
		at += uint64(read)
		if err != nil && !(err == io.EOF && uint64(read) == count) {
			return int(done), err
		}
		if uint64(read) != count {
			return int(done), io.ErrUnexpectedEOF
		}
		if at == end {
			index++
		}
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

// readObjectViewAt is the bounded, credited owned-output adapter over the same
// immutable borrowed/decoded views used by network GET. No whole-object buffer.
func (v *Volume) readObjectViewAt(o *object, dst []byte, off uint64) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= o.Info.Length {
		return 0, io.EOF
	}
	n := min(uint64(len(dst)), o.Info.Length-off)
	done := uint64(0)
	for done < n {
		count := min(n-done, uint64(BlockSize))
		credit, err := v.reserveReadView(o, off+done, count)
		if err != nil {
			return int(done), err
		}
		view, err := v.objectReadView(o, off+done, count)
		if err != nil {
			if credit != nil {
				credit.Release()
			}
			return int(done), err
		}
		at := done
		for _, segment := range view.Segments {
			end := at + segment.Length
			if segment.Data == nil {
				clear(dst[at:end])
			} else {
				copy(dst[at:end], segment.Data)
			}
			at = end
		}
		if credit != nil {
			credit.Release()
		}
		if at != done+count {
			return int(done), ErrCorrupt
		}
		done += count
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}
