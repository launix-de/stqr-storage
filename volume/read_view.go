// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"io"
	"sort"
)

// ReadSegment is one contiguous piece of a logical object range. A nil Data
// denotes Length sparse zero bytes. Otherwise len(Data)==Length. Borrowed marks
// slices backed by the volume's mmap or immutable RAM overlay/page; raw
// data and providers without borrowing use bounded owned buffers instead.
// Data is READ-ONLY, including when its Go type is []byte. It must never be
// modified or retained after WithReadView's callback. Writable Linux mappings do not enforce
// this rule. Mutations must go through the guarded write path.
type ReadSegment struct {
	Data     []byte
	Length   uint64
	Borrowed bool
}

// ReadView contains a bounded, checked range. A file may have several physical
// spans or sparse gaps: it is never falsely presented as one
// contiguous slice. Existing Get/GetRange continue to return owned copies.
type ReadView struct {
	Offset   uint64
	Length   uint64
	Segments []ReadSegment
}

// One shared bounded zero block avoids replacing each former 1-MiB sparse
// write with 256 tiny Writer calls. It is never exposed as writable view data.
var readViewZeros [BlockSize]byte

// WriteTo sends the view without copying mapped payloads into a Go buffer.
// The io.Writer contract forbids modifying or retaining p after Write returns.
// It must be called inside the WithReadView callback which owns this view.
func (view ReadView) WriteTo(dst io.Writer) (int64, error) {
	if view.Length > MaxBufferedRead {
		return 0, ErrRange
	}
	var size uint64
	for _, segment := range view.Segments {
		if segment.Length > view.Length-size || segment.Data != nil && uint64(len(segment.Data)) != segment.Length {
			return 0, ErrRange
		}
		size += segment.Length
	}
	if size != view.Length {
		return 0, ErrRange
	}
	var total int64
	for _, segment := range view.Segments {
		left := segment.Length
		for left > 0 {
			data := segment.Data
			if data == nil {
				data = readViewZeros[:min(left, uint64(len(readViewZeros)))]
			}
			n, err := dst.Write(data)
			if n < 0 || n > len(data) {
				return total, io.ErrShortWrite
			}
			total += int64(n)
			left -= uint64(n)
			if err != nil {
				return total, err
			}
			if n != len(data) {
				return total, io.ErrShortWrite
			}
			if segment.Data != nil {
				break
			}
		}
	}
	return total, nil
}

// WithReadView lends checked, read-only segments during fn. The requested range
// is clipped at EOF and must fit MaxBufferedRead after clipping. Sparse runs do
// not allocate payload. Each read chunk covers at most BlockSize bytes;
// a view may retain several owned chunks. Partial chunks retain only selected bytes.
//
// Software contract: fn must not modify/retain segment bytes, close/reenter this
// handle or call management methods on its volume. The handle's operation lock
// prevents a concurrent Close; KeepAlive in withHandle prevents cleanup while fn
// runs. An immutable published-root reference and exact payload pin own mapping
// and overlay lifetimes. Checkpoints may proceed around unchanged pinned bytes;
// no metadata mutex is held during the callback. Object IDs remain stable.
func (h *Handle) WithReadView(k Key, offset, length uint64, fn func(ReadView) error) (Info, error) {
	if fn == nil {
		return Info{}, ErrRange
	}
	var info Info
	err := withPinnedHandle(h, k, offset, length, Options{}, func(pin *PinnedRead) error { info = pin.Info(); return pin.WithReadView(fn) })
	return info, err
}

// visibleRegion returns one immutable region. The caller holds the Volume lock.
// Always consult published staging/deferred/fence overlays before mmap bytes;
// a concurrent physical checkpoint is allowed to overwrite only those shadowed
// pages (plus reserved free WAL pages, which are never live object payload).
func (v *Volume) visibleRegion(off uint64, n int) ([]byte, int, bool, error) {
	if n < 0 || off > v.limit || uint64(n) > v.limit-off {
		return nil, 0, false, ErrCorrupt
	}
	if n == 0 {
		return nil, 0, false, nil
	}
	page, at := off/PageSize*PageSize, int(off%PageSize)
	if v.pinnedLayers != nil {
		// A newer layer may start halfway through an older extent. Cap the
		// lower-layer read at that exact boundary, even when the first byte
		// still belongs to the lower layer or to the physical mapping.
		for _, root := range v.pinnedLayers {
			node := firstExtent(root, off, off+uint64(n))
			if node == nil {
				continue
			}
			if node.off > off {
				n = int(node.off - off)
				continue
			}
			n = min(n, int(node.end()-off))
			if node.flag == dirtyDirect {
				break
			}
			at := int(off - node.off)
			return node.page[at : at+n : at+n], n, true, nil
		}
		return v.borrowPinnedPhysical(off, n)
	}
	if v.overlay != nil {
		data, err := v.overlay.readOnlyPage(page)
		if err != nil {
			return nil, 0, false, err
		}
		size := min(n, PageSize-at)
		return data[at : at+size : at+size], size, false, nil
	}
	if v.stageStore != nil || v.deferred != nil || v.fence != nil {
		n = min(n, PageSize-at)
		var data []byte
		if v.stageStore != nil {
			var err error
			data, _, err = v.stageStore.get(page)
			if err != nil {
				return nil, 0, false, err
			}
			if flag, err := v.stageStore.flag(page); err != nil {
				return nil, 0, false, err
			} else if flag == dirtyDirect {
				return v.borrowPinnedPhysical(off, n)
			}
		}
		if data == nil && v.deferred != nil {
			var err error
			data, _, err = v.deferred.store.get(page)
			if err != nil {
				return nil, 0, false, err
			}
			if flag, err := v.deferred.store.flag(page); err != nil {
				return nil, 0, false, err
			} else if flag == dirtyDirect {
				return v.borrowPinnedPhysical(off, n)
			}
		}
		if data == nil && v.fence != nil {
			var err error
			data, _, err = v.fence.page(page)
			if err != nil {
				return nil, 0, false, err
			}
		}
		if data != nil {
			return data[at : at+n : at+n], n, true, nil
		}
	}
	return v.borrowPinnedPhysical(off, n)
}
func (v *Volume) borrowPinnedPhysical(off uint64, n int) ([]byte, int, bool, error) {
	page, at := off/PageSize*PageSize, int(off%PageSize)
	dev := v.dev.(*meteredIO)
	data, read, err := dev.borrowAt(off, n)
	if err == nil {
		return data, read, true, nil
	}
	if !errors.Is(err, ErrUnsupported) {
		return nil, 0, false, err
	}
	// Custom/unsupported backends keep the existing device-aligned bounded path.
	raw := make([]byte, PageSize)
	if err = readFullAt(v.dev, raw[:min(uint64(PageSize), v.limit-page)], page); err != nil {
		return nil, 0, false, err
	}
	size := min(n, PageSize-at)
	return raw[at : at+size : at+size], size, false, nil
}

func (v *Volume) readOnlyPage(off uint64) ([]byte, error) {
	if off%PageSize != 0 || off >= v.limit || PageSize > v.limit-off {
		return nil, ErrCorrupt
	}
	data, n, _, err := v.visibleRegion(off, PageSize)
	if err != nil {
		return nil, err
	}
	if n != PageSize {
		return nil, ErrCorrupt
	}
	if data == nil {
		return readViewZeros[:PageSize:PageSize], nil
	}
	return data, nil
}

// physicalReadView follows the same in-progress defragmentation redirection as
// readBytes, while preserving separate regions at overlay and mapping borders.
func (v *Volume) physicalReadView(out []ReadSegment, off, length uint64) ([]ReadSegment, error) {
	start, base := off, len(out)
	for length > 0 {
		actual, size := off, min(length, uint64(BlockSize))
		if v.sb.Moving {
			from, end := v.sb.MoveFrom, v.sb.MoveFrom+v.sb.MoveDone
			if off >= from && off < end {
				size = min(size, end-off)
				actual = v.sb.MoveTo + off - from
			} else if off < from {
				size = min(size, from-off)
			}
		}
		data, n, borrowed, err := v.visibleRegion(actual, int(size))
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return nil, ErrCorrupt
		}
		out = append(out, ReadSegment{Data: data, Length: uint64(n), Borrowed: borrowed})
		off += uint64(n)
		length -= uint64(n)
	}
	if !v.sb.Moving && len(out)-base > 1 {
		parts := v.coalesceMappedSegments(start, out[base:])
		out = out[:base+len(parts)]
	}
	return out, nil
}

// Shadow lookup splits a read into pages even when all of its payload still
// resides in one mapped extent. Rejoin only slices proven to alias that exact
// mapping. An intervening accepted/fence page remains a separate segment.
// Hint contiguous mapped runs only after checking for shadow pages.
func (v *Volume) coalesceMappedSegments(off uint64, parts []ReadSegment) []ReadSegment {
	file, ok := v.dev.(*meteredIO).VolumeIO.(*FileIO)
	if !ok {
		return parts
	}
	var length uint64
	for _, part := range parts {
		if part.Length > BlockSize-length {
			return parts
		}
		length += part.Length
	}
	file.mapMu.RLock()
	defer file.mapMu.RUnlock()
	if off > uint64(len(file.mapping)) || length > uint64(len(file.mapping))-off {
		return parts
	}
	data := file.mapping[off : off+length]
	out := parts[:0]
	at := uint64(0)
	lastMapped := false
	for _, part := range parts {
		mapped := part.Borrowed && len(part.Data) > 0 && &part.Data[0] == &data[at]
		if mapped && lastMapped {
			prev := &out[len(out)-1]
			prev.Length += part.Length
			prev.Data = data[at+part.Length-prev.Length : at+part.Length : at+part.Length]
		} else {
			out = append(out, part)
		}
		at += part.Length
		lastMapped = mapped
	}
	// Prefetch after resolving all shadows. Never read an old disk page
	// underneath a newer, in-memory version.
	at = 0
	for _, part := range out {
		if part.Length > PageSize && part.Borrowed && &part.Data[0] == &data[at] {
			file.prefetchVolumeRange(int(off+at), int(part.Length))
		}
		at += part.Length
	}
	return out
}

// Object decoding verifies that spans are sorted and disjoint. Seek only
// when the first span ends before this range, then stop at the right edge.
func (o *object) spansFrom(offset uint64) []dataSpan {
	spans := o.Spans
	if len(spans) > 1 && spans[0].Offset+spans[0].Length <= offset {
		start := sort.Search(len(spans), func(i int) bool {
			return spans[i].Offset+spans[i].Length > offset
		})
		return spans[start:]
	}
	return spans
}

func (v *Volume) objectReadView(object *object, offset, length uint64) (ReadView, error) {
	return v.buildReadView(object, offset, length, nil)
}

func (v *Volume) buildReadView(object *object, offset, length uint64, scratch []ReadSegment) (ReadView, error) {
	view := ReadView{Offset: offset, Segments: scratch}
	if offset >= object.Info.Length || length == 0 {
		return view, nil
	}
	length = min(length, object.Info.Length-offset)
	if length > MaxBufferedRead {
		return view, ErrRange
	}
	view.Length = length
	end, at := offset+length, offset
	for _, span := range object.spansFrom(offset) {
		if span.Offset >= end {
			break
		}
		start, stop := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if stop <= start {
			continue
		}
		if at < start {
			view.Segments = append(view.Segments, ReadSegment{Length: start - at})
		}
		var err error
		view.Segments, err = v.spanReadView(view.Segments, span, start-span.Offset, stop-start)
		if err != nil {
			return ReadView{}, err
		}
		at = stop
	}
	if at < end {
		view.Segments = append(view.Segments, ReadSegment{Length: end - at})
	}
	return view, nil
}

func (v *Volume) spanReadView(out []ReadSegment, span dataSpan, offset, length uint64) ([]ReadSegment, error) {
	if offset > span.Length || length > span.Length-offset {
		return nil, ErrRange
	}
	if !span.validPayload(v.limit) {
		return nil, ErrCorrupt
	}
	return v.physicalReadView(out, span.Location+span.Skip+offset, length)
}

func (s dataSpan) validPayload(limit uint64) bool {
	if s.Direct && (s.Stored == 0 || s.Stored > BlockSize || s.Stored != s.Checksums>>32) {
		return false
	}
	return s.Skip <= s.Stored && s.Length <= s.Stored-s.Skip && s.Location <= limit && s.Stored <= limit-s.Location
}
