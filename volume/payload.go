// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
)

const objectHeader = 40
const spanBytes = 64
const listBytes = 512
const listEntries = 7

func encodeSpan(b []byte, s dataSpan) {
	for i, x := range []uint64{s.Offset, s.Length, s.Location, s.Stored, s.Capacity, s.Checksums, s.Skip} {
		diskOrder.PutUint64(b[i*8:], x)
	}
	diskOrder.PutUint32(b[56:], s.CRC)
	// Byte 60 is deprecated and remains zero.
	if s.Direct {
		b[61] = 1
	}
}
func decodeSpan(b []byte) dataSpan {
	var s dataSpan
	for i, p := range []*uint64{&s.Offset, &s.Length, &s.Location, &s.Stored, &s.Capacity, &s.Checksums, &s.Skip} {
		*p = diskOrder.Uint64(b[i*8:])
	}
	s.CRC = diskOrder.Uint32(b[56:])
	s.Direct = b[61] == 1
	if b[60] != 0 || b[61] > 1 || b[62] != 0 || b[63] != 0 {
		s.Length = 0
	}
	return s
}
func cloneObject(o *object) *object {
	if o == nil {
		return &object{}
	}
	n := *o
	n.dirtyFrom = -1
	n.dirtyUntil = 0
	n.Spans = append([]dataSpan(nil), o.Spans...)
	n.InlineData = append([]byte(nil), o.InlineData...)
	n.ListBlocks = append([]uint64(nil), o.ListBlocks...)
	return &n
}
func (v *Volume) loadObject(k Key) (*object, error) {
	if !v.immutableMetadata {
		if o := v.cache.get(k); o != nil {
			return o, nil
		}
	}
	ptr, e := v.lookup(objectKey(k))
	if e != nil {
		return nil, e
	}
	if ptr == 0 {
		return nil, ErrNotFound
	}
	tag := v.metadataIdentity(ptr)
	if v.immutableMetadata {
		if o := v.cache.getTagged(k, tag); o != nil {
			return o, nil
		}
	}
	o, e := v.loadObjectAt(ptr)
	if e == nil {
		v.cache.putTagged(k, o, tag)
	}
	return o, e
}

func (v *Volume) loadObjectAt(ptr uint64) (*object, error) {
	var e error
	head := make([]byte, 16)
	if e = v.readBytes(head, ptr); e != nil {
		return nil, e
	}
	n := diskOrder.Uint32(head)
	if n < 16 || uint64(n) > v.sb.Identity.Size {
		return nil, ErrCorrupt
	}
	if string(head[4:8]) == "OBJ3" {
		if n != 36 {
			return nil, ErrCorrupt
		}
		var b [36]byte
		if err := v.readBytes(b[:], ptr); err != nil {
			return nil, err
		}
		if checksum(b[:32]) != diskOrder.Uint32(b[32:]) {
			return nil, ErrCorrupt
		}
		length := diskOrder.Uint64(b[8:])
		s := dataSpan{Length: length, Stored: length, Capacity: uint64(diskOrder.Uint32(b[24:])), Location: diskOrder.Uint64(b[16:]), CRC: diskOrder.Uint32(b[28:])}
		if length == 0 || s.Capacity < length || s.Location < dataStart || s.Location > v.sb.Identity.Size || s.Capacity > v.sb.Identity.Size-s.Location {
			return nil, ErrCorrupt
		}
		return &object{Base: ptr, Size: 36, Info: Info{Length: length}, Spans: []dataSpan{s}}, nil
	}
	if string(head[4:8]) == "OBJ4" {
		if n < 16 || n > 48 || diskOrder.Uint32(head[8:]) != n-16 {
			return nil, ErrCorrupt
		}
		b := make([]byte, n)
		if err := v.readBytes(b, ptr); err != nil {
			return nil, err
		}
		stored := diskOrder.Uint32(b[12:])
		diskOrder.PutUint32(b[12:], 0)
		if checksum(b) != stored {
			return nil, ErrCorrupt
		}
		length := uint64(n - 16)
		o := &object{Base: ptr, Size: uint64(n), Info: Info{Length: length}, Inline: true}
		if length != 0 {
			o.Spans = []dataSpan{{Length: length, Stored: length, Capacity: length, Location: ptr + 16, CRC: checksum(b[16:])}}
		}
		return o, nil
	}
	if n < objectHeader || string(head[4:8]) != "OBJ2" {
		return nil, ErrCorrupt
	}
	head = make([]byte, objectHeader)
	if e = v.readBytes(head, ptr); e != nil {
		return nil, e
	}
	count := uint64(diskOrder.Uint32(head[28:]))
	segmented := head[25]&2 != 0
	if segmented {
		if n != objectHeader+24 {
			return nil, ErrCorrupt
		}
	} else if uint64(n) != objectHeader+count*spanBytes {
		return nil, ErrCorrupt
	}
	blocks := (count + listEntries - 1) / listEntries
	transient := uint64(n) + count*256 + blocks*128 + 512
	if v.metadataLease != nil {
		if err := v.metadataLease.reserve(count*256 + blocks*32 + 512); err != nil {
			return nil, err
		}
		transient = uint64(n) + blocks*96
	}
	credit, err := v.reserveControl(transient)
	if err != nil {
		return nil, err
	}
	if credit != nil {
		defer credit.Release()
	}
	b := make([]byte, n)
	if e = v.readBytes(b, ptr); e != nil {
		return nil, e
	}
	stored := diskOrder.Uint32(b[32:])
	diskOrder.PutUint32(b[32:], 0)
	if checksum(b) != stored {
		return nil, ErrCorrupt
	}
	o := &object{Base: ptr, Size: uint64(n), Info: Info{Length: diskOrder.Uint64(b[16:]), Deleted: b[25]&1 != 0}, importShadow: b[25]&4 != 0, Segmented: b[25]&2 != 0}
	count = uint64(diskOrder.Uint32(b[28:]))
	if b[24] != 0 {
		return nil, ErrCorrupt
	}
	if o.Segmented {
		if n != objectHeader+24 {
			return nil, ErrCorrupt
		}
		o.ListHead = diskOrder.Uint64(b[40:])
		o.ListTail = diskOrder.Uint64(b[48:])
		o.ListCount = diskOrder.Uint64(b[56:])
		off := o.ListHead
		seen := map[uint64]bool{}
		for off != 0 {
			if seen[off] || uint64(len(seen)) >= blocks {
				return nil, ErrCorrupt
			}
			seen[off] = true
			block := make([]byte, listBytes)
			if e = v.readBytes(block, off); e != nil {
				return nil, e
			}
			if string(block[:4]) != "SEG2" || checksum(block[:508]) != diskOrder.Uint32(block[508:]) {
				return nil, ErrCorrupt
			}
			used := int(diskOrder.Uint16(block[16:]))
			if used > listEntries || uint64(len(o.Spans))+uint64(used) > count {
				return nil, ErrCorrupt
			}
			o.ListBlocks = append(o.ListBlocks, off)
			for i := 0; i < used; i++ {
				o.Spans = append(o.Spans, decodeSpan(block[32+i*spanBytes:]))
			}
			next := diskOrder.Uint64(block[8:])
			if next == 0 && off != o.ListTail {
				return nil, ErrCorrupt
			}
			off = next
		}
		if uint64(len(o.Spans)) != o.ListCount || count != o.ListCount {
			return nil, ErrCorrupt
		}
	} else {
		if uint64(n) != objectHeader+count*spanBytes {
			return nil, ErrCorrupt
		}
		for i := uint64(0); i < count; i++ {
			o.Spans = append(o.Spans, decodeSpan(b[objectHeader+i*spanBytes:]))
		}
	}
	var last uint64
	for _, x := range o.Spans {
		if x.Length == 0 || x.Offset < last || x.Offset > o.Info.Length || x.Length > o.Info.Length-x.Offset || x.Location < dataStart || x.Capacity < x.Stored || x.Location > v.sb.Identity.Size || x.Capacity > v.sb.Identity.Size-x.Location {
			return nil, ErrCorrupt
		}
		last = x.Offset + x.Length
	}
	return o, nil
}
func (t *transaction) saveObject(k Key, o *object) error {
	var foldedSpan *dataSpan
	if t.sb.Format >= 6 && !o.Inline && !o.Info.Deleted && !o.Segmented && !o.importShadow && o.Info.Length <= 32 && !objectAliases(o) && (len(o.Spans) == 0 && o.Info.Length == 0 || len(o.Spans) == 1 && o.Spans[0].Offset == 0 && o.Spans[0].Length == o.Info.Length && o.Spans[0].Stored == o.Info.Length && o.Spans[0].Checksums == 0 && !o.Spans[0].Direct) {
		data := make([]byte, o.Info.Length)
		if len(data) != 0 {
			if err := t.readBytes(data, o.Spans[0].Location); err != nil {
				return err
			}
		}
		if !o.Inline && len(o.Spans) == 1 {
			span := o.Spans[0]
			foldedSpan = &span
		}
		o.Inline, o.InlineData = true, data
		o.Spans = nil
	}
	if err := t.writeObject(o); err != nil {
		return err
	}
	if foldedSpan != nil {
		t.release(foldedSpan.Location, foldedSpan.Capacity, false)
	}
	return t.set(&t.sb.ObjectRoot, objectKey(k), o.Base)
}

func (t *transaction) writeObject(o *object) error {
	count := len(o.Spans)
	n := objectHeader + count*spanBytes
	compact := false
	if t.sb.Format >= 6 && o.Inline {
		n = 16 + len(o.InlineData)
	} else if t.sb.Format >= 6 && !o.Info.Deleted && !o.Segmented && !o.importShadow && count == 1 && o.Spans[0].Offset == 0 && o.Spans[0].Length == o.Info.Length && o.Spans[0].Stored == o.Info.Length && o.Spans[0].Capacity <= uint64(^uint32(0)) && o.Spans[0].Checksums == 0 && o.Spans[0].Skip == 0 && !o.Spans[0].Direct {
		compact = true
		n = 36
	}
	if o.Segmented {
		n = objectHeader + 24
		need := (count + listEntries - 1) / listEntries
		oldBlocks := len(o.ListBlocks)
		for len(o.ListBlocks) < need {
			off, e := t.alloc(listBytes, true)
			if e != nil {
				return e
			}
			o.ListBlocks = append(o.ListBlocks, off)
		}
		for len(o.ListBlocks) > need {
			last := len(o.ListBlocks) - 1
			t.release(o.ListBlocks[last], listBytes, true)
			o.ListBlocks = o.ListBlocks[:last]
		}
		o.ListHead = 0
		o.ListTail = 0
		o.ListCount = uint64(count)
		if need > 0 {
			o.ListHead = o.ListBlocks[0]
			o.ListTail = o.ListBlocks[need-1]
		}
		begin, endBlock := 0, need
		if oldBlocks > 0 && o.dirtyFrom >= 0 {
			begin = min(o.dirtyFrom/listEntries, need)
			endBlock = min((o.dirtyUntil+listEntries-1)/listEntries, need)
			if oldBlocks != need {
				begin = min(begin, max(0, min(oldBlocks, need)-1))
				endBlock = need
			}
		}
		for i := begin; i < endBlock; i++ {
			off := o.ListBlocks[i]
			b := make([]byte, listBytes)
			copy(b, "SEG2")
			if i+1 < need {
				diskOrder.PutUint64(b[8:], o.ListBlocks[i+1])
			}
			from := i * listEntries
			end := min(from+listEntries, count)
			diskOrder.PutUint16(b[16:], uint16(end-from))
			for j := from; j < end; j++ {
				encodeSpan(b[32+(j-from)*spanBytes:], o.Spans[j])
			}
			diskOrder.PutUint32(b[508:], checksum(b[:508]))
			old := make([]byte, listBytes)
			if e := t.readBytes(old, off); e != nil {
				return e
			}
			if !bytes.Equal(old, b) {
				if e := t.patch(off, b); e != nil {
					return e
				}
			}
		}
	}
	b := make([]byte, n)
	diskOrder.PutUint32(b, uint32(n))
	if o.Inline {
		copy(b[4:], "OBJ4")
		diskOrder.PutUint32(b[8:], uint32(len(o.InlineData)))
		copy(b[16:], o.InlineData)
		diskOrder.PutUint32(b[12:], checksum(b))
	} else if compact {
		copy(b[4:], "OBJ3")
		diskOrder.PutUint64(b[8:], o.Info.Length)
		diskOrder.PutUint64(b[16:], o.Spans[0].Location)
		diskOrder.PutUint32(b[24:], uint32(o.Spans[0].Capacity))
		diskOrder.PutUint32(b[28:], o.Spans[0].CRC)
		diskOrder.PutUint32(b[32:], checksum(b[:32]))
	} else {
		copy(b[4:], "OBJ2")
		diskOrder.PutUint64(b[16:], o.Info.Length)
		// Byte 24 is deprecated and remains zero.
		if o.Info.Deleted {
			b[25] |= 1
		}
		if o.Segmented {
			b[25] |= 2
		}
		if o.importShadow {
			b[25] |= 4
		}
		diskOrder.PutUint32(b[28:], uint32(count))
		if o.Segmented {
			diskOrder.PutUint64(b[40:], o.ListHead)
			diskOrder.PutUint64(b[48:], o.ListTail)
			diskOrder.PutUint64(b[56:], o.ListCount)
		} else {
			for i, x := range o.Spans {
				encodeSpan(b[objectHeader+i*spanBytes:], x)
			}
		}
		diskOrder.PutUint32(b[32:], checksum(b))
	}
	if o.Base == 0 || o.Size < uint64(n) {
		off, e := t.alloc(uint64(n), true)
		if e != nil {
			return e
		}
		if o.Base != 0 {
			t.release(o.Base, o.Size, true)
		}
		o.Base, o.Size = off, uint64(n)
	}
	if o.Size > uint64(n) {
		t.release(o.Base+uint64(n), o.Size-uint64(n), true)
		o.Size = uint64(n)
	}
	if e := t.patch(o.Base, b); e != nil {
		return e
	}
	return nil
}
func (t *transaction) readBytes(dst []byte, off uint64) error {
	for len(dst) > 0 {
		page := off / PageSize * PageSize
		at := int(off - page)
		n := min(len(dst), PageSize-at)
		b := t.pages[page]
		_, spilled := t.spilled[page]
		if b == nil && (t.acceptedPages != nil || spilled) {
			var e error
			b, e = t.page(page)
			if e != nil {
				return e
			}
		}
		if b != nil {
			copy(dst, b[at:at+n])
		} else {
			// This is a read into an already owned destination, not a page edit.
			// Borrow the published mmap/RAM/overlay bytes while the enclosing
			// Volume lock pins them instead of allocating a second 4 KiB copy.
			// Transaction-local pages/spills above still take precedence; the
			// visible reader retains all published staging/fence priorities.
			if err := t.v.readVisibleBytes(dst[:n], off); err != nil {
				return err
			}
		}
		dst = dst[n:]
		off += uint64(n)
	}
	return nil
}
func checksumsSize(s dataSpan) uint64 {
	if s.Direct || s.Checksums == 0 {
		return 0
	}
	return (s.Skip + s.Length + BlockSize - 1) / BlockSize * 4
}
func releaseSpan(t *transaction, s dataSpan) {
	t.release(s.Location, s.Capacity, false)
	if !s.Direct && s.Checksums != 0 {
		t.release(s.Checksums, checksumsSize(s), true)
	}
}
func releaseData(t *transaction, o *object) {
	releaseUnsharedData(t, o, nil)
}

// storePacked reserves one contiguous allocation for all supplied logical data
// intervals, including a sparse object's compact physical representation.
type payloadPiece struct {
	offset, length uint64
	src            io.Reader
}

func (t *transaction) storePacked(pieces []payloadPiece) ([]dataSpan, error) {
	pieces = coalescePayloadPieces(pieces)
	var capacity, scratch uint64
	for _, piece := range pieces {
		scratch = max(scratch, min(piece.length, uint64(BlockSize)))
		var err error
		capacity, err = add(capacity, piece.length)
		if err != nil {
			return nil, err
		}
	}
	if capacity == 0 {
		return nil, nil
	}
	base, err := t.alloc(capacity, false)
	if err != nil {
		return nil, err
	}
	at := base
	spans := make([]dataSpan, 0, len(pieces))
	buffer := make([]byte, int(scratch))
	for _, piece := range pieces {
		if piece.length == 0 {
			continue
		}
		span := dataSpan{Offset: piece.offset, Length: piece.length, Location: at}
		chunks := (piece.length + BlockSize - 1) / BlockSize
		if chunks > 1 {
			span.Checksums, err = t.alloc(chunks*4, true)
			if err != nil {
				return nil, err
			}
		}
		for i := uint64(0); i < chunks; i++ {
			n := min(uint64(BlockSize), piece.length-i*BlockSize)
			raw := buffer[:n]
			if _, err = io.ReadFull(piece.src, raw); err != nil {
				return nil, err
			}
			if err = t.writeBytes(at, raw); err != nil {
				return nil, err
			}
			crc := checksum(raw)
			if chunks == 1 {
				span.CRC = crc
			} else {
				var encoded [4]byte
				diskOrder.PutUint32(encoded[:], crc)
				if err = t.patch(span.Checksums+i*4, encoded[:]); err != nil {
					return nil, err
				}
			}
			at += n
		}
		span.Stored = piece.length
		span.Capacity = piece.length
		spans = append(spans, span)
	}
	if used := at - base; used < capacity {
		t.release(at, capacity-used, false)
	}
	return spans, nil
}
func (v *Volume) readSpan(s dataSpan, dst []byte, offset uint64) error {
	if offset > s.Length || uint64(len(dst)) > s.Length-offset {
		return ErrRange
	}
	for len(dst) > 0 {
		n := min(len(dst), BlockSize-int((s.Skip+offset)%BlockSize))
		parts, err := v.spanReadView(s, offset, uint64(n))
		if err != nil {
			return err
		}
		at := 0
		for _, part := range parts {
			if part.Data == nil {
				clear(dst[at : at+int(part.Length)])
			} else {
				copy(dst[at:], part.Data)
			}
			at += int(part.Length)
		}
		if at != n {
			return ErrCorrupt
		}
		offset += uint64(n)
		dst = dst[n:]
	}
	return nil
}

func (v *Volume) readObject(o *object, dst []byte, offset uint64) error {
	if offset > o.Info.Length || uint64(len(dst)) > o.Info.Length-offset {
		return ErrRange
	}
	clear(dst)
	end := offset + uint64(len(dst))
	for _, s := range o.Spans {
		start := max(offset, s.Offset)
		stop := min(end, s.Offset+s.Length)
		if stop <= start {
			continue
		}
		if e := v.readSpan(s, dst[start-offset:stop-offset], start-s.Offset); e != nil {
			return e
		}
	}
	return nil
}

type objectReader struct {
	v         *Volume
	o         *object
	off, left uint64
}

func (r *objectReader) Read(b []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := min(uint64(len(b)), r.left)
	if e := r.v.readObject(r.o, b[:n], r.off); e != nil {
		return 0, e
	}
	r.off += n
	r.left -= n
	return int(n), nil
}

func coalescePayloadPieces(pieces []payloadPiece) []payloadPiece {
	var out []payloadPiece
	for i := 0; i < len(pieces); {
		p := pieces[i]
		readers := []io.Reader{p.src}
		j := i + 1
		for j < len(pieces) && p.offset+p.length == pieces[j].offset {
			p.length += pieces[j].length
			readers = append(readers, pieces[j].src)
			j++
		}
		if len(readers) > 1 {
			p.src = io.MultiReader(readers...)
		}
		out = append(out, p)
		i = j
	}
	return out
}
