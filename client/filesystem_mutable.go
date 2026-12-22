// SPDX-License-Identifier: GPL-3.0-only
package client

// Mutable filesystem blocks keep stable object IDs. WriteAt sends payload
// mutations directly; metadata intents protect multi-object namespace updates.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"syscall"
)

type fsBlockWrite struct {
	id      ObjectID
	payload bool
	absent  bool
	full    bool
	remove  bool
	offset  uint64
	data    []byte
	before  []byte
}
type fsReadViewKey struct{}
type fsSparsePageKey struct{}

func fsStableID(owner ObjectID, kind byte, level uint8, slot uint64) ObjectID {
	b := append([]byte("STQR mutable filesystem block v1\x00"), owner[:]...)
	b = append(b, kind, level)
	b = binary.LittleEndian.AppendUint64(b, slot)
	return sha256.Sum256(b)
}
func (f *Filesystem) blockInfo(ctx context.Context, id ObjectID) (ObjectInfo, error) {
	if s, ok := f.store.(interface {
		Stat(context.Context, ObjectID) (ObjectInfo, error)
	}); ok {
		return s.Stat(ctx, id)
	}
	_, info, err := f.store.Get(ctx, id)
	return info, err
}
func fsWriteView(writes []fsBlockWrite) map[ObjectID]fsBlockWrite {
	out := make(map[ObjectID]fsBlockWrite, len(writes))
	for _, w := range writes {
		out[w.id] = w
	}
	return out
}
func (f *Filesystem) objectBytes(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	writes, _ := ctx.Value(fsReadViewKey{}).(map[ObjectID]fsBlockWrite)
	w, patch := writes[id]
	if patch && w.full {
		return bytes.Clone(w.data), ObjectInfo{Length: uint64(len(w.data))}, nil
	}
	data, info, err := f.store.Get(ctx, id)
	if patch && w.absent && errors.Is(err, ErrNotFound) {
		data = nil
		err = nil
	}
	if err != nil {
		return nil, info, err
	}
	if patch {
		if w.remove {
			return nil, info, ErrNotFound
		}
		end := w.offset + uint64(len(w.data))
		if end > uint64(len(data)) {
			data = append(data, make([]byte, end-uint64(len(data)))...)
		}
		copy(data[w.offset:], w.data)
		info.Length = uint64(len(data))
	}
	return data, info, nil
}
func (f *Filesystem) stageBlock(ctx context.Context, n *fsNode, id ObjectID, offset uint64, data []byte, full bool) error {
	before, _, err := f.store.Get(ctx, id)
	absent := errors.Is(err, ErrNotFound)
	if err != nil && !absent {
		return err
	}
	f.stageKnownBlock(n, id, offset, data, full, before, absent)
	return nil
}
func (f *Filesystem) stageKnownBlock(n *fsNode, id ObjectID, offset uint64, data []byte, full bool, before []byte, absent bool) {
	// Index pages and directory pages are compared before staging. A stable page
	// which did not change must cause neither a mutation nor another native version.
	if full && !absent {
		old := before
		if bytes.Equal(old, data) {
			return
		}
		if len(old) == len(data) {
			first, last := 0, len(data)
			for first < last && old[first] == data[first] {
				first++
			}
			for last > first && old[last-1] == data[last-1] {
				last--
			}
			offset = uint64(first)
			data = data[first:last]
			full = false
		}
	}
	if _, ranged := f.store.(fsRangeWriter); !ranged && !full {
		raw := bytes.Clone(before)
		end := offset + uint64(len(data))
		if end > uint64(len(raw)) {
			raw = append(raw, make([]byte, end-uint64(len(raw)))...)
		}
		copy(raw[offset:], data)
		data = raw
		offset = 0
		full = true
	}
	n.edits = append(n.edits, fsBlockWrite{id: id, before: bytes.Clone(before), absent: absent, full: full, offset: offset, data: bytes.Clone(data)})
}
func (f *Filesystem) stagePayload(ctx context.Context, n *fsNode, id ObjectID, offset uint64, data []byte, full bool) error {
	previous := len(n.edits)
	if err := f.stageBlock(ctx, n, id, offset, data, full); err != nil {
		return err
	}
	if len(n.edits) != previous {
		n.edits[len(n.edits)-1].payload = true
	}
	return nil
}

// A detached block may still be under construction by another writer.
func (f *Filesystem) stageExtent(ctx context.Context, n *fsNode, id ObjectID, canonical uint64, data []byte) (ObjectID, error) {
	before, _, err := f.store.Get(ctx, id)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return id, err
	}
	if err != nil {
		before = nil
	} else if canonical == 0 || uint64(len(before)) != canonical {
		id = newFSID()
		before = nil
	}
	n.edits = append(n.edits, fsBlockWrite{id: id, payload: true, full: true, absent: before == nil, before: before, data: data})
	return id, nil
}

func (f *Filesystem) finishStableBlob(ctx context.Context, n *fsNode, old fsBlob, segments []fsSegment, length uint64) error {
	b := fsBlob{length: length, mutable: true}
	var logical uint64
	for i, part := range segments {
		if part.legacyVersion != 0 {
			data := make([]byte, int(part.length))
			if e := f.readSegment(ctx, part, 0, data, 0); e != nil {
				return e
			}
			id := fsStableID(n.identity, 2, 0, logical/4096)
			if e := f.stagePayload(ctx, n, id, 0, data, true); e != nil {
				return e
			}
			segments[i] = fsSegment{id: id, length: part.length}
		}
		logical += part.length
	}

	for _, s := range segments {
		if s.lower {
			b.lowerOwner = old.lowerOwner
			b.lowerDigest = old.lowerDigest
			break
		}
	}
	if length <= fsInlineSize {
		b.inline = make([]byte, int(length))
		pos := 0
		view := context.WithValue(ctx, fsReadViewKey{}, fsWriteView(n.edits))
		for _, s := range segments {
			if e := f.readSegment(view, s, 0, b.inline[pos:pos+int(s.length)], 0); e != nil {
				return e
			}
			pos += int(s.length)
		}
	} else {
		level := uint8(0)
		for {
			level++
			if level > fsMaxDepth {
				return ErrFSFormat
			}
			var next []fsSegment
			for start := 0; start < len(segments); start += fsFanout {
				part := segments[start:min(start+fsFanout, len(segments))]
				var size uint64
				for _, s := range part {
					size += s.length
				}
				id := fsStableID(n.identity, 1, level, uint64(start/fsFanout))
				if e := f.stageBlock(ctx, n, id, 0, encodeFSIndex(part), true); e != nil {
					return e
				}
				next = append(next, fsSegment{id: id, length: size})
			}
			if len(next) == 1 {
				b.root, b.depth = next[0].id, level
				break
			}
			segments = next
		}
	}
	n.blob = b
	return nil
}

// Reading an inline old blob must never allocate an "immutable" copy merely to
// edit it. Inline conversion is handled by the actual affected data page.
func (f *Filesystem) segmentsReadOnly(ctx context.Context, b fsBlob) ([]fsSegment, error) {
	if b.length == 0 || b.root == (ObjectID{}) && b.source == (ObjectID{}) && !b.lower {
		return nil, nil
	}
	if b.lower {
		if f.lower == nil {
			return nil, ErrOverlayNeedsLower
		}
		b.lower = false
		parts, e := f.lower.segmentsReadOnly(ctx, b)
		for i := range parts {
			if parts[i].id != (ObjectID{}) {
				parts[i].lower = true
			}
		}
		return parts, e
	}
	if b.source != (ObjectID{}) {
		return []fsSegment{{id: b.source, length: b.length, legacyVersion: b.legacyVersion}}, nil
	}
	parts, e := f.flatten(ctx, fsSegment{id: b.root, length: b.length}, b.depth)
	if e != nil {
		return nil, e
	}
	var converted []fsSegment
	for _, part := range parts {
		if part.legacyVersion == 0 {
			converted = append(converted, part)
			continue
		}
		if f.lower == nil {
			return nil, ErrOverlayNeedsLower
		}
		node, _, e := f.lower.load(ctx, part.id)
		if e != nil {
			return nil, e
		}
		refs, e := f.lower.segmentsReadOnly(ctx, node.blob)
		if e != nil {
			return nil, e
		}
		if node.blob.root == (ObjectID{}) {
			converted = append(converted, part)
			continue
		} // inline is materialized by the affected write
		refs = sliceFSSegments(refs, part.offset, part.offset+part.length)
		for i := range refs {
			if refs[i].id != (ObjectID{}) {
				refs[i].lower = true
			}
		}
		converted = append(converted, refs...)
	}
	return converted, nil
}
func (f *Filesystem) stableWriteNode(ctx context.Context, n *fsNode, data []byte, start uint64) error {
	if n.kind != fsFile {
		return syscall.EISDIR
	}
	if len(data) == 0 {
		return nil
	}
	end := start + uint64(len(data))
	if end < start || end > uint64(^uint64(0)>>1) {
		return syscall.EFBIG
	}
	old := n.blob
	length := max(old.length, end)
	if length <= fsInlineSize {
		body := make([]byte, int(length))
		if old.length > 0 {
			if _, e := f.readBlob(ctx, old, body[:old.length], 0); e != nil {
				return e
			}
		}
		copy(body[start:], data)
		n.blob = fsBlob{length: length, inline: body, mutable: true}
		n.mtime = n.ctime
		return nil
	}
	if r, ok := f.store.(fsRangeWriter); ok && start <= old.length && !old.lower && old.lowerOwner == (ObjectID{}) {
		if handled, err := f.writeDense(ctx, r, n, data, start, length); handled || err != nil {
			return err
		}
	}
	parts, e := f.segmentsReadOnly(ctx, old)
	if e != nil {
		return e
	}
	// Copy-up pages keep their 4-KiB identities even after the last lower
	// reference disappears. Finishing copy-up must not convert them to new IDs.
	smallPages := false
	var logical uint64
	for _, part := range parts {
		smallPages = smallPages || part.lower || part.legacyVersion != 0 || part.id == fsStableID(n.identity, 2, 0, logical/4096)
		logical += part.length
	}
	unit := uint64(FSObjectSize)
	if smallPages {
		unit = 4096
	}
	first := start / unit * unit
	stop := (end - 1) / unit * unit
	var written []fsSegment
	for at := first; at <= stop; at += unit {
		size := min(unit, length-at)
		a, z := max(start, at), min(end, at+size)
		id := fsStableID(n.identity, 0, 0, at/FSObjectSize)
		if smallPages {
			id = fsStableID(n.identity, 2, 0, at/unit)
		}
		// A lower/legacy block is copied up once, then subsequent writes use its
		// stable local address. Missing logical holes need no materialized prefix.
		var canonical uint64
		var pos uint64
		for _, s := range parts {
			if pos == at && s.id == id && s.offset == 0 && !s.lower && s.legacyVersion == 0 {
				canonical = s.length
				break
			}
			pos += s.length
		}
		if smallPages {
			if e = f.stagePayload(ctx, n, id, a-at, data[a-start:z-start], false); e != nil {
				return e
			}
			written = append(written, fsSegment{id: id, length: z - a, offset: a - at})
			continue
		} else if canonical == size {
			if e = f.stagePayload(ctx, n, id, a-at, data[a-start:z-start], false); e != nil {
				return e
			}
		} else {
			body := make([]byte, int(size))
			count := min(size, old.length-min(at, old.length))
			if count > 0 && (a > at || z-at < count) {
				if _, e = f.readBlob(ctx, old, body[:count], at); e != nil && e != io.EOF {
					return e
				}
			}
			copy(body[a-at:], data[a-start:z-start])
			if id, e = f.stageExtent(ctx, n, id, canonical, body); e != nil {
				return e
			}
		}
		written = append(written, fsSegment{id: id, length: size})
	}
	prefixEnd := first
	suffixStart := stop + unit
	if smallPages {
		prefixEnd = start
		suffixStart = end
	}
	next := sliceFSSegments(parts, 0, min(prefixEnd, old.length))
	// Existing inline data becomes part of the first page above. For a write past
	// the first page it needs one stable page of its own, not a new random ID.
	if old.root == (ObjectID{}) && old.source == (ObjectID{}) && old.length > 0 && first > 0 {
		id := fsStableID(n.identity, 0, 0, 0)
		if id, e = f.stageExtent(ctx, n, id, 0, old.inline); e != nil {
			return e
		}
		next = []fsSegment{{id: id, length: old.length}}
	}
	prefix := min(prefixEnd, old.length)
	if prefixEnd > prefix {
		next = append(next, fsSegment{length: prefixEnd - prefix})
	}
	next = append(next, written...)
	next = append(next, sliceFSSegments(parts, suffixStart, old.length)...)
	n.mtime = n.ctime
	return f.finishStableBlob(ctx, n, old, next, length)
}
func (f *Filesystem) stableResize(ctx context.Context, n *fsNode, length uint64) error {
	if n.kind != fsFile {
		return syscall.EISDIR
	}
	if length > uint64(^uint64(0)>>1) {
		return syscall.EFBIG
	}
	old := n.blob
	if length == old.length {
		return nil
	}
	n.mtime = n.ctime
	if length <= fsInlineSize {
		body := make([]byte, int(length))
		count := min(length, old.length)
		if count > 0 {
			if _, e := f.readBlob(ctx, old, body[:count], 0); e != nil {
				return e
			}
		}
		n.blob = fsBlob{length: length, inline: body, mutable: true}
		return nil
	}
	parts, e := f.segmentsReadOnly(ctx, old)
	if e != nil {
		return e
	}
	if old.root == (ObjectID{}) && old.source == (ObjectID{}) && old.length > 0 {
		id := fsStableID(n.identity, 0, 0, 0)
		if id, e = f.stageExtent(ctx, n, id, 0, old.inline); e != nil {
			return e
		}
		parts = []fsSegment{{id: id, length: old.length}}
	}
	// Shorten only the logical extent. A reader may still hold the old
	// head. Detached bytes remain invisible until reclaimed by offline fsck.
	parts = sliceFSSegments(parts, 0, min(length, old.length))

	if length > old.length {
		parts = append(parts, fsSegment{length: length - old.length})
	}
	return f.finishStableBlob(ctx, n, old, parts, length)
}
func (f *Filesystem) stableBody(ctx context.Context, n *fsNode, data []byte) error {
	old := n.blob
	if len(data) <= fsInlineSize {
		n.blob = fsBlob{length: uint64(len(data)), inline: bytes.Clone(data), mutable: true}
		return nil
	}
	var parts []fsSegment
	unit := FSObjectSize
	if n.kind == fsDirectory {
		unit = 4096
	}
	for at := 0; at < len(data); at += unit {
		piece := data[at:min(at+unit, len(data))]
		id := fsStableID(n.identity, 0, 0, uint64(at/unit))
		if e := f.stageBlock(ctx, n, id, 0, piece, true); e != nil {
			return e
		}
		parts = append(parts, fsSegment{id: id, length: uint64(len(piece))})
	}
	return f.finishStableBlob(ctx, n, old, parts, uint64(len(data)))
}
