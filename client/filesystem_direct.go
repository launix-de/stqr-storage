// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
)

type fsRangeWriter interface {
	PutRange(context.Context, ObjectID, uint64, []byte, PutOptions) (ObjectInfo, error)
}

// writeDense walks the affected index paths once, validating the layout before
// submitting any writes. Sparse, legacy and copy-up layouts use the extent editor.
func (f *Filesystem) writeDense(ctx context.Context, r fsRangeWriter, n *fsNode, data []byte, start, length uint64) (bool, error) {
	old := n.blob
	if old.depth > 0 && (!old.mutable || old.root != fsStableID(n.identity, 1, old.depth, 0)) {
		return false, nil
	}
	// A dense tree covering MaxInt64 bytes has at most five levels.
	depth := uint8(1)
	span := uint64(FSObjectSize)
	for (length-1)/span >= fsFanout {
		depth++
		span *= fsFanout
	}
	if old.depth > depth || old.depth < depth && old.length > span {
		return false, nil
	}
	type page struct {
		id     ObjectID
		before []byte
		parts  []fsSegment
		dirty  bool
	}
	pages := make([]*page, 0, depth)
	end := start + uint64(len(data))
	type leaf struct {
		part    *fsSegment
		parent  *page
		private bool
	}
	var leaves []leaf
	var walk func(uint8, uint64, uint64, uint64) (bool, error)
	walk = func(level uint8, slot, base, unit uint64) (bool, error) {
		p := &page{id: fsStableID(n.identity, 1, level, slot)}
		if level <= old.depth && base < old.length {
			size := old.length - base
			if level < depth {
				size = min(size, unit*fsFanout)
			}
			raw, _, err := f.store.Get(ctx, p.id)
			if err != nil {
				return false, err
			}
			p.before = raw
			parts, err := decodeFSIndex(raw, size, level)
			if err != nil {
				return false, err
			}
			if uint64(len(parts)) != (size-1)/unit+1 {
				return false, nil
			}
			for i, part := range parts {
				if part.length != min(unit, size-uint64(i)*unit) {
					return false, nil
				}
			}
			p.parts = parts
		}
		count := min(uint64(fsFanout), (length-base-1)/unit+1)
		p.parts = append(p.parts, make([]fsSegment, int(count)-len(p.parts))...)
		pages = append(pages, p)
		first := (max(start, base) - base) / unit
		// A new root must link the previous root even for a write at the split.
		if level > old.depth {
			first = 0
		}
		for i := first; i < count && base+i*unit < end; i++ {
			at := base + i*unit
			kind := byte(1)
			if level == 1 {
				kind = 0
			}
			id := fsStableID(n.identity, kind, level-1, slot*fsFanout+i)
			part := &p.parts[i]
			private := false
			if level <= old.depth && at < old.length {
				if level == 1 && part.id != id && part.id != (ObjectID{}) {
					if part.id == fsStableID(n.identity, 2, 0, at/4096) {
						return false, nil
					}
					// Unknown ownership. Immutable chunks may be shared.
					private = true
					id = part.id
				}
				if *part != (fsSegment{id: id, length: min(unit, old.length-at)}) {
					return false, nil
				}
			}
			next := fsSegment{id: id, length: min(unit, length-at)}
			if *part != next {
				p.dirty = true
				*part = next
			}
			if at+unit <= start {
				continue
			}
			if level == 1 {
				leaves = append(leaves, leaf{part, p, private})
			} else if ok, err := walk(level-1, slot*fsFanout+i, at, unit/fsFanout); !ok || err != nil {
				return ok, err
			}
		}
		return true, nil
	}
	if ok, err := walk(depth, 0, 0, span); !ok || err != nil {
		return ok, err
	}
	err := f.objectBurst(ctx, len(leaves), func(ctx context.Context, i int) error {
		part := leaves[i].part
		at := (start/FSObjectSize + uint64(i)) * FSObjectSize
		a, z := max(at, start), min(at+part.length, end)
		piece := data[a-start : z-start]
		off := a - at
		prior := min(uint64(FSObjectSize), old.length-min(at, old.length))
		opt := PutOptions{RequestID: NewRequestID()}
		if old.depth == 0 && prior > 0 {
			body := make([]byte, part.length)
			copy(body, old.inline)
			copy(body[off:], piece)
			piece = body
			off = 0
			prior = 0
		}
		if prior == 0 {
			opt.Absent = true
		} else {
			opt.ExpectedLength = &prior
		}
		if !leaves[i].private {
			_, err := r.PutRange(ctx, part.id, off, piece, opt)
			// Truncation only shortens the visible extent. An in-place
			// overwrite cannot expose bytes beyond its logical end.
			if errors.Is(err, ErrPrecondition) && prior > 0 && prior == part.length {
				info, e := f.blockInfo(ctx, part.id)
				if e != nil {
					return e
				}
				if info.Length > prior {
					_, err = r.PutRange(ctx, part.id, off, piece, PutOptions{RequestID: NewRequestID(), ExpectedLength: &info.Length})
				}
			}
			if !errors.Is(err, ErrPrecondition) {
				return err
			}
		}
		// A concurrent extension or a detached tail may occupy this address.
		// Never reuse its unpublished bytes or overwrite another writer's claim.
		if err := f.checkNodeView(ctx, *n); err != nil {
			return err
		}
		body := make([]byte, part.length)
		if prior > 0 && (off != 0 || uint64(len(piece)) < prior) {
			if err := f.readSegment(context.WithValue(ctx, fsSparsePageKey{}, true), fsSegment{id: part.id, length: prior}, 0, body[:prior], 0); err != nil {
				return err
			}
		}
		copy(body[off:], piece)
		part.id = newFSID()
		leaves[i].private = true
		_, err := r.PutRange(ctx, part.id, 0, body, PutOptions{RequestID: NewRequestID(), Absent: true})
		return err
	})
	if err != nil {
		return true, err
	}
	for _, l := range leaves {
		if l.private {
			l.parent.dirty = true
		}
	}
	for _, p := range pages {
		if p.dirty {
			raw := encodeFSIndex(p.parts)
			if p.before != nil {
				f.stageKnownBlock(n, p.id, 0, raw, true, p.before, false)
			} else if err := f.stageBlock(ctx, n, p.id, 0, raw, true); err != nil {
				return true, err
			}
		}
	}
	n.blob = fsBlob{length: length, mutable: true, depth: depth, root: pages[0].id}
	n.mtime = n.ctime
	return true, nil
}
